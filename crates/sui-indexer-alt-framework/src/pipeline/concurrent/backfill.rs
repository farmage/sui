// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use sui_futures::service::Service;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::warn;

use crate::ingestion::ingestion_client::CheckpointEnvelope;
use crate::ingestion::ingestion_client::IngestionClient;
use crate::metrics::IndexerMetrics;

const REQUEST_CHANNEL_SIZE: usize = 128;
const FIRE_CHANNEL_SIZE: usize = 1024;

/// Configuration for [`BackfillService`].
#[derive(Clone)]
pub struct BackfillConfig {
    /// Bucket size, and also the maximum number of checkpoints any single
    /// [`BackfillHandle::next_chunk`] call returns. Buckets are aligned to multiples of this
    /// value, so the first and last chunks handed to a given pipeline may be smaller if its
    /// range is not aligned on a bucket boundary.
    pub chunk_size: u64,

    /// How many checkpoints to fetch in parallel within a single bucket.
    pub fetch_concurrency: usize,

    /// How a gate's barrier times out when some expected pipelines have not yet called
    /// [`BackfillHandle::next_chunk`] for that bucket.
    pub barrier_timeout: BarrierTimeout,
}

/// Describes how a gate's barrier times out. Production uses [`BarrierTimeout::Elapsed`];
/// tests use [`BarrierTimeout::Signal`] to fire pending gates deterministically.
#[derive(Clone)]
pub enum BarrierTimeout {
    /// Wait a fixed duration before timing out a gate's barrier.
    Elapsed(Duration),

    /// Fire the next pending gate's barrier whenever a value is sent on this channel. Each
    /// gate takes a fresh `subscribe()` on construction, so sends are delivered to every
    /// gate created after the send.
    Signal(broadcast::Sender<()>),
}

/// A shared source of checkpoint data that downloads high → low in fixed-size buckets, fanning
/// each downloaded bucket out to any number of pipelines that have subscribed to a range
/// overlapping it.
pub struct BackfillService {
    ingestion_client: IngestionClient,
    config: BackfillConfig,
    metrics: Arc<IndexerMetrics>,
    handles: Vec<HandleState>,
    request_tx: mpsc::Sender<Request>,
    request_rx: mpsc::Receiver<Request>,
}

/// Per-pipeline subscription handle returned by [`BackfillService::subscribe`].
pub struct BackfillHandle {
    id: usize,
    pipeline_lo: Arc<AtomicU64>,
    pipeline_hi: u64,
    chunk_size: u64,
    /// Exclusive upper of the bucket this handle will ask for on its next `next_chunk`.
    /// Shared with the service so `expected_joiners` can skip this handle once it has
    /// advanced past a bucket (no stale "expected" entries for already-consumed ranges).
    cursor_hi: Arc<AtomicU64>,
    cursor_lo: u64,
    request_tx: mpsc::Sender<Request>,
    current: Option<Arc<Bucket>>,
}

/// A contiguous range of fetched checkpoints, sorted ascending by sequence number. May be a
/// strict subset of its owning gate's aligned bucket range when the global pipeline range
/// is narrower than the bucket.
struct Bucket {
    checkpoints: Vec<Arc<CheckpointEnvelope>>,
}

struct HandleState {
    id: usize,
    pipeline_lo: Arc<AtomicU64>,
    pipeline_hi: u64,
    cursor_hi: Arc<AtomicU64>,
}

struct Request {
    handle_id: usize,
    bucket_range: Range<u64>,
    delivery_tx: oneshot::Sender<Arc<Bucket>>,
}

struct Gate {
    /// Handles still expected to join. Shrinks as each joins; what remains at fire time is
    /// the set of handles that missed the barrier (counted in
    /// `backfill_barrier_timeouts_total`).
    expected: HashSet<usize>,
    joiners: Vec<oneshot::Sender<Arc<Bucket>>>,
    fetch_task: JoinHandle<anyhow::Result<Vec<Arc<CheckpointEnvelope>>>>,
}

impl BarrierTimeout {
    /// The future a gate awaits to know its barrier has expired. Matched on `&self` — no
    /// trait-object dispatch.
    fn fire(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        match self {
            BarrierTimeout::Elapsed(d) => {
                let d = *d;
                Box::pin(async move { tokio::time::sleep(d).await })
            }
            BarrierTimeout::Signal(tx) => {
                let mut rx = tx.subscribe();
                Box::pin(async move {
                    let _ = rx.recv().await;
                })
            }
        }
    }
}

impl BackfillService {
    pub fn new(
        ingestion_client: IngestionClient,
        config: BackfillConfig,
        metrics: Arc<IndexerMetrics>,
    ) -> Self {
        let (request_tx, request_rx) = mpsc::channel(REQUEST_CHANNEL_SIZE);
        Self {
            ingestion_client,
            config,
            metrics,
            handles: Vec::new(),
            request_tx,
            request_rx,
        }
    }

    /// Register a pipeline's half-open backfill range `[pipeline_range.start,
    /// pipeline_range.end)`. Must be called before [`Self::run`]. Returns a
    /// [`BackfillHandle`] the pipeline uses to pull chunks.
    pub fn subscribe(&mut self, pipeline_range: Range<u64>) -> BackfillHandle {
        let id = self.handles.len();
        let pipeline_lo = Arc::new(AtomicU64::new(pipeline_range.start));
        let pipeline_hi = pipeline_range.end;
        let chunk_size = self.config.chunk_size;
        // Empty range: start the cursor at pipeline_hi so the first `next_chunk` short-circuits.
        let (cursor_lo, cursor_hi_init) = if pipeline_range.start >= pipeline_hi {
            (pipeline_hi, pipeline_hi)
        } else {
            let hi = pipeline_hi.next_multiple_of(chunk_size);
            (hi.saturating_sub(chunk_size), hi)
        };
        let cursor_hi = Arc::new(AtomicU64::new(cursor_hi_init));

        self.handles.push(HandleState {
            id,
            pipeline_lo: pipeline_lo.clone(),
            pipeline_hi,
            cursor_hi: cursor_hi.clone(),
        });

        BackfillHandle {
            id,
            pipeline_lo,
            pipeline_hi,
            chunk_size,
            cursor_lo,
            cursor_hi,
            request_tx: self.request_tx.clone(),
            current: None,
        }
    }

    /// Start the backfill download loop. Returns a [`Service`] the caller can join or shut
    /// down; gates are dropped on shutdown, causing outstanding `next_chunk` calls to
    /// return `None`.
    pub fn run(self) -> Service {
        let BackfillService {
            ingestion_client,
            config,
            metrics,
            handles,
            // Discarded: only the handles should keep the request channel open, so the
            // loop exits when they all drop.
            request_tx: _,
            mut request_rx,
        } = self;

        Service::new().spawn_aborting(async move {
            let mut gates: HashMap<Range<u64>, Gate> = HashMap::new();
            let (fire_tx, mut fire_rx) = mpsc::channel::<Range<u64>>(FIRE_CHANNEL_SIZE);

            loop {
                tokio::select! {
                    biased;
                    req = request_rx.recv() => {
                        let Some(req) = req else {
                            // All handles dropped their senders. No more work possible.
                            break;
                        };
                        if let Some(range_to_fire) = on_request(
                            req,
                            &mut gates,
                            &handles,
                            &config,
                            &ingestion_client,
                            &fire_tx,
                        )? {
                            // all_joined short-circuit: signal the main loop to fire it.
                            let _ = fire_tx.send(range_to_fire).await;
                        }
                    }
                    Some(range) = fire_rx.recv() => {
                        if let Some(gate) = gates.remove(&range) {
                            fire_gate(range, gate, &metrics).await?;
                        }
                    }
                }
            }

            // Drain any outstanding gates so that pending fetches either complete
            // successfully (and are delivered) or surface their errors.
            while let Some((range, gate)) = gates.drain().next() {
                fire_gate(range, gate, &metrics).await?;
            }

            Ok(())
        })
    }
}

impl BackfillHandle {
    /// Raise the inclusive lower bound of this pipeline's backfill range. Subsequent
    /// [`Self::next_chunk`] calls will treat buckets whose upper is at or below the new
    /// value as out of range (returning `None` once the handle's descending cursor passes
    /// the floor).
    pub fn set_pipeline_lo(&self, pipeline_lo: u64) {
        self.pipeline_lo.fetch_max(pipeline_lo, Ordering::Relaxed);
    }

    /// Block until the next bucket is ready and all other pipelines whose range still
    /// overlaps this bucket have also called [`Self::next_chunk`] (or the gate's barrier
    /// timeout has fired). Returns `None` once this pipeline has drained its range, or if
    /// the service has terminated.
    pub async fn next_chunk(&mut self) -> Option<&[Arc<CheckpointEnvelope>]> {
        let pl = self.pipeline_lo.load(Ordering::Relaxed);
        let cursor_hi = self.cursor_hi.load(Ordering::Relaxed);
        if cursor_hi <= pl {
            return None;
        }

        let (tx, rx) = oneshot::channel();
        self.request_tx
            .send(Request {
                handle_id: self.id,
                bucket_range: self.cursor_lo..cursor_hi,
                delivery_tx: tx,
            })
            .await
            .ok()?;

        let bucket = rx.await.ok()?;
        // Capture bucket bounds before we advance the cursor. The Vec may be shorter than
        // `bucket_hi - bucket_lo` for the top-of-backfill bucket, which the service clips
        // at `max(pipeline_hi)`.
        let bucket_lo = self.cursor_lo;
        let bucket_hi = cursor_hi;
        let vec_hi = bucket_lo + bucket.checkpoints.len() as u64;
        self.current = Some(bucket);
        self.cursor_hi.store(bucket_lo, Ordering::Relaxed);
        self.cursor_lo = self.cursor_lo.saturating_sub(self.chunk_size);

        let pl = self.pipeline_lo.load(Ordering::Relaxed);
        let lo = pl.max(bucket_lo);
        let hi = self.pipeline_hi.min(bucket_hi).min(vec_hi);
        let start = (lo - bucket_lo) as usize;
        let end = (hi - bucket_lo) as usize;
        Some(&self.current.as_ref().unwrap().checkpoints[start..end])
    }
}

/// Compute the subset of handles that could still want a bucket whose aligned range is
/// `bucket_range` — i.e. the handle's current `[pipeline_lo.load(), pipeline_hi)` overlaps
/// the bucket AND the handle has not yet advanced its cursor past the bucket (so it
/// could still `next_chunk` for it).
fn expected_joiners(handles: &[HandleState], bucket_range: &Range<u64>) -> HashSet<usize> {
    handles
        .iter()
        .filter(|h| {
            let lo = h.pipeline_lo.load(Ordering::Relaxed);
            let cursor_hi = h.cursor_hi.load(Ordering::Relaxed);
            lo < bucket_range.end
                && h.pipeline_hi > bucket_range.start
                && cursor_hi > bucket_range.start
        })
        .map(|h| h.id)
        .collect()
}

/// Compute the effective fetch range for a bucket: its aligned range, clipped on the high
/// side at `max(pipeline_hi)` so the top-of-backfill bucket doesn't overshoot past what any
/// pipeline will ever consume (and, by the framework invariant `reader_lo ≤ committer_hi`,
/// past what exists upstream). The low side is *not* clipped, so every non-top bucket has
/// exactly `chunk_size` entries and handles can index it with arithmetic.
fn effective_fetch_range(bucket_range: &Range<u64>, handles: &[HandleState]) -> Option<Range<u64>> {
    let global_hi = handles.iter().map(|h| h.pipeline_hi).max()?;
    let fetch_hi = bucket_range.end.min(global_hi);
    (bucket_range.start < fetch_hi).then(|| bucket_range.start..fetch_hi)
}

/// Process an incoming handle request: create the gate (if new), register the joiner, and
/// return the gate's range if it should be fired immediately (because all expected joiners
/// are present). The caller is responsible for `send`ing on `fire_tx` — this function is
/// synchronous.
fn on_request(
    req: Request,
    gates: &mut HashMap<Range<u64>, Gate>,
    handles: &[HandleState],
    config: &BackfillConfig,
    ingestion_client: &IngestionClient,
    fire_tx: &mpsc::Sender<Range<u64>>,
) -> anyhow::Result<Option<Range<u64>>> {
    let range = req.bucket_range.clone();
    let gate = gates.entry(range.clone()).or_insert_with(|| {
        // If no handle needs any of this bucket (raced with `set_pipeline_lo`), the gate
        // still fires to deliver an empty slice to the requesting handle.
        let fetch_range =
            effective_fetch_range(&range, handles).unwrap_or(range.start..range.start);
        let client = ingestion_client.clone();
        let concurrency = config.fetch_concurrency;
        let fetch_task =
            tokio::spawn(async move { parallel_fetch(fetch_range, client, concurrency).await });

        let timeout_fut = config.barrier_timeout.fire();
        let fire_tx = fire_tx.clone();
        let range_for_timer = range.clone();
        tokio::spawn(async move {
            timeout_fut.await;
            let _ = fire_tx.send(range_for_timer).await;
        });

        Gate {
            expected: expected_joiners(handles, &range),
            joiners: Vec::new(),
            fetch_task,
        }
    });

    gate.expected.remove(&req.handle_id);
    gate.joiners.push(req.delivery_tx);
    Ok(gate.expected.is_empty().then_some(range))
}

async fn fire_gate(
    range: Range<u64>,
    gate: Gate,
    metrics: &Arc<IndexerMetrics>,
) -> anyhow::Result<()> {
    let Gate {
        expected,
        joiners,
        fetch_task,
    } = gate;

    let result = fetch_task.await.map_err(|e| {
        anyhow::anyhow!(
            "Backfill fetch task for bucket {:?} panicked: {e}",
            range.clone()
        )
    })?;
    let checkpoints = result?;

    let missing = expected.len();
    if missing > 0 {
        metrics
            .backfill_barrier_timeouts_total
            .inc_by(missing as u64);
        warn!(
            bucket = ?range,
            missing_pipelines = missing,
            "Backfill gate fired with some pipelines missing; they will refetch this bucket",
        );
    }

    let bucket = Arc::new(Bucket { checkpoints });
    for tx in joiners {
        let _ = tx.send(bucket.clone());
    }
    Ok(())
}

async fn parallel_fetch(
    fetch_range: Range<u64>,
    client: IngestionClient,
    concurrency: usize,
) -> anyhow::Result<Vec<Arc<CheckpointEnvelope>>> {
    let mut checkpoints: Vec<Arc<CheckpointEnvelope>> = stream::iter(fetch_range)
        .map(|seq| {
            let client = client.clone();
            async move {
                client
                    .checkpoint(seq)
                    .await
                    .map(Arc::new)
                    .map_err(anyhow::Error::from)
            }
        })
        .buffer_unordered(concurrency.max(1))
        .try_collect()
        .await?;
    checkpoints.sort_by_key(|cp| cp.checkpoint.summary.sequence_number);
    Ok(checkpoints)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::broadcast;

    use crate::ingestion::ingestion_client::IngestionClient;
    use crate::ingestion::ingestion_client::tests::MockIngestionClient;
    use crate::metrics::IngestionMetrics;
    use crate::metrics::tests::test_metrics;

    use super::*;

    /// Handy configuration: long enough that `Elapsed` never fires during a test, so gates
    /// fire only by the all-expected-joined short-circuit.
    fn never_timeout() -> BarrierTimeout {
        BarrierTimeout::Elapsed(Duration::from_secs(3600))
    }

    struct Setup {
        service: Option<BackfillService>,
        ingestion_metrics: Arc<IngestionMetrics>,
        indexer_metrics: Arc<IndexerMetrics>,
    }

    impl Setup {
        fn new(checkpoints: Range<u64>, config: BackfillConfig) -> Self {
            let ingestion_metrics = IngestionMetrics::new(None, &prometheus::Registry::new());
            let mock = MockIngestionClient::default();
            mock.insert_checkpoints(checkpoints);
            let client = IngestionClient::new_impl(Arc::new(mock), ingestion_metrics.clone());
            let indexer_metrics = test_metrics();
            let service = BackfillService::new(client, config, indexer_metrics.clone());
            Self {
                service: Some(service),
                ingestion_metrics,
                indexer_metrics,
            }
        }

        fn subscribe(&mut self, range: Range<u64>) -> BackfillHandle {
            self.service.as_mut().unwrap().subscribe(range)
        }

        fn run(&mut self) -> Service {
            self.service.take().unwrap().run()
        }
    }

    /// Drain a handle to completion, returning the sequence numbers and the chunk sizes seen.
    async fn drain(mut handle: BackfillHandle) -> (Vec<usize>, Vec<u64>) {
        let mut sizes = Vec::new();
        let mut seqs = Vec::new();
        while let Some(chunk) = handle.next_chunk().await {
            sizes.push(chunk.len());
            for cp in chunk {
                seqs.push(cp.checkpoint.summary.sequence_number);
            }
        }
        (sizes, seqs)
    }

    #[tokio::test]
    async fn single_handle_full_range() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let handle = setup.subscribe(0..300);
        let _svc = setup.run();

        let (sizes, seqs) = drain(handle).await;
        assert_eq!(sizes, vec![100, 100, 100]);
        // Chunks are delivered high → low, but within each chunk are ascending.
        let expected: Vec<u64> = (200..300).chain(100..200).chain(0..100).collect();
        assert_eq!(seqs, expected);
    }

    #[tokio::test]
    async fn first_chunk_smaller_due_to_unaligned_hi() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let handle = setup.subscribe(0..250);
        let _svc = setup.run();

        let (sizes, seqs) = drain(handle).await;
        assert_eq!(sizes, vec![50, 100, 100]);
        let expected: Vec<u64> = (200..250).chain(100..200).chain(0..100).collect();
        assert_eq!(seqs, expected);
    }

    #[tokio::test]
    async fn last_chunk_smaller_due_to_unaligned_lo() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let handle = setup.subscribe(50..300);
        let _svc = setup.run();

        let (sizes, seqs) = drain(handle).await;
        assert_eq!(sizes, vec![100, 100, 50]);
        let expected: Vec<u64> = (200..300).chain(100..200).chain(50..100).collect();
        assert_eq!(seqs, expected);
    }

    #[tokio::test]
    async fn overlapping_handles_share_bucket() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let wide = setup.subscribe(0..300);
        let narrow = setup.subscribe(100..200);
        let _svc = setup.run();

        let (wide_task, narrow_task) =
            tokio::join!(tokio::spawn(drain(wide)), tokio::spawn(drain(narrow)),);
        let (wide_sizes, _) = wide_task.unwrap();
        let (narrow_sizes, narrow_seqs) = narrow_task.unwrap();

        assert_eq!(wide_sizes, vec![100, 100, 100]);
        assert_eq!(narrow_sizes, vec![100]);
        assert_eq!(narrow_seqs, (100..200).collect::<Vec<_>>());

        // 300 unique fetches: [0, 100) [100, 200) [200, 300). The shared bucket
        // [100, 200) is fetched exactly once rather than once per handle.
        assert_eq!(
            setup.ingestion_metrics.total_ingested_checkpoints.get(),
            300,
        );
    }

    #[tokio::test]
    async fn set_pipeline_lo_truncates_remaining_chunks() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let mut handle = setup.subscribe(0..300);
        let _svc = setup.run();

        // First chunk is [200, 300).
        let first = handle.next_chunk().await.expect("first chunk");
        assert_eq!(first.len(), 100);
        assert_eq!(
            first.first().unwrap().checkpoint.summary.sequence_number,
            200
        );

        // Raise the floor. The remaining cursor range [0, 200) is fully below 200, so
        // next_chunk should return None without producing another bucket.
        handle.set_pipeline_lo(200);
        assert!(handle.next_chunk().await.is_none());

        // Only the first bucket was actually fetched from ingestion.
        assert_eq!(
            setup.ingestion_metrics.total_ingested_checkpoints.get(),
            100,
        );
    }

    #[tokio::test]
    async fn empty_range_returns_none_immediately() {
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
        );
        let mut handle = setup.subscribe(100..100);
        let _svc = setup.run();

        assert!(handle.next_chunk().await.is_none());
        assert_eq!(setup.ingestion_metrics.total_ingested_checkpoints.get(), 0);
    }

    #[tokio::test]
    async fn ingestion_not_found_surfaces_error() {
        let ingestion_metrics = IngestionMetrics::new(None, &prometheus::Registry::new());
        let mock = MockIngestionClient::default();
        mock.insert_checkpoints(0..100);
        // Leave [100, 200) empty so the middle bucket fetch returns NotFound.
        mock.insert_checkpoints(200..300);
        let client = IngestionClient::new_impl(Arc::new(mock), ingestion_metrics.clone());
        let indexer_metrics = test_metrics();
        let mut service = BackfillService::new(
            client,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: never_timeout(),
            },
            indexer_metrics.clone(),
        );
        let handle = service.subscribe(0..300);
        let mut svc = service.run();

        let drain_task = tokio::spawn(drain(handle));
        let res = svc.join().await;
        let _ = drain_task.await;

        // The fetch of bucket [100, 200) fails with NotFound; service task propagates it.
        let err = res
            .expect_err("expected service to error on NotFound")
            .to_string();
        assert!(
            err.contains("100") && err.to_lowercase().contains("not found"),
            "expected a NotFound(100)-style error, got: {err}",
        );
    }

    #[tokio::test]
    async fn slow_handle_triggers_refetch() {
        let (sig_tx, _) = broadcast::channel::<()>(16);
        let mut setup = Setup::new(
            0..300,
            BackfillConfig {
                chunk_size: 100,
                fetch_concurrency: 4,
                barrier_timeout: BarrierTimeout::Signal(sig_tx.clone()),
            },
        );
        let fast = setup.subscribe(100..200);
        let mut slow = setup.subscribe(100..200);
        let _svc = setup.run();

        // Drive the fast handle to completion in the background. Its only bucket is
        // [100, 200). Since the slow handle hasn't called next_chunk yet, the gate has
        // two `expected` joiners (both handles) but only one has joined, so all-joined
        // short-circuit won't fire. We fire the gate explicitly via the signal.
        let fast_task = tokio::spawn(drain(fast));

        // Give the fast handle time to send its request and the service time to create
        // the gate. Several yields is plenty since everything is in-process.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        // Fire the pending gate — the fast handle's join alone, missing the slow handle.
        let _ = sig_tx.send(());
        let (fast_sizes, _) = fast_task.await.unwrap();
        assert_eq!(fast_sizes, vec![100]);

        // Now drive the slow handle. It creates a fresh gate for [100, 200) with only
        // itself as an expected joiner, so the all-joined short-circuit fires
        // immediately and no barrier signal is needed.
        let mut slow_seqs = Vec::new();
        while let Some(chunk) = slow.next_chunk().await {
            for cp in chunk {
                slow_seqs.push(cp.checkpoint.summary.sequence_number);
            }
        }
        assert_eq!(slow_seqs, (100..200).collect::<Vec<_>>());

        // Each handle caused its own fetch of the [100, 200) bucket — 200 total,
        // proving the missed bucket was refetched rather than silently lost.
        assert_eq!(
            setup.ingestion_metrics.total_ingested_checkpoints.get(),
            200,
        );
        // The slow handle missed exactly one barrier.
        assert_eq!(
            setup.indexer_metrics.backfill_barrier_timeouts_total.get(),
            1,
        );
    }
}
