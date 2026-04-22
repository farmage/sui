// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use parking_lot::RwLock;

use crate::{
    commit::{CommitAPI, TrustedCommit},
    dag_state::DagState,
};

pub(crate) struct FlexCommitter {
    dag_state: Arc<RwLock<DagState>>,
}

impl FlexCommitter {
    pub(crate) fn new(dag_state: Arc<RwLock<DagState>>) -> Self {
        Self { dag_state }
    }

    /// Marks each block referenced by `commit` as committed in DagState. Must be
    /// called exactly once per commit (both on the v3 local decision path and on
    /// the certified-sync path), before the commit is persisted by `Core::post_commit`.
    pub(crate) fn post_process(&self, commit: &TrustedCommit) {
        let mut dag_state = self.dag_state.write();
        for block_ref in commit.blocks() {
            assert!(
                dag_state.set_committed(block_ref),
                "Block {:?} attempted to be committed twice",
                block_ref
            );
        }
    }
}
