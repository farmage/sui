// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use parking_lot::RwLock;

use crate::{
    commit::{CommittedSubDag, TrustedCommit},
    context::Context,
    dag_state::DagState,
    leader_schedule_v3::NextCommitLeaders,
};

pub(crate) struct FlexCommitter {
    context: Arc<Context>,
    dag_state: Arc<RwLock<DagState>>,
}

impl FlexCommitter {
    pub(crate) fn new(context: Arc<Context>, dag_state: Arc<RwLock<DagState>>) -> Self {
        Self { context, dag_state }
    }

    pub(crate) fn try_commit(
        &self,
        _next_commit_leaders: NextCommitLeaders,
    ) -> Option<(TrustedCommit, CommittedSubDag)> {
        let _ = &self.context;
        let _ = &self.dag_state;
        todo!()
    }
}
