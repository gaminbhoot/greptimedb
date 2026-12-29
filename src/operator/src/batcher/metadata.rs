// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Table metadata shared by logical-table ingestion batches.

use std::sync::{Arc, OnceLock, Weak};

use ahash::AHashMap;
use bytes::Bytes;
use futures::{StreamExt, stream};
use parking_lot::RwLock;
use prometheus::Histogram;
use table::metadata::{TableId, TableInfo, TableInfoRef};
use tokio::sync::{OnceCell, Semaphore};

/// Bounds the total number of table ID reads across concurrent ingestion batches.
/// The caller chooses the catalog or authoritative source for each chunk.
#[derive(Clone)]
pub struct TableIdReader {
    slots: Arc<Semaphore>,
    concurrency: usize,
    batch_size: usize,
    timings: Option<(Histogram, Histogram)>,
}

impl TableIdReader {
    /// Normalizes both limits to at least one, matching serial single-key reads.
    pub fn new(concurrency: usize, batch_size: usize) -> Self {
        let concurrency = concurrency.clamp(1, Semaphore::MAX_PERMITS);
        Self {
            slots: Arc::new(Semaphore::new(concurrency)),
            concurrency,
            batch_size: batch_size.max(1),
            timings: None,
        }
    }

    /// Records time awaiting admission separately from time reading metadata.
    pub fn with_timings(mut self, wait: Histogram, read: Histogram) -> Self {
        self.timings = Some((wait, read));
        self
    }

    /// Maximum number of outstanding reads across all clones.
    pub fn concurrency(&self) -> usize {
        self.concurrency
    }

    /// Maximum keys per chunk for callers scheduling independent retries.
    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Acquires a permit before invoking the callback, even if it spawns the read.
    pub async fn read_chunk<Fut: Future>(&self, read: impl FnOnce() -> Fut) -> Fut::Output {
        let wait = self.timings.as_ref().map(|(wait, _)| wait.start_timer());
        // Only this type owns the semaphore and it is never closed.
        let _permit = self.slots.acquire().await;
        drop(wait);
        let _timer = self.timings.as_ref().map(|(_, read)| read.start_timer());
        read().await
    }

    /// Resolves IDs in input order. The callback can offload independent chunks
    /// when parallelism is available. Single chunks stay on the caller's task.
    pub async fn read<'a, K, E, F, Fut>(
        &self,
        names: &'a [K],
        lookup: F,
    ) -> Result<Vec<Option<TableId>>, E>
    where
        F: Fn(&'a [K], bool) -> Fut,
        Fut: Future<Output = Result<Vec<Option<TableId>>, E>>,
    {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        if names.len() <= self.batch_size {
            return self.read_chunk(|| lookup(names, false)).await;
        }
        let mut reads = stream::iter((0..names.len()).step_by(self.batch_size))
            .map(|start| {
                let end = start.saturating_add(self.batch_size).min(names.len());
                let lookup = &lookup;
                self.read_chunk(move || lookup(&names[start..end], self.concurrency > 1))
            })
            .buffered(self.concurrency);
        let mut ids = Vec::with_capacity(names.len());
        while let Some(values) = reads.next().await {
            ids.extend(values?);
        }
        Ok(ids)
    }
}

/// Routes and column layouts shared only within one collection window.
#[derive(Default)]
pub struct LogicalTablePlans(RwLock<AHashMap<TableId, Arc<LogicalTablePlan>>>);

/// Routing and the first matching column layout for one exact catalog snapshot.
pub struct LogicalTablePlan {
    snapshot: Weak<TableInfo>,
    physical_table_id: OnceCell<Option<TableId>>,
    columns: OnceLock<Vec<Bytes>>,
}

impl LogicalTablePlans {
    /// Replaces stale plans even when ALTER retained the logical table ID.
    pub fn plan(&self, info: &TableInfoRef) -> Arc<LogicalTablePlan> {
        let id = info.table_id();
        if let Some(plan) = self.0.read().get(&id)
            && plan.snapshot.as_ptr() == Arc::as_ptr(info)
        {
            return plan.clone();
        }
        let mut plans = self.0.write();
        if let Some(plan) = plans.get(&id)
            && plan.snapshot.as_ptr() == Arc::as_ptr(info)
        {
            return plan.clone();
        }
        let plan = Arc::new(LogicalTablePlan {
            snapshot: Arc::downgrade(info),
            physical_table_id: OnceCell::new(),
            columns: OnceLock::new(),
        });
        plans.insert(id, plan.clone());
        plan
    }
}

impl LogicalTablePlan {
    /// Resolves the parent once per snapshot. A failed lookup can be retried.
    pub async fn physical_table_id<E, Fut>(
        &self,
        resolve: impl FnOnce() -> Fut,
    ) -> Result<Option<TableId>, E>
    where
        Fut: Future<Output = Result<Option<TableId>, E>>,
    {
        self.physical_table_id
            .get_or_try_init(resolve)
            .await
            .copied()
    }

    /// Checks whether every name exists in this exact schema snapshot.
    /// Fields and the time index also match. Callers using these names as tags
    /// must rule out collisions with non-tag columns separately.
    pub fn covers_columns<'a>(
        &self,
        info: &TableInfoRef,
        names: impl Iterator<Item = &'a [u8]> + Clone,
    ) -> bool {
        if self.snapshot.as_ptr() != Arc::as_ptr(info) {
            return false;
        }
        if self
            .columns
            .get()
            .is_some_and(|cached| cached.iter().map(Bytes::as_ref).eq(names.clone()))
        {
            return true;
        }
        if !names.clone().all(|name| {
            std::str::from_utf8(name).is_ok_and(|name| info.meta.schema.contains_column(name))
        }) {
            return false;
        }
        self.columns
            .get_or_init(|| names.map(Bytes::copy_from_slice).collect());
        true
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use table::test_util::table_info::test_table_info;

    use super::*;

    #[tokio::test]
    async fn test_table_id_reads_share_limits_and_preserve_order() {
        let reader = TableIdReader::new(2, 2);
        let other = reader.clone();
        let held = reader.slots.acquire_many(2).await.unwrap();
        let calls = Cell::new(0);
        let lookup = |keys: &[u32], parallel: bool| {
            calls.set(calls.get() + 1);
            assert!(parallel);
            let ids = keys
                .iter()
                .map(|&id| (id != 0).then_some(id))
                .collect::<Vec<_>>();
            async move {
                if ids[0] == Some(1) {
                    tokio::task::yield_now().await;
                }
                Ok::<_, ()>(ids)
            }
        };
        let mut wide = Box::pin(reader.read(&[1, 0, 3, 4, 5], lookup));
        let mut single = Box::pin(other.read(&[6], |keys, parallel| {
            assert!(!parallel);
            calls.set(calls.get() + 1);
            std::future::ready(Ok::<_, ()>(vec![Some(keys[0])]))
        }));
        assert!(futures::poll!(&mut wide).is_pending());
        assert!(futures::poll!(&mut single).is_pending());
        assert_eq!(calls.get(), 0);
        drop(held);
        let (wide, single) = tokio::join!(wide, single);
        assert_eq!(wide.unwrap(), [Some(1), None, Some(3), Some(4), Some(5)]);
        assert_eq!(single.unwrap(), [Some(6)]);
        assert_eq!(calls.get(), 4);
        assert_eq!(reader.slots.available_permits(), 2);
    }

    #[test]
    fn test_column_coverage_includes_non_tag_columns() {
        let schema = Schema::new(vec![ColumnSchema::new(
            "greptime_value",
            ConcreteDataType::float64_datatype(),
            true,
        )]);
        let info = Arc::new(test_table_info(
            1,
            "cpu",
            "public",
            "greptime",
            Arc::new(schema),
        ));
        let plan = LogicalTablePlans::default().plan(&info);
        assert!(plan.covers_columns(&info, [b"greptime_value".as_slice()].into_iter()));
    }

    #[tokio::test]
    async fn test_table_plan_scopes_layout_and_parent_to_snapshot() {
        let plans = LogicalTablePlans::default();
        let schema = Schema::new(vec![ColumnSchema::new(
            "host",
            ConcreteDataType::string_datatype(),
            true,
        )]);
        let info = Arc::new(test_table_info(
            1,
            "cpu",
            "public",
            "greptime",
            Arc::new(schema),
        ));
        let tags = [b"host".as_slice()];
        let plan = plans.plan(&info);
        assert!(plan.covers_columns(&info, tags.into_iter()));
        assert!(Arc::ptr_eq(&plan, &plans.plan(&info)));
        assert!(!plan.covers_columns(&info, [b"zone".as_slice()].into_iter()));
        assert_eq!(plan.physical_table_id(|| async { Err(()) }).await, Err(()));
        assert_eq!(
            plan.physical_table_id(|| async { Ok::<_, ()>(Some(42)) })
                .await,
            Ok(Some(42))
        );
        let changed = Arc::new((*info).clone());
        assert!(!plan.covers_columns(&changed, tags.into_iter()));
        let refreshed = plans.plan(&changed);
        assert!(refreshed.columns.get().is_none());
        assert!(refreshed.physical_table_id.get().is_none());
        assert!(!Arc::ptr_eq(
            &plan,
            &LogicalTablePlans::default().plan(&info)
        ));
    }
}
