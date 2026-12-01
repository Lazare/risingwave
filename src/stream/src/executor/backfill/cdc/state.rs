// Copyright 2023 RisingWave Labs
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

use anyhow::anyhow;
use risingwave_common::id::TableId;
use risingwave_common::row;
use risingwave_common::row::{OwnedRow, Row};
use risingwave_common::types::{Datum, JsonbVal, ScalarImpl};
use risingwave_common::util::epoch::EpochPair;
use risingwave_connector::source::cdc::external::CdcOffset;
use risingwave_storage::StateStore;

use crate::common::table::state_table::StateTable;
use crate::executor::StreamExecutorResult;

#[derive(Debug, Default)]
pub struct CdcStateRecord {
    pub current_pk_pos: Option<OwnedRow>,
    pub is_finished: bool,
    /// The last cdc offset that has been consumed by the cdc backfill executor
    pub last_cdc_offset: Option<CdcOffset>,
    pub row_count: i64,
}

/// state schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
pub struct CdcBackfillState<S: StateStore> {
    /// Id of the backfilling table, will be the key of the state
    split_id: String,
    state_table: StateTable<S>,

    cached_state: Vec<Datum>,
}

impl<S: StateStore> CdcBackfillState<S> {
    pub fn new(table_id: TableId, state_table: StateTable<S>, state_len: usize) -> Self {
        Self {
            split_id: table_id.to_string(),
            state_table,
            cached_state: vec![None; state_len],
        }
    }

    pub async fn init_epoch(&mut self, epoch: EpochPair) -> StreamExecutorResult<()> {
        self.state_table.init_epoch(epoch).await
    }

    /// Restore the backfill state from storage
    pub async fn restore_state(&mut self) -> StreamExecutorResult<CdcStateRecord> {
        let key = Some(self.split_id.clone());
        match self
            .state_table
            .get_row(row::once(key.map(ScalarImpl::from)))
            .await?
        {
            Some(row) => {
                tracing::info!("restored cdc backfill state: {:?}", row);
                self.cached_state = row.into_inner().into_vec();
                let state = self.cached_state.as_slice();
                let state_len = state.len();
                // schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
                let row_count = match state[state_len - 2] {
                    Some(ScalarImpl::Int64(val)) => val,
                    _ => return Err(anyhow!("invalid backfill state: row_count").into()),
                };
                let is_finished = match state[state_len - 3] {
                    Some(ScalarImpl::Bool(val)) => val,
                    _ => return Err(anyhow!("invalid backfill state: backfill_finished").into()),
                };
                let cdc_offset = match state[state_len - 1] {
                    Some(ScalarImpl::Jsonb(ref jsonb)) => {
                        serde_json::from_value(jsonb.clone().take()).unwrap()
                    }
                    None if is_finished => None,
                    None => {
                        return Err(anyhow!(
                            "invalid backfill state: unfinished row has null cdc_offset"
                        )
                        .into());
                    }
                    _ => return Err(anyhow!("invalid backfill state: cdc_offset").into()),
                };

                let current_pk_pos = state[1..state_len - 3].to_vec();
                let current_pk_pos = if current_pk_pos.iter().all(Option::is_none) {
                    None
                } else {
                    Some(OwnedRow::new(current_pk_pos))
                };
                Ok(CdcStateRecord {
                    current_pk_pos,
                    is_finished,
                    last_cdc_offset: cdc_offset,
                    row_count,
                })
            }
            None => Ok(CdcStateRecord::default()),
        }
    }

    /// Modify the state of the corresponding split (currently only supports single split)
    pub async fn mutate_state(
        &mut self,
        current_pk_pos: Option<OwnedRow>,
        last_cdc_offset: Option<CdcOffset>,
        row_count: u64,
        is_finished: bool,
    ) -> StreamExecutorResult<()> {
        // An unfinished backfill without a snapshot cursor has no progress to persist.
        // Skip it so recovery starts a fresh backfill instead of resuming from NULL PK cells.
        if !is_finished && current_pk_pos.is_none() {
            return Ok(());
        }

        // schema: | `split_id` | `pk...` | `backfill_finished` | `row_count` | `cdc_offset` |
        let state = self.cached_state.as_mut_slice();
        let split_id = Some(ScalarImpl::from(self.split_id.clone()));
        let state_len = state.len();
        state[0].clone_from(&split_id);
        if let Some(current_pk_pos) = &current_pk_pos {
            state[1..=current_pk_pos.len()].clone_from_slice(current_pk_pos.as_inner());
        }
        state[state_len - 3] = Some(is_finished.into());
        state[state_len - 2] = Some((row_count as i64).into());
        state[state_len - 1] = last_cdc_offset.clone().map(|cdc_offset| {
            let json = serde_json::to_value(cdc_offset).unwrap();
            ScalarImpl::Jsonb(JsonbVal::from(json))
        });

        match self.state_table.get_row(row::once(split_id)).await? {
            Some(prev_row) => {
                // Do not write an unchanged state. With selective barriers, the fragment may
                // have slept since the last commit: its state table can only jump to the epoch
                // of the barrier that wakes it up if nothing was written meanwhile.
                if prev_row.as_inner() != self.cached_state.as_slice() {
                    self.state_table
                        .update(prev_row, self.cached_state.as_slice());
                }
            }
            None => {
                self.state_table.insert(self.cached_state.as_slice());
            }
        }
        Ok(())
    }

    /// Whether the barrier of `new_epoch` wakes the fragment up after it slept (selective
    /// barriers): the state table then skips epochs, which it only accepts if the state was not
    /// modified since the last commit.
    pub fn commit_skips_epochs(&self, new_epoch: EpochPair) -> bool {
        self.state_table.commit_skips_epochs(new_epoch)
    }

    /// Persist the state to storage
    pub async fn commit_state(&mut self, new_epoch: EpochPair) -> StreamExecutorResult<()> {
        self.state_table
            .commit_assert_no_update_vnode_bitmap(new_epoch)
            .await
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::{ColumnDesc, ColumnId};
    use risingwave_common::types::DataType;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_connector::source::cdc::external::mysql::MySqlOffset;
    use risingwave_storage::memory::MemoryStateStore;

    use super::*;
    use crate::common::table::test_utils::gen_pbtable;

    /// State of a table whose primary key is a single `id` column:
    /// | `split_id` | `id` | `backfill_finished` | `row_count` | `cdc_offset` |
    const STATE_LEN: usize = 5;

    async fn create_state_table(store: MemoryStateStore) -> StateTable<MemoryStateStore> {
        let column_descs = [
            DataType::Varchar,
            DataType::Int64,
            DataType::Boolean,
            DataType::Int64,
            DataType::Jsonb,
        ]
        .into_iter()
        .enumerate()
        .map(|(idx, data_type)| ColumnDesc::unnamed(ColumnId::new(idx as i32), data_type))
        .collect();
        StateTable::from_table_catalog(
            &gen_pbtable(
                TableId::from(0x42),
                column_descs,
                vec![OrderType::ascending()],
                vec![0],
                0,
            ),
            store,
            None,
        )
        .await
    }

    async fn restore(store: MemoryStateStore, epoch: u64) -> CdcStateRecord {
        let mut state = CdcBackfillState::new(
            TableId::new(1234),
            create_state_table(store).await,
            STATE_LEN,
        );
        state
            .init_epoch(EpochPair::new_test_epoch(test_epoch(epoch)))
            .await
            .unwrap();
        state.restore_state().await.unwrap()
    }

    fn offset(pos: u64) -> CdcOffset {
        CdcOffset::MySql(MySqlOffset::new("1.binlog".to_owned(), pos))
    }

    /// A checkpoint taken before the first snapshot chunk must not leave a state row: its
    /// primary-key cells would be NULL, and a snapshot resumed after such a cursor returns no row.
    #[tokio::test]
    async fn test_unfinished_state_without_cursor_is_not_persisted() {
        let store = MemoryStateStore::new();
        let mut writer = CdcBackfillState::new(
            TableId::new(1234),
            create_state_table(store.clone()).await,
            STATE_LEN,
        );
        writer
            .init_epoch(EpochPair::new_test_epoch(test_epoch(1)))
            .await
            .unwrap();
        writer
            .mutate_state(None, Some(offset(2)), 0, false)
            .await
            .unwrap();
        writer
            .commit_state(EpochPair::new_test_epoch(test_epoch(2)))
            .await
            .unwrap();

        let state = restore(store.clone(), 2).await;
        assert!(!state.is_finished);
        assert_eq!(state.current_pk_pos, None);
        assert_eq!(state.last_cdc_offset, None);
        assert_eq!(state.row_count, 0);

        // Once the snapshot has a cursor, the progress is persisted as before.
        let cursor = OwnedRow::new(vec![Some(ScalarImpl::Int64(10))]);
        writer
            .mutate_state(Some(cursor.clone()), Some(offset(4)), 10, false)
            .await
            .unwrap();
        writer
            .commit_state(EpochPair::new_test_epoch(test_epoch(3)))
            .await
            .unwrap();

        let state = restore(store, 3).await;
        assert!(!state.is_finished);
        assert_eq!(state.current_pk_pos, Some(cursor));
        assert_eq!(state.last_cdc_offset, Some(offset(4)));
        assert_eq!(state.row_count, 10);
    }

    /// A state row written before the fix, with NULL primary-key cells, is restored as "no
    /// cursor", so that the snapshot starts again from the beginning.
    #[tokio::test]
    async fn test_restore_all_null_cursor_as_no_cursor() {
        let store = MemoryStateStore::new();
        let mut state_table = create_state_table(store.clone()).await;
        state_table
            .init_epoch(EpochPair::new_test_epoch(test_epoch(1)))
            .await
            .unwrap();
        let offset_json = serde_json::to_value(offset(2)).unwrap();
        state_table.insert(OwnedRow::new(vec![
            Some(ScalarImpl::from(TableId::new(1234).to_string())),
            None,
            Some(false.into()),
            Some(0i64.into()),
            Some(ScalarImpl::Jsonb(JsonbVal::from(offset_json))),
        ]));
        state_table
            .commit_assert_no_update_vnode_bitmap(EpochPair::new_test_epoch(test_epoch(2)))
            .await
            .unwrap();

        let state = restore(store, 2).await;
        assert!(!state.is_finished);
        assert_eq!(state.current_pk_pos, None);
        assert_eq!(state.last_cdc_offset, Some(offset(2)));
        assert_eq!(state.row_count, 0);
    }
}
