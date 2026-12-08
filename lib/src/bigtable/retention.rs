//! 履歴の整理（BT-11・BT-12・BT-13、7 章）。
//!
//! スナップショットを伴う追記の確定後に、head の位置 h を固定して journal の `[1, h]` を逆順ページングで
//! 最初の `retired` 行または `seq_nr = 1` まで走査し、新しい `keep` 件より古い行だけを古い順（昇順）に `retired`
//! にする。`retired` にするとき、履歴の封筒を削除し、event のセルは残す。
//! 遅れた書き手は、event のセルが既にあるので、`retired` の履歴を再作成できない（BT-5）。

use super::backend::{invalid_data, retention_failure, BigtableBackend, BigtableShared};
use super::keys::{journal_row_key, journal_seq_nr};
use super::rows::{
  delete_column, history_scan_filter, latest_cell_equals, latest_cell_exists, replace_cell, FAMILY_HISTORY,
  HISTORY_ENVELOPE, HISTORY_STATE, MAX_REVERSE_PAGE_SIZE, STATE_ACTIVE, STATE_RETIRED,
};
use crate::aggregate_id::AidString;
use crate::error::{EventStoreError, RetentionFailure, StorageOperation};
use crate::retention::select_expired_history_after_append;
use crate::seq_nr::SeqNr;

pub(super) const MAX_PAGE_SIZE: i64 = MAX_REVERSE_PAGE_SIZE;

/// 逆順走査の初期ページサイズを `[3, MAX_PAGE_SIZE]`（`keep >= 1`）で返す。`usize::MAX` でもあふれない。
pub(super) fn initial_page_size(keep: usize) -> i64 {
  i64::try_from(keep.saturating_add(2))
    .unwrap_or(i64::MAX)
    .min(MAX_PAGE_SIZE)
}

struct HistoryScan {
  active: Vec<SeqNr>,
  tail_written: bool,
}

impl<A, P> BigtableBackend<A, P> {
  /// 履歴を整理する。h は追記で確定した seq_nr である。
  ///
  /// 失敗は追記の成功を変えず、`RetentionFailure` として返す（BT-13・S-4）。次のスナップショットを伴う追記でやり直す。
  pub(super) async fn retain_history(
    &self,
    aid: &AidString,
    prefix: &[u8],
    h: SeqNr,
    keep: usize,
  ) -> Result<(), RetentionFailure> {
    let query_failure = |error| retention_failure(aid, h, "retention-query", error);
    let delete_failure = |error| retention_failure(aid, h, "retention-delete", error);
    let history = self.shared.scan_history(prefix, h, keep).await.map_err(query_failure)?;
    let visible = history.active;
    #[cfg(feature = "test-hooks")]
    let visible = if let Some(hooks) = &self.shared.hooks {
      hooks
        .retention_visible_history(aid, &visible, Some(h))
        .map_err(query_failure)?
    } else {
      visible
    };
    let mut expired = select_expired_history_after_append(&visible, (!history.tail_written).then_some(h), keep);
    if expired.is_empty() {
      return Ok(());
    }
    // 古い順（昇順）に退役させることで、途中失敗や複数書き手競合でも retired 接頭辞の単調性を保つ（BT-12）。
    expired.reverse();
    #[cfg(feature = "test-hooks")]
    if let Some(hooks) = &self.shared.hooks {
      hooks.retention_delete(aid, &expired).map_err(delete_failure)?;
    }
    for expired_seq_nr in expired {
      self
        .shared
        .retire_history(prefix, expired_seq_nr)
        .await
        .map_err(delete_failure)?;
    }
    Ok(())
  }
}

impl BigtableShared {
  /// `[1, h]` を逆順ページングで最初の `retired` 行または `seq_nr = 1` まで走査し、
  /// active な履歴の番号（昇順）と、確定した末尾の行が書き出されているかを返す。
  async fn scan_history(&self, prefix: &[u8], h: SeqNr, keep: usize) -> Result<HistoryScan, EventStoreError> {
    let operation = StorageOperation::Append;
    let state_filter = latest_cell_exists(FAMILY_HISTORY, HISTORY_STATE);
    let first_page_filter = history_scan_filter(h);
    let start = journal_row_key(prefix, 1);
    let mut active = Vec::new();
    let mut tail_written = false;
    // 不変条件: 1 <= h <= SEQ_NR_MAX (2^53 - 1) のため h + 1 は u64 をあふれない。
    let mut upper_exclusive = h + 1;
    let mut page_size = initial_page_size(keep);

    while upper_exclusive > 1 {
      let filter = if upper_exclusive == h + 1 {
        first_page_filter.clone()
      } else {
        state_filter.clone()
      };
      let rows = self
        .journal
        .read_range_reverse(
          start.clone(),
          journal_row_key(prefix, upper_exclusive),
          filter,
          page_size,
          operation,
        )
        .await?;

      let mut saw_retired = false;
      let mut min_seq = upper_exclusive;
      for row in &rows {
        let seq_nr = journal_seq_nr(prefix, &row.row_key)
          .ok_or_else(|| invalid_data(operation, "a journal row key does not hold a seq_nr"))?;
        if seq_nr >= min_seq {
          return Err(invalid_data(
            operation,
            "a reverse journal scan returned an out-of-order seq_nr",
          ));
        }
        min_seq = seq_nr;
        if seq_nr == h {
          tail_written = true;
        }
        match row.value(FAMILY_HISTORY, HISTORY_STATE) {
          Some(state) if state == STATE_ACTIVE => active.push(seq_nr),
          Some(state) if state == STATE_RETIRED => {
            saw_retired = true;
            break;
          }
          None => {} // BT-5: イベントだけを持つ既存の末尾行には履歴を補わない。
          Some(_) => return Err(invalid_data(operation, "a journal row holds an unknown history state")),
        }
      }

      let page_limit = usize::try_from(page_size).unwrap_or(usize::MAX);
      if saw_retired || rows.len() < page_limit || min_seq <= 1 {
        break;
      }
      upper_exclusive = min_seq;
      page_size = page_size.saturating_mul(2).min(MAX_PAGE_SIZE);
    }

    active.reverse();
    Ok(HistoryScan { active, tail_written })
  }

  /// active な履歴の行を、履歴の封筒を削除して `retired` にする。1 回の CheckAndMutateRow で行い、event のセルは残す。
  /// `active` でない行（既に `retired` の行を含む）には何もしない（BT-12）。
  async fn retire_history(&self, prefix: &[u8], seq_nr: SeqNr) -> Result<(), EventStoreError> {
    let mut retire = vec![delete_column(FAMILY_HISTORY, HISTORY_ENVELOPE)];
    retire.extend(replace_cell(FAMILY_HISTORY, HISTORY_STATE, STATE_RETIRED));
    self
      .journal
      .check_and_mutate(
        journal_row_key(prefix, seq_nr),
        latest_cell_equals(FAMILY_HISTORY, HISTORY_STATE, STATE_ACTIVE),
        retire,
        vec![],
        StorageOperation::Append,
      )
      .await
      .map(|_| ())
  }

  /// 試験用に、aid の履歴（active な行と、まだ書き出されていない head の末尾の履歴）の seq_nr を昇順で返す。
  #[cfg(feature = "test-hooks")]
  pub(super) async fn history(&self, aid: &AidString) -> Result<Vec<SeqNr>, EventStoreError> {
    let operation = StorageOperation::LoadSnapshot;
    let prefix = self.prefix(aid)?;
    let Some(head) = self.read_head(&prefix, aid, operation).await? else {
      return Ok(Vec::new());
    };
    let scan = self
      .scan_history(&prefix, head.seq_nr, self.keep_snapshot_count.unwrap_or(1))
      .await?;
    let mut history = scan.active;
    if self.keep_snapshot_count.is_some() && head.has_snapshot && !scan.tail_written {
      history.push(head.seq_nr);
    }
    history.sort_unstable();
    Ok(history)
  }
}

#[cfg(test)]
#[path = "retention_test.rs"]
mod tests;
