//! 保持の逆順ページサイズと境界値の単体試験。
//! `retention.rs` の末尾から `#[cfg(test)] #[path = "retention_test.rs"] mod tests;` で結ぶ。

use super::{initial_page_size, MAX_PAGE_SIZE};
use crate::bigtable::keys::{journal_row_key, journal_seq_nr};
use crate::seq_nr::SEQ_NR_MAX;

#[test]
fn should_initial_page_size_clamp_without_overflow() {
  assert_eq!(initial_page_size(1), 3);
  assert_eq!(initial_page_size(3), 5);
  assert_eq!(initial_page_size(1022), MAX_PAGE_SIZE);
  assert_eq!(initial_page_size(1023), MAX_PAGE_SIZE);
  assert_eq!(initial_page_size(usize::MAX), MAX_PAGE_SIZE);
}

#[test]
fn should_upper_exclusive_stay_within_u64_for_seq_nr_bounds() {
  let prefix = b"prefix";
  for h in [1u64, SEQ_NR_MAX] {
    let upper_exclusive = h.checked_add(1).expect("SEQ_NR_MAX + 1 は u64 に収まる");
    let start = journal_row_key(prefix, 1);
    let end = journal_row_key(prefix, upper_exclusive);
    assert!(start < end, "h = {h}: 前向き範囲が成り立つ");
    assert_eq!(journal_seq_nr(prefix, &end), Some(upper_exclusive));
  }
}
