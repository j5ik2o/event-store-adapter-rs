#![cfg(all(feature = "bigtable", feature = "test-hooks"))]

//! Bigtable スナップショット保持（設計 S5: 逆順ページング走査＋古い順退役）の結合試験。

#[path = "bigtable_capture/mod.rs"]
mod bigtable_capture;
#[path = "bigtable_support/mod.rs"]
mod bigtable_support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bigtable_capture::captured_events;
use bigtable_support::{
  cells_in, event, expected_envelope_of, expected_snapshot_envelope_of, journal_key, only_value, options_keeping,
  row_prefix, snapshot, Fixture, Id, Store, TableKind,
};
use event_store_adapter_rs::bigtable::BigtableTestHooks;
use event_store_adapter_rs::{
  AidString, BigtableOptions, BigtableTokenSource, EventStore, EventStoreError, JsonEventSerializer,
  JsonSnapshotSerializer, SeqNr, StorageOperation,
};

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReadRowsObservation {
  reversed: bool,
  rows_limit: i64,
  bigtable_features: Option<String>,
}

type HoldAction = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct S5Hooks {
  delete_failures: AtomicUsize,
  candidates: Mutex<Vec<Vec<SeqNr>>>,
  read_rows: Mutex<Vec<ReadRowsObservation>>,
  arm_hold_on_delete: Mutex<Option<Vec<u8>>>,
  hold_target_key: Mutex<Option<Vec<u8>>>,
  on_hold_match: Mutex<Option<HoldAction>>,
  fail_token_after_retire_key: Mutex<Option<Vec<u8>>>,
  fail_next_token: Arc<AtomicBool>,
}

impl std::fmt::Debug for S5Hooks {
  fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    formatter.debug_struct("S5Hooks").finish()
  }
}

impl S5Hooks {
  fn take_read_rows(&self) -> Vec<ReadRowsObservation> {
    std::mem::take(&mut *self.read_rows.lock().unwrap())
  }
}

fn take_one(remaining: &AtomicUsize) -> bool {
  let mut current = remaining.load(Ordering::SeqCst);
  while current > 0 {
    match remaining.compare_exchange(current, current - 1, Ordering::SeqCst, Ordering::SeqCst) {
      Ok(_) => return true,
      Err(actual) => current = actual,
    }
  }
  false
}

impl BigtableTestHooks for S5Hooks {
  fn before_commit(&self, _: &AidString, _: SeqNr) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn after_commit(&self, _: &AidString, _: SeqNr) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn journal_write_previous(&self, _: &AidString, _: SeqNr) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn journal_write_tail(&self, _: &AidString, _: SeqNr) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn read_events(&self, _: &AidString) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn read_snapshot(&self, _: &AidString) -> Result<(), EventStoreError> {
    Ok(())
  }

  fn retention_delete(&self, _: &AidString, candidates: &[SeqNr]) -> Result<(), EventStoreError> {
    self.candidates.lock().unwrap().push(candidates.to_vec());
    if let Some(key) = self.arm_hold_on_delete.lock().unwrap().take() {
      *self.hold_target_key.lock().unwrap() = Some(key);
    }
    if take_one(&self.delete_failures) {
      return Err(EventStoreError::Storage {
        operation: StorageOperation::Append,
        source: Box::new(std::io::Error::other("injected retention delete failure")),
      });
    }
    Ok(())
  }

  fn on_read_rows(&self, reversed: bool, rows_limit: i64, bigtable_features: Option<&str>) {
    self.read_rows.lock().unwrap().push(ReadRowsObservation {
      reversed,
      rows_limit,
      bigtable_features: bigtable_features.map(str::to_owned),
    });
  }

  fn after_check_and_mutate(&self, row_key: &[u8], predicate_matched: bool) {
    if predicate_matched {
      let mut fail_key = self.fail_token_after_retire_key.lock().unwrap();
      if fail_key.as_deref() == Some(row_key) {
        *fail_key = None;
        self.fail_next_token.store(true, Ordering::SeqCst);
      }
    }
    let matched_hold = {
      let mut target = self.hold_target_key.lock().unwrap();
      if predicate_matched && target.as_deref() == Some(row_key) {
        *target = None;
        true
      } else {
        false
      }
    };
    if matched_hold {
      let action = self.on_hold_match.lock().unwrap().take();
      if let Some(action) = action {
        action();
      }
    }
  }
}

struct ToggleFailTokenSource {
  fail_next: Arc<AtomicBool>,
}

#[async_trait]
impl BigtableTokenSource for ToggleFailTokenSource {
  async fn access_token(&self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(Box::new(std::io::Error::other("injected mid-retire token failure")));
    }
    Ok("tok-s5-test".to_string())
  }
}

async fn open_with_s5_hooks(fixture: &Fixture, options: BigtableOptions, hooks: Arc<S5Hooks>) -> Store {
  Store::open_with_hooks(
    fixture.connection().await,
    fixture.tables.clone(),
    options,
    Arc::new(JsonEventSerializer::new()),
    Arc::new(JsonSnapshotSerializer::new()),
    hooks,
  )
  .await
  .expect("フック付きストアを開ける")
}

async fn history_state(fixture: &Fixture, prefix: &[u8], seq: u64) -> Option<Vec<u8>> {
  let row = fixture.raw_row(TableKind::Journal, &journal_key(prefix, seq)).await;
  only_value(&row, "history", "state")
}

#[tokio::test]
async fn should_oldest_first_partial_failure_preserve_monotonicity_and_recover_completely() {
  captured_events();
  let options = options_keeping(1);
  let fixture = Fixture::initialized(&options).await;
  let hooks = Arc::new(S5Hooks::default());
  let token_source: Arc<dyn BigtableTokenSource> = Arc::new(ToggleFailTokenSource {
    fail_next: hooks.fail_next_token.clone(),
  });
  let store = Store::open_with_hooks_and_token_source(
    fixture.connection().await,
    fixture.tables.clone(),
    options,
    Arc::new(JsonEventSerializer::new()),
    Arc::new(JsonSnapshotSerializer::new()),
    token_source,
    hooks.clone(),
  )
  .await
  .expect("ストアを開ける");
  let id = Id::new("Order", "s5-partial-failure");
  let prefix = row_prefix(&id.aid(), None);

  // seq 1..=3 の退役を止めて active バックログを積む。
  hooks.delete_failures.store(3, Ordering::SeqCst);
  for seq in 1..=3 {
    store
      .persist_event_and_snapshot(event(&id, seq), snapshot(seq))
      .await
      .unwrap();
  }
  hooks.delete_failures.store(0, Ordering::SeqCst);
  for seq in 1..=3 {
    assert_eq!(history_state(&fixture, &prefix, seq).await, Some(b"active".to_vec()));
  }

  // seq 4 の保持では [1, 2, 3] を古い順に退役する。行 1 の退役成功直後に次 RPC のトークン取得を失敗させる。
  *hooks.fail_token_after_retire_key.lock().unwrap() = Some(journal_key(&prefix, 1));
  store
    .persist_event_and_snapshot(event(&id, 4), snapshot(4))
    .await
    .unwrap();

  assert_eq!(hooks.candidates.lock().unwrap().last(), Some(&vec![1, 2, 3]));
  assert!(
    captured_events()
      .categories_and_phases_of("event_store_adapter::retention", &id.aid())
      .iter()
      .any(|(category, phase)| category == "retention-failure" && phase.as_deref() == Some("retention-delete")),
    "途中失敗の retention-delete 通知が記録される"
  );
  assert_eq!(
    history_state(&fixture, &prefix, 1).await,
    Some(b"retired".to_vec()),
    "最古の行 1 が先に退役される"
  );
  assert_eq!(
    history_state(&fixture, &prefix, 2).await,
    Some(b"active".to_vec()),
    "行 2 で途中失敗したため active のまま（単調性を保つ）"
  );
  assert_eq!(history_state(&fixture, &prefix, 3).await, Some(b"active".to_vec()));
  assert_eq!(history_state(&fixture, &prefix, 4).await, Some(b"active".to_vec()));

  // 次のスナップショット追記（seq 5）で残りの [2, 3, 4] が完全に回収される。
  store
    .persist_event_and_snapshot(event(&id, 5), snapshot(5))
    .await
    .unwrap();
  for seq in 1..=4 {
    let row = fixture.raw_row(TableKind::Journal, &journal_key(&prefix, seq)).await;
    assert_eq!(only_value(&row, "history", "state"), Some(b"retired".to_vec()));
    assert!(cells_in(&row, "history", "envelope").is_empty());
    assert_eq!(
      only_value(&row, "event", "envelope"),
      Some(expected_envelope_of(&id, seq))
    );
  }
  assert_eq!(history_state(&fixture, &prefix, 5).await, Some(b"active".to_vec()));
}

#[tokio::test]
async fn should_multi_page_backlog_recovery_retire_all_expired_across_pages() {
  captured_events();
  let options = options_keeping(1);
  let fixture = Fixture::initialized(&options).await;
  let hooks = Arc::new(S5Hooks::default());
  let store = open_with_s5_hooks(&fixture, options, hooks.clone()).await;
  let id = Id::new("Order", "s5-backlog");
  let prefix = row_prefix(&id.aid(), None);

  // 22 件のスナップショット追記（1..=22）をすべて退役失敗させて連続 active バックログを積む。
  hooks.delete_failures.store(22, Ordering::SeqCst);
  for seq in 1..=22 {
    store
      .persist_event_and_snapshot(event(&id, seq), snapshot(seq))
      .await
      .unwrap();
  }
  hooks.delete_failures.store(0, Ordering::SeqCst);
  for seq in 1..=22 {
    assert_eq!(
      history_state(&fixture, &prefix, seq).await,
      Some(b"active".to_vec()),
      "バックログ蓄積後: 行 {seq} は active"
    );
  }

  hooks.take_read_rows();
  store
    .persist_event_and_snapshot(event(&id, 23), snapshot(23))
    .await
    .unwrap();

  let reversed_reads: Vec<_> = hooks.take_read_rows().into_iter().filter(|obs| obs.reversed).collect();
  assert!(
    reversed_reads.len() >= 3,
    "23 件の active バックログは初期 3 → 6 → 12 → 24 の複数ページで走査される: {reversed_reads:?}"
  );
  assert_eq!(reversed_reads[0].rows_limit, 3);
  assert_eq!(reversed_reads[1].rows_limit, 6);
  assert_eq!(reversed_reads[2].rows_limit, 12);
  for obs in &reversed_reads {
    assert_eq!(obs.bigtable_features.as_deref(), Some("CAE="));
    assert!(obs.rows_limit > 0 && obs.rows_limit <= 1024);
  }

  for seq in 1..=22 {
    let row = fixture.raw_row(TableKind::Journal, &journal_key(&prefix, seq)).await;
    assert_eq!(only_value(&row, "history", "state"), Some(b"retired".to_vec()));
    assert!(cells_in(&row, "history", "envelope").is_empty());
  }
  assert_eq!(history_state(&fixture, &prefix, 23).await, Some(b"active".to_vec()));
}

async fn assert_steady_state_scan_structure(height: u64, snap_interval: u64, keep: usize) {
  let options = options_keeping(keep);
  let fixture = Fixture::initialized(&options).await;
  let hooks = Arc::new(S5Hooks::default());
  let store = open_with_s5_hooks(&fixture, options, hooks.clone()).await;
  let id = Id::new("Order", &format!("s5-h{height}-i{snap_interval}"));
  let prefix = row_prefix(&id.aid(), None);

  // 高速に定常状態の journal（最新 keep 件が active、それより古いスナップショットが retired、中間はイベントのみ）と head を構築。
  let snap_seqs: Vec<u64> = (1..=height).filter(|seq| seq % snap_interval == 0).collect();
  let active_start = snap_seqs.len().saturating_sub(keep);
  let active_cutoff = snap_seqs.get(active_start).copied().unwrap_or(u64::MAX);
  let last_snap = snap_seqs.last().copied().unwrap();

  for seq in 1..=height {
    let key = journal_key(&prefix, seq);
    let has_snap = seq % snap_interval == 0;
    fixture
      .raw_put(
        TableKind::Journal,
        &key,
        "event",
        "envelope",
        0,
        &expected_envelope_of(&id, seq),
      )
      .await;
    fixture
      .raw_put(
        TableKind::Journal,
        &key,
        "event",
        "has_snapshot",
        0,
        if has_snap { b"1" } else { b"0" },
      )
      .await;
    if has_snap {
      if seq >= active_cutoff {
        fixture
          .raw_put(TableKind::Journal, &key, "history", "state", 0, b"active")
          .await;
        fixture
          .raw_put(
            TableKind::Journal,
            &key,
            "history",
            "envelope",
            0,
            &expected_snapshot_envelope_of(seq),
          )
          .await;
      } else {
        fixture
          .raw_put(TableKind::Journal, &key, "history", "state", 0, b"retired")
          .await;
      }
    }
  }
  fixture
    .raw_put(
      TableKind::Head,
      &prefix,
      "head",
      "seq_nr",
      0,
      &bigtable_support::head_seq_nr_text(height),
    )
    .await;
  fixture
    .raw_put(
      TableKind::Head,
      &prefix,
      "head",
      "last_event",
      0,
      &expected_envelope_of(&id, height),
    )
    .await;
  fixture
    .raw_put(
      TableKind::Head,
      &prefix,
      "head",
      "has_snapshot",
      0,
      if height == last_snap { b"1" } else { b"0" },
    )
    .await;
  fixture
    .raw_put(
      TableKind::Head,
      &prefix,
      "snapshot",
      "current",
      0,
      &expected_snapshot_envelope_of(last_snap),
    )
    .await;

  hooks.take_read_rows();
  let next_seq = height + 1;
  store
    .persist_event_and_snapshot(event(&id, next_seq), snapshot(next_seq))
    .await
    .unwrap();

  let observations = hooks.take_read_rows();
  let reversed_reads: Vec<_> = observations.iter().filter(|obs| obs.reversed).collect();
  let forward_reads: Vec<_> = observations.iter().filter(|obs| !obs.reversed).collect();

  assert_eq!(
    reversed_reads.len(),
    1,
    "h={height}, interval={snap_interval}: 定常時は常に 1 RPC で終わる: {reversed_reads:?}"
  );
  assert_eq!(reversed_reads[0].rows_limit, (keep as i64) + 2);
  assert_eq!(reversed_reads[0].bigtable_features.as_deref(), Some("CAE="));

  assert!(!forward_reads.is_empty(), "同じ追記内に非保持の read_row があること");
  for obs in forward_reads {
    assert_eq!(obs.rows_limit, 0);
    assert_eq!(obs.bigtable_features, None);
  }

  // 最古の active だったスナップショットが retired になり、新しい末尾が active。
  assert_eq!(
    history_state(&fixture, &prefix, active_cutoff).await,
    Some(b"retired".to_vec())
  );
  assert_eq!(
    history_state(&fixture, &prefix, next_seq).await,
    Some(b"active".to_vec())
  );
}

#[tokio::test]
async fn should_reverse_scan_stay_bounded_independent_of_height_with_event_only_rows() {
  captured_events();
  assert_steady_state_scan_structure(100, 4, 3).await;
  assert_steady_state_scan_structure(400, 20, 3).await;
}

#[tokio::test]
async fn should_concurrent_writers_with_held_retire_response_preserve_keep_count_without_leaks() {
  captured_events();
  let timeout = Duration::from_secs(60);
  let options = options_keeping(2);
  let fixture = Fixture::initialized(&options).await;
  let id = Id::new("Order", "s5-concurrent");
  let prefix = row_prefix(&id.aid(), None);

  let seeder = fixture.open(options.clone()).await.unwrap();
  for seq in 1..=3 {
    seeder
      .persist_event_and_snapshot(event(&id, seq), snapshot(seq))
      .await
      .unwrap();
  }
  assert_eq!(history_state(&fixture, &prefix, 1).await, Some(b"retired".to_vec()));
  assert_eq!(history_state(&fixture, &prefix, 2).await, Some(b"active".to_vec()));
  assert_eq!(history_state(&fixture, &prefix, 3).await, Some(b"active".to_vec()));

  // Writer A 専用 Hooks で seq 4 追記時の行 2 退役応答を保留し、その間にフックなし Writer B が seq 5 を完走する。
  let (paused_tx, paused_rx) = channel();
  let (resume_tx, resume_rx) = channel();
  let env_a = fixture.env();
  let id_a = id.clone();
  let options_a = options.clone();
  let target_key = journal_key(&prefix, 2);

  let writer_a = std::thread::spawn(move || {
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap();
    runtime.block_on(async move {
      let hooks_a = Arc::new(S5Hooks::default());
      *hooks_a.arm_hold_on_delete.lock().unwrap() = Some(target_key);
      *hooks_a.on_hold_match.lock().unwrap() = Some(Box::new(move || {
        paused_tx.send(()).unwrap();
        resume_rx.recv_timeout(timeout).unwrap();
      }));
      let store_a = Store::open_with_hooks(
        env_a.connection().await,
        env_a.tables.clone(),
        options_a,
        Arc::new(JsonEventSerializer::new()),
        Arc::new(JsonSnapshotSerializer::new()),
        hooks_a,
      )
      .await
      .unwrap();
      store_a
        .persist_event_and_snapshot(event(&id_a, 4), snapshot(4))
        .await
        .unwrap();
    });
  });

  paused_rx.recv_timeout(timeout).unwrap();

  let writer_b = fixture.open(options).await.unwrap();
  writer_b
    .persist_event_and_snapshot(event(&id, 5), snapshot(5))
    .await
    .unwrap();

  resume_tx.send(()).unwrap();
  writer_a.join().unwrap();

  for seq in 1..=3 {
    let row = fixture.raw_row(TableKind::Journal, &journal_key(&prefix, seq)).await;
    assert_eq!(
      only_value(&row, "history", "state"),
      Some(b"retired".to_vec()),
      "行 {seq} はリークせず retired"
    );
    assert!(cells_in(&row, "history", "envelope").is_empty());
  }
  for seq in 4..=5 {
    assert_eq!(
      history_state(&fixture, &prefix, seq).await,
      Some(b"active".to_vec()),
      "最新 keep=2 の行 {seq} は active で保護される"
    );
  }
  assert!(captured_events()
    .categories_of("event_store_adapter::retention", &id.aid())
    .is_empty());
}

#[tokio::test]
async fn should_legacy_descending_gap_still_protect_newest_keep_snapshots() {
  captured_events();
  let options = options_keeping(2);
  let fixture = Fixture::initialized(&options).await;
  let hooks = Arc::new(S5Hooks::default());
  let store = open_with_s5_hooks(&fixture, options, hooks.clone()).await;
  let id = Id::new("Order", "s5-legacy-gap");
  let prefix = row_prefix(&id.aid(), None);

  hooks.delete_failures.store(3, Ordering::SeqCst);
  for seq in 1..=3 {
    store
      .persist_event_and_snapshot(event(&id, seq), snapshot(seq))
      .await
      .unwrap();
  }
  hooks.delete_failures.store(0, Ordering::SeqCst);

  // 旧実装（降順退役）の途中失敗で生じるギャップ（行 1 = active の上に行 2 = retired）を直接構成する。
  fixture.raw_retire_history(&journal_key(&prefix, 2)).await;
  assert_eq!(history_state(&fixture, &prefix, 1).await, Some(b"active".to_vec()));
  assert_eq!(history_state(&fixture, &prefix, 2).await, Some(b"retired".to_vec()));
  assert_eq!(history_state(&fixture, &prefix, 3).await, Some(b"active".to_vec()));

  store
    .persist_event_and_snapshot(event(&id, 4), snapshot(4))
    .await
    .unwrap();

  assert_eq!(
    history_state(&fixture, &prefix, 3).await,
    Some(b"active".to_vec()),
    "最新 keep=2 の行 3 が保護される"
  );
  assert_eq!(
    history_state(&fixture, &prefix, 4).await,
    Some(b"active".to_vec()),
    "最新 keep=2 の行 4 が保護される"
  );
  assert_eq!(history_state(&fixture, &prefix, 2).await, Some(b"retired".to_vec()));
}
