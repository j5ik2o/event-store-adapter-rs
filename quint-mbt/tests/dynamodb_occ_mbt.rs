use event_store_adapter_quint_mbt_rs::{
  EventPayload, EventStoreOccDriver, HighContentionModelState, HighContentionProfile, SeqBits, StandardModelState,
  StandardProfile, StoreInstance, SwallowOptimisticLockStore, TestAid,
};
use event_store_adapter_rs::{EventStoreForMemory, MemoryStorage, RetentionSettings};
use quint_connect::quint_run;

fn new_memory_store() -> StoreInstance<EventStoreForMemory<TestAid, SeqBits, EventPayload>, ()> {
  let storage = MemoryStorage::new(RetentionSettings::current_only()).expect("memory storage");
  StoreInstance {
    store: EventStoreForMemory::new(storage),
    guard: (),
  }
}

#[quint_run(
  spec = "../.github/quint/dynamodb_occ_mbt.qnt",
  main = "dynamodbOccMbt",
  step = "stepMbt",
  max_samples = 50,
  max_steps = 30,
  seed = "7"
)]
#[ignore = "requires quint CLI on PATH; run with --ignored"]
fn should_match_dynamodb_occ_mbt_on_memory_store() -> impl Driver {
  EventStoreOccDriver::<StandardProfile, StandardModelState, _, _, _>::new(new_memory_store, false)
}

#[quint_run(
  spec = "../.github/quint/dynamodb_occ_mbt.qnt",
  main = "dynamodbOccHighContentionMbt",
  step = "stepMbt",
  max_samples = 50,
  max_steps = 30,
  seed = "7"
)]
#[ignore = "requires quint CLI on PATH; run with --ignored"]
fn should_match_dynamodb_occ_high_contention_mbt_on_memory_store() -> impl Driver {
  EventStoreOccDriver::<HighContentionProfile, HighContentionModelState, _, _, _>::new(new_memory_store, false)
}

#[test]
#[ignore = "requires quint CLI on PATH; run with --ignored"]
fn should_detect_injected_seq_nr_bug_as_negative_control() {
  let driver = EventStoreOccDriver::<StandardProfile, StandardModelState, _, _, _>::new(new_memory_store, true);
  let config = quint_connect::runner::Config {
    test_name: "negative_control_seq_nr_bug".to_string(),
    gen_config: quint_connect::runner::RunConfig {
      spec: "../.github/quint/dynamodb_occ_mbt.qnt".to_string(),
      main: Some("dynamodbOccMbt".to_string()),
      init: None,
      step: Some("stepMbt".to_string()),
      max_samples: Some(20),
      max_steps: Some(30),
      seed: "7".to_string(),
    },
  };
  let err = quint_connect::runner::run_test(driver, config).expect_err("injected seq_nr bug must be detected");
  assert!(
    err.to_string().contains("State invariant failed"),
    "expected State invariant failed, got: {err}"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run with --ignored"]
fn should_detect_swallowed_optimistic_lock_as_negative_control() {
  let driver = EventStoreOccDriver::<HighContentionProfile, HighContentionModelState, _, _, _>::new(
    || {
      let base = new_memory_store();
      StoreInstance {
        store: SwallowOptimisticLockStore::new(base.store),
        guard: (),
      }
    },
    false,
  );
  let config = quint_connect::runner::Config {
    test_name: "negative_control_swallowed_occ".to_string(),
    gen_config: quint_connect::runner::RunConfig {
      spec: "../.github/quint/dynamodb_occ_mbt.qnt".to_string(),
      main: Some("dynamodbOccHighContentionMbt".to_string()),
      init: None,
      step: Some("stepMbt".to_string()),
      max_samples: Some(20),
      max_steps: Some(30),
      seed: "7".to_string(),
    },
  };
  let err =
    quint_connect::runner::run_test(driver, config).expect_err("swallowed OptimisticLock error must be detected");
  assert!(
    err.to_string().contains("State invariant failed"),
    "expected State invariant failed, got: {err}"
  );
}

#[cfg(feature = "sqlite")]
mod sqlite_mbt {
  use super::*;
  use event_store_adapter_rs::{initialize_sqlite_store, EventStoreForSqlite, SqliteOptions};
  use tempfile::TempDir;

  fn new_sqlite_store() -> StoreInstance<EventStoreForSqlite<TestAid, SeqBits, EventPayload>, TempDir> {
    let dir = TempDir::new().expect("tempdir for sqlite mbt");
    let db = dir.path().join("store.sqlite");
    let options = SqliteOptions::default();
    initialize_sqlite_store(&db, &options).expect("initialize sqlite store");
    let store = EventStoreForSqlite::open(&db, options).expect("open sqlite store");
    StoreInstance { store, guard: dir }
  }

  #[quint_run(
    spec = "../.github/quint/dynamodb_occ_mbt.qnt",
    main = "dynamodbOccMbt",
    step = "stepMbt",
    max_samples = 30,
    max_steps = 30,
    seed = "7"
  )]
  #[ignore = "requires quint CLI on PATH; run with --ignored"]
  fn should_match_dynamodb_occ_mbt_on_sqlite_store() -> impl Driver {
    EventStoreOccDriver::<StandardProfile, StandardModelState, _, _, _>::new(new_sqlite_store, false)
  }

  #[quint_run(
    spec = "../.github/quint/dynamodb_occ_mbt.qnt",
    main = "dynamodbOccHighContentionMbt",
    step = "stepMbt",
    max_samples = 30,
    max_steps = 30,
    seed = "7"
  )]
  #[ignore = "requires quint CLI on PATH; run with --ignored"]
  fn should_match_dynamodb_occ_high_contention_mbt_on_sqlite_store() -> impl Driver {
    EventStoreOccDriver::<HighContentionProfile, HighContentionModelState, _, _, _>::new(new_sqlite_store, false)
  }
}
