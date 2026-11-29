#![cfg(all(feature = "spanner", feature = "test-hooks"))]

mod caller_runtime_support;
mod spanner_support;

use caller_runtime_support::{assert_caller_not_blocked, measure_caller_stall, SlowProxy};
use event_store_adapter_rs::{EventStore, SnapshotEnvelope, SpannerOptions};
use spanner_support::{event, snapshot, Env, Fixture, Id, Store};

/// Spanner エミュレーターの前に遅らせる中継を置き、中継を通して開いたストアを返す。
async fn store_through_proxy(fixture: &Fixture) -> (SlowProxy, Store) {
  let proxy = SlowProxy::start(fixture.port);
  let env = Env {
    port: proxy.port(),
    ..fixture.env()
  };
  let store = env.open(SpannerOptions::default()).await.unwrap();
  (proxy, store)
}

// `#[tokio::test]` のランタイムはスレッドが 1 つだけなので、そのスレッドを塞ぐと、ほかのタスクは進まない。
#[tokio::test]
async fn should_persist_event_keep_the_calling_runtime_thread_free_while_waiting_for_spanner() {
  let fixture = Fixture::initialized(&SpannerOptions::default()).await;
  let (proxy, store) = store_through_proxy(&fixture).await;
  let id = Id::order();
  proxy.delay_responses();

  let (result, stall) = measure_caller_stall("persist_event", store.persist_event(event(&id, 1))).await;

  result.unwrap();
  assert_caller_not_blocked("persist_event", &stall);
}

#[tokio::test]
async fn should_persist_event_and_snapshot_keep_the_calling_runtime_thread_free_while_waiting_for_spanner() {
  let fixture = Fixture::initialized(&SpannerOptions::default()).await;
  let (proxy, store) = store_through_proxy(&fixture).await;
  let id = Id::order();
  proxy.delay_responses();

  let (result, stall) = measure_caller_stall(
    "persist_event_and_snapshot",
    store.persist_event_and_snapshot(event(&id, 1), snapshot(1)),
  )
  .await;

  result.unwrap();
  assert_caller_not_blocked("persist_event_and_snapshot", &stall);
}

#[tokio::test]
async fn should_get_events_keep_the_calling_runtime_thread_free_while_waiting_for_spanner() {
  let fixture = Fixture::initialized(&SpannerOptions::default()).await;
  let (proxy, store) = store_through_proxy(&fixture).await;
  let id = Id::order();
  store.persist_event(event(&id, 1)).await.unwrap();
  store.persist_event(event(&id, 2)).await.unwrap();
  proxy.delay_responses();

  let (result, stall) = measure_caller_stall(
    "get_events_by_id_since_seq_nr",
    store.get_events_by_id_since_seq_nr(&id, 1),
  )
  .await;

  assert_eq!(result.unwrap(), vec![event(&id, 1), event(&id, 2)]);
  assert_caller_not_blocked("get_events_by_id_since_seq_nr", &stall);
}

#[tokio::test]
async fn should_get_latest_snapshot_keep_the_calling_runtime_thread_free_while_waiting_for_spanner() {
  let fixture = Fixture::initialized(&SpannerOptions::default()).await;
  let (proxy, store) = store_through_proxy(&fixture).await;
  let id = Id::order();
  store
    .persist_event_and_snapshot(event(&id, 1), snapshot(1))
    .await
    .unwrap();
  proxy.delay_responses();

  let (result, stall) = measure_caller_stall("get_latest_snapshot_by_id", store.get_latest_snapshot_by_id(&id)).await;

  let read = result.unwrap().expect("ヘッドがある");
  assert_eq!(
    (read.head_seq_nr(), read.snapshot().map(SnapshotEnvelope::seq_nr)),
    (1, Some(1))
  );
  assert_caller_not_blocked("get_latest_snapshot_by_id", &stall);
}
