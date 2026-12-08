use std::collections::BTreeMap;
use std::marker::PhantomData;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use event_store_adapter_rs::{
  AggregateId, ContractRule, EventEnvelope, EventStore, EventStoreError, SnapshotEnvelope, SnapshotRead,
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

/// Aggregate ID used by the Quint OCC model-based tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestAid(pub i64);

impl AggregateId for TestAid {
  fn type_name(&self) -> String {
    "Account".to_string()
  }

  fn value(&self) -> String {
    self.0.to_string()
  }
}

/// Fixed-width sequence bitset matching `SeqBits` in `dynamodb_occ.qnt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeqBits {
  pub s1: bool,
  pub s2: bool,
  pub s3: bool,
  pub s4: bool,
  pub s5: bool,
}

impl SeqBits {
  /// Returns a new bitset with bit `k` set.
  pub fn add(&self, k: i64) -> Self {
    Self {
      s1: self.s1 || k == 1,
      s2: self.s2 || k == 2,
      s3: self.s3 || k == 3,
      s4: self.s4 || k == 4,
      s5: self.s5 || k == 5,
    }
  }

  /// Returns the union of two bitsets.
  pub fn union(&self, other: &Self) -> Self {
    Self {
      s1: self.s1 || other.s1,
      s2: self.s2 || other.s2,
      s3: self.s3 || other.s3,
      s4: self.s4 || other.s4,
      s5: self.s5 || other.s5,
    }
  }

  /// Reports whether two bitsets share any set bit.
  pub fn overlaps(&self, other: &Self) -> bool {
    (self.s1 && other.s1)
      || (self.s2 && other.s2)
      || (self.s3 && other.s3)
      || (self.s4 && other.s4)
      || (self.s5 && other.s5)
  }

  /// Returns the highest set bit index or `fallback` if none is greater.
  pub fn max_bit(&self, fallback: i64) -> i64 {
    if self.s5 && 5 > fallback {
      5
    } else if self.s4 && 4 > fallback {
      4
    } else if self.s3 && 3 > fallback {
      3
    } else if self.s2 && 2 > fallback {
      2
    } else if self.s1 && 1 > fallback {
      1
    } else {
      fallback
    }
  }
}

/// Write error classification matching `WriteError` in `dynamodb_occ.qnt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub enum WriteError {
  NoError,
  OptimisticLock,
  ContractViolationGap,
  ContractViolationZeroSeq,
  ContractViolationSnapSeq,
}

/// Client phase matching `WriterPhase` in `dynamodb_occ.qnt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
pub enum WriterPhase {
  Idle,
  ReadHeadOnly,
  ReadSnapOnly,
  SnapshotReadDone,
  ReadyToWrite,
  Conflict,
}

/// Per-writer state matching `WriterState` in `dynamodb_occ.qnt`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriterState {
  pub phase: WriterPhase,
  pub aid: i64,
  pub observed_head_seq: i64,
  pub observed_has_snap: bool,
  pub observed_snap_seq: i64,
  pub observed_snap_bits: SeqBits,
  pub loaded_seq_nr: i64,
  pub loaded_bits: SeqBits,
  pub loaded_has_duplicate: bool,
  pub had_conflict: bool,
  pub last_error: WriteError,
}

impl Default for WriterState {
  fn default() -> Self {
    Self {
      phase: WriterPhase::Idle,
      aid: 0,
      observed_head_seq: 0,
      observed_has_snap: false,
      observed_snap_seq: 0,
      observed_snap_bits: SeqBits::default(),
      loaded_seq_nr: 0,
      loaded_bits: SeqBits::default(),
      loaded_has_duplicate: false,
      had_conflict: false,
      last_error: WriteError::NoError,
    }
  }
}

/// Event payload persisted in the real store so `journal` entries can be read back and verified.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventPayload {
  pub event_id: i64,
}

/// Observable store and writer state verified after every Quint step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservableState {
  pub journal: BTreeMap<i64, i64>,
  pub head_seq: BTreeMap<i64, i64>,
  pub snap_seq: BTreeMap<i64, i64>,
  pub snap_bits: BTreeMap<i64, SeqBits>,
  pub writers: BTreeMap<i64, WriterState>,
}

/// Model profile constants matching a module in `.github/quint/dynamodb_occ_mbt.qnt`.
pub trait MbtProfile {
  const AGGREGATES: &'static [i64];
  const WRITERS: &'static [i64];
  const MAX_SEQ: i64;
}

/// Standard profile (`dynamodbOccMbt`: 2 aggregates, 3 writers, `MAX_SEQ = 4`).
pub struct StandardProfile;

impl MbtProfile for StandardProfile {
  const AGGREGATES: &'static [i64] = &[1, 2];
  const MAX_SEQ: i64 = 4;
  const WRITERS: &'static [i64] = &[1, 2, 3];
}

/// High-contention profile (`dynamodbOccHighContentionMbt`: 1 aggregate, 3 writers, `MAX_SEQ = 5`).
pub struct HighContentionProfile;

impl MbtProfile for HighContentionProfile {
  const AGGREGATES: &'static [i64] = &[1];
  const MAX_SEQ: i64 = 5;
  const WRITERS: &'static [i64] = &[1, 2, 3];
}

/// ITF state wrapper for `dynamodbOccMbt`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StandardModelState {
  #[serde(rename = "dynamodbOccMbt::occ::journal")]
  pub journal: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccMbt::occ::headSeq")]
  pub head_seq: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccMbt::occ::snapSeq")]
  pub snap_seq: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccMbt::occ::snapBits")]
  pub snap_bits: BTreeMap<i64, SeqBits>,
  #[serde(rename = "dynamodbOccMbt::occ::writers")]
  pub writers: BTreeMap<i64, WriterState>,
}

impl From<ObservableState> for StandardModelState {
  fn from(s: ObservableState) -> Self {
    Self {
      journal: s.journal,
      head_seq: s.head_seq,
      snap_seq: s.snap_seq,
      snap_bits: s.snap_bits,
      writers: s.writers,
    }
  }
}

/// ITF state wrapper for `dynamodbOccHighContentionMbt`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HighContentionModelState {
  #[serde(rename = "dynamodbOccHighContentionMbt::occ::journal")]
  pub journal: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccHighContentionMbt::occ::headSeq")]
  pub head_seq: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccHighContentionMbt::occ::snapSeq")]
  pub snap_seq: BTreeMap<i64, i64>,
  #[serde(rename = "dynamodbOccHighContentionMbt::occ::snapBits")]
  pub snap_bits: BTreeMap<i64, SeqBits>,
  #[serde(rename = "dynamodbOccHighContentionMbt::occ::writers")]
  pub writers: BTreeMap<i64, WriterState>,
}

impl From<ObservableState> for HighContentionModelState {
  fn from(s: ObservableState) -> Self {
    Self {
      journal: s.journal,
      head_seq: s.head_seq,
      snap_seq: s.snap_seq,
      snap_bits: s.snap_bits,
      writers: s.writers,
    }
  }
}

/// Guard + store pair created fresh on every `init` step.
pub struct StoreInstance<S, G> {
  pub store: S,
  pub guard: G,
}

/// Generic `quint-connect` driver targeting any public `EventStore` implementation.
pub struct EventStoreOccDriver<P, St, S, G, F>
where
  P: MbtProfile,
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
  F: FnMut() -> StoreInstance<S, G>, {
  rt: tokio::runtime::Runtime,
  factory: F,
  instance: Option<StoreInstance<S, G>>,
  writers: BTreeMap<i64, WriterState>,
  next_event_id: i64,
  inject_wrong_seq_bug: bool,
  _marker: PhantomData<(P, St)>,
}

impl<P, St, S, G, F> EventStoreOccDriver<P, St, S, G, F>
where
  P: MbtProfile,
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
  F: FnMut() -> StoreInstance<S, G>,
{
  /// Creates a new driver with an optional fault injection flag for negative-control testing.
  pub fn new(factory: F, inject_wrong_seq_bug: bool) -> Self {
    let rt = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("failed to build tokio current-thread runtime");
    Self {
      rt,
      factory,
      instance: None,
      writers: BTreeMap::new(),
      next_event_id: 1,
      inject_wrong_seq_bug,
      _marker: PhantomData,
    }
  }

  fn store(&self) -> Result<&S> {
    self
      .instance
      .as_ref()
      .map(|i| &i.store)
      .ok_or_else(|| anyhow::anyhow!("driver step invoked before init"))
  }

  fn event_key(a: i64, seq: i64) -> i64 {
    a * (P::MAX_SEQ + 1) + seq
  }

  fn fixed_ts() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("valid fixed timestamp")
  }

  fn map_write_error(err: EventStoreError) -> Result<WriteError> {
    match err {
      EventStoreError::OptimisticLock { .. } => Ok(WriteError::OptimisticLock),
      EventStoreError::ContractViolation { rule, .. } => match rule {
        ContractRule::W6 => Ok(WriteError::ContractViolationZeroSeq),
        ContractRule::W8Gap => Ok(WriteError::ContractViolationGap),
        ContractRule::W9 => Ok(WriteError::ContractViolationSnapSeq),
        ContractRule::T9
        | ContractRule::T11
        | ContractRule::T12
        | ContractRule::T13
        | ContractRule::ItemSizeLimit
        | ContractRule::EnvelopeSizeLimit => anyhow::bail!("unexpected ContractViolation rule: {rule}"),
        other => anyhow::bail!("unexpected non-exhaustive ContractRule: {other}"),
      },
      EventStoreError::Serialization { phase, source } => {
        anyhow::bail!("unexpected Serialization error ({phase}): {source}")
      }
      EventStoreError::Configuration { reason } => {
        anyhow::bail!("unexpected Configuration error: {reason}")
      }
      EventStoreError::Storage { operation, source } => {
        anyhow::bail!("unexpected Storage error ({operation}): {source}")
      }
      other => anyhow::bail!("unexpected non-exhaustive EventStoreError: {other}"),
    }
  }

  fn reset(&mut self) {
    self.instance = Some((self.factory)());
    self.writers = P::WRITERS.iter().map(|&w| (w, WriterState::default())).collect();
    self.next_event_id = 1;
  }

  fn read_latest_snapshot(&mut self, w: i64, a: i64, keep_had_conflict: bool) -> Result {
    let store = self.store()?;
    let read = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(a)))?;
    let (h_seq, has_snap, snap_seq, snap_bits) = match read {
      None => (0, false, 0, SeqBits::default()),
      Some(sr) => {
        let h = sr.head_seq_nr() as i64;
        match sr.snapshot() {
          None => (h, false, 0, SeqBits::default()),
          Some(s) => (h, true, s.seq_nr() as i64, s.aggregate().clone()),
        }
      }
    };
    self.writers.insert(
      w,
      WriterState {
        phase: WriterPhase::SnapshotReadDone,
        aid: a,
        observed_head_seq: h_seq,
        observed_has_snap: has_snap,
        observed_snap_seq: snap_seq,
        observed_snap_bits: snap_bits,
        had_conflict: keep_had_conflict,
        ..WriterState::default()
      },
    );
    Ok(())
  }

  fn read_events_since(&mut self, w: i64) -> Result {
    let cur = self
      .writers
      .get(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?
      .clone();
    let start_seq = if cur.observed_head_seq == 0 {
      1
    } else if cur.observed_has_snap {
      cur.observed_snap_seq + 1
    } else {
      1
    };
    let base_seq = if cur.observed_head_seq == 0 {
      0
    } else if cur.observed_has_snap {
      cur.observed_snap_seq
    } else {
      0
    };
    let base_bits = if cur.observed_head_seq == 0 {
      SeqBits::default()
    } else if cur.observed_has_snap {
      cur.observed_snap_bits.clone()
    } else {
      SeqBits::default()
    };
    let store = self.store()?;
    let events = self
      .rt
      .block_on(store.get_events_by_id_since_seq_nr(&TestAid(cur.aid), start_seq as u64))?;
    let mut fetched = SeqBits::default();
    for ev in &events {
      fetched = fetched.add(ev.seq_nr() as i64);
    }
    let restored_bits = base_bits.union(&fetched);
    let restored_dup = base_bits.overlaps(&fetched);
    let restored_seq = fetched.max_bit(base_seq);
    self.writers.insert(
      w,
      WriterState {
        phase: WriterPhase::ReadyToWrite,
        loaded_seq_nr: restored_seq,
        loaded_bits: restored_bits,
        loaded_has_duplicate: restored_dup,
        ..cur
      },
    );
    Ok(())
  }

  fn do_persist(&mut self, w: i64, with_snap: bool) -> Result {
    let cur = self
      .writers
      .get(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?
      .clone();
    let next_seq = if self.inject_wrong_seq_bug {
      cur.loaded_seq_nr + 2
    } else {
      cur.loaded_seq_nr + 1
    };
    let ev_id = self.next_event_id;
    let event = EventEnvelope::new(
      TestAid(cur.aid),
      next_seq as u64,
      Self::fixed_ts(),
      EventPayload { event_id: ev_id },
    );
    let store = self.store()?;
    let res = if with_snap {
      let snap = SnapshotEnvelope::new(cur.loaded_bits.add(next_seq), next_seq as u64);
      self.rt.block_on(store.persist_event_and_snapshot(event, snap))
    } else {
      self.rt.block_on(store.persist_event(event))
    };
    match res {
      Ok(()) => {
        self.next_event_id += 1;
        self.writers.insert(w, WriterState::default());
        Ok(())
      }
      Err(err) => {
        let mapped = Self::map_write_error(err)?;
        let next_phase = if mapped == WriteError::OptimisticLock {
          WriterPhase::Conflict
        } else {
          cur.phase
        };
        let next_had_conflict = mapped == WriteError::OptimisticLock || cur.had_conflict;
        self.writers.insert(
          w,
          WriterState {
            phase: next_phase,
            had_conflict: next_had_conflict,
            last_error: mapped,
            ..cur
          },
        );
        Ok(())
      }
    }
  }

  fn attempt_gap_write(&mut self, w: i64, a: i64) -> Result {
    let store = self.store()?;
    let head = self
      .rt
      .block_on(store.get_latest_snapshot_by_id(&TestAid(a)))?
      .map(|sr| sr.head_seq_nr() as i64)
      .unwrap_or(0);
    let event = EventEnvelope::new(
      TestAid(a),
      (head + 2) as u64,
      Self::fixed_ts(),
      EventPayload {
        event_id: self.next_event_id,
      },
    );
    let err = match self.rt.block_on(store.persist_event(event)) {
      Ok(()) => anyhow::bail!("expected ContractRule::W8Gap for gap write, got Ok(())"),
      Err(e) => e,
    };
    if !matches!(
      err,
      EventStoreError::ContractViolation {
        rule: ContractRule::W8Gap,
        ..
      }
    ) {
      anyhow::bail!("expected ContractRule::W8Gap, got {err}");
    }
    let mapped = Self::map_write_error(err)?;
    let cur = self
      .writers
      .get_mut(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?;
    cur.last_error = mapped;
    Ok(())
  }

  fn attempt_zero_seq_write(&mut self, w: i64, a: i64) -> Result {
    let store = self.store()?;
    let before_snap = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(a)))?;
    let before_events = self.rt.block_on(store.get_events_by_id_since_seq_nr(&TestAid(a), 1))?;
    let event = EventEnvelope::new(
      TestAid(a),
      0,
      Self::fixed_ts(),
      EventPayload {
        event_id: self.next_event_id,
      },
    );
    let err = match self.rt.block_on(store.persist_event(event)) {
      Ok(()) => anyhow::bail!("expected ContractRule::W6 for seq_nr == 0, got Ok(())"),
      Err(e) => e,
    };
    if !matches!(
      err,
      EventStoreError::ContractViolation {
        rule: ContractRule::W6,
        ..
      }
    ) {
      anyhow::bail!("expected ContractRule::W6, got {err}");
    }
    let after_snap = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(a)))?;
    let after_events = self.rt.block_on(store.get_events_by_id_since_seq_nr(&TestAid(a), 1))?;
    anyhow::ensure!(
      before_snap == after_snap && before_events == after_events,
      "W-6 rejection must leave observable store reads unchanged"
    );
    let mapped = Self::map_write_error(err)?;
    let cur = self
      .writers
      .get_mut(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?;
    cur.last_error = mapped;
    Ok(())
  }

  fn attempt_mismatched_snapshot_write(&mut self, w: i64) -> Result {
    let cur = self
      .writers
      .get(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?
      .clone();
    let store = self.store()?;
    let before_snap = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(cur.aid)))?;
    let before_events = self
      .rt
      .block_on(store.get_events_by_id_since_seq_nr(&TestAid(cur.aid), 1))?;
    let next_seq = (cur.loaded_seq_nr + 1) as u64;
    let event = EventEnvelope::new(
      TestAid(cur.aid),
      next_seq,
      Self::fixed_ts(),
      EventPayload {
        event_id: self.next_event_id,
      },
    );
    let snap = SnapshotEnvelope::new(cur.loaded_bits.clone(), next_seq + 1);
    let err = match self.rt.block_on(store.persist_event_and_snapshot(event, snap)) {
      Ok(()) => anyhow::bail!("expected ContractRule::W9 for mismatched snapshot seq_nr, got Ok(())"),
      Err(e) => e,
    };
    if !matches!(
      err,
      EventStoreError::ContractViolation {
        rule: ContractRule::W9,
        ..
      }
    ) {
      anyhow::bail!("expected ContractRule::W9, got {err}");
    }
    let after_snap = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(cur.aid)))?;
    let after_events = self
      .rt
      .block_on(store.get_events_by_id_since_seq_nr(&TestAid(cur.aid), 1))?;
    anyhow::ensure!(
      before_snap == after_snap && before_events == after_events,
      "W-9 rejection must leave observable store reads unchanged"
    );
    let mapped = Self::map_write_error(err)?;
    let cur_mut = self
      .writers
      .get_mut(&w)
      .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?;
    cur_mut.last_error = mapped;
    Ok(())
  }

  /// Reads observable state directly back from the real `EventStore` implementation.
  pub fn observe_state(&self) -> Result<ObservableState> {
    let store = self.store()?;
    let mut journal = BTreeMap::new();
    let mut head_seq = BTreeMap::new();
    let mut snap_seq = BTreeMap::new();
    let mut snap_bits = BTreeMap::new();
    for &a in P::AGGREGATES {
      let sr = self.rt.block_on(store.get_latest_snapshot_by_id(&TestAid(a)))?;
      match sr {
        None => {
          head_seq.insert(a, 0);
          snap_seq.insert(a, 0);
          snap_bits.insert(a, SeqBits::default());
        }
        Some(sr) => {
          head_seq.insert(a, sr.head_seq_nr() as i64);
          match sr.snapshot() {
            None => {
              snap_seq.insert(a, 0);
              snap_bits.insert(a, SeqBits::default());
            }
            Some(s) => {
              snap_seq.insert(a, s.seq_nr() as i64);
              snap_bits.insert(a, s.aggregate().clone());
            }
          }
        }
      }
      let events = self.rt.block_on(store.get_events_by_id_since_seq_nr(&TestAid(a), 1))?;
      for ev in events {
        journal.insert(Self::event_key(a, ev.seq_nr() as i64), ev.payload().event_id);
      }
    }
    Ok(ObservableState {
      journal,
      head_seq,
      snap_seq,
      snap_bits,
      writers: self.writers.clone(),
    })
  }
}

impl<S, G, F> State<EventStoreOccDriver<StandardProfile, StandardModelState, S, G, F>> for StandardModelState
where
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
  F: FnMut() -> StoreInstance<S, G>,
{
  fn from_driver(driver: &EventStoreOccDriver<StandardProfile, StandardModelState, S, G, F>) -> Result<Self> {
    Ok(Self::from(driver.observe_state()?))
  }
}

impl<S, G, F> State<EventStoreOccDriver<HighContentionProfile, HighContentionModelState, S, G, F>>
  for HighContentionModelState
where
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
  F: FnMut() -> StoreInstance<S, G>,
{
  fn from_driver(
    driver: &EventStoreOccDriver<HighContentionProfile, HighContentionModelState, S, G, F>,
  ) -> Result<Self> {
    Ok(Self::from(driver.observe_state()?))
  }
}

impl<P, St, S, G, F> Driver for EventStoreOccDriver<P, St, S, G, F>
where
  P: MbtProfile,
  St: State<Self>,
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
  F: FnMut() -> StoreInstance<S, G>,
{
  type State = St;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => {
        self.reset();
      },
      readLatestSnapshot(w: i64, a: i64) => {
        self.read_latest_snapshot(w, a, false)?;
      },
      retryReadLatestSnapshot(w: i64) => {
        let a = self
          .writers
          .get(&w)
          .ok_or_else(|| anyhow::anyhow!("unknown writer {w}"))?
          .aid;
        self.read_latest_snapshot(w, a, true)?;
      },
      readEventsSince(w: i64) => {
        self.read_events_since(w)?;
      },
      persistEvent(w: i64) => {
        self.do_persist(w, false)?;
      },
      persistEventAndSnapshot(w: i64) => {
        self.do_persist(w, true)?;
      },
      finishReadOnly(w: i64) => {
        self.writers.insert(w, WriterState::default());
      },
      attemptGapWrite(w: i64, a: i64) => {
        self.attempt_gap_write(w, a)?;
      },
      attemptZeroSeqWrite(w: i64, a: i64) => {
        self.attempt_zero_seq_write(w, a)?;
      },
      attemptMismatchedSnapshotWrite(w: i64) => {
        self.attempt_mismatched_snapshot_write(w)?;
      },
    })
  }
}

/// Fault-injecting wrapper that swallows `EventStoreError::OptimisticLock` as `Ok(())` for negative control.
#[derive(Debug, Clone)]
pub struct SwallowOptimisticLockStore<S> {
  inner: S,
}

impl<S> SwallowOptimisticLockStore<S> {
  /// Wraps an `EventStore` so `OptimisticLock` errors are suppressed.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }
}

#[async_trait]
impl<S> EventStore for SwallowOptimisticLockStore<S>
where
  S: EventStore<AID = TestAid, A = SeqBits, P = EventPayload>,
{
  type A = SeqBits;
  type AID = TestAid;
  type P = EventPayload;

  async fn persist_event(&self, event: EventEnvelope<Self::AID, Self::P>) -> std::result::Result<(), EventStoreError> {
    match self.inner.persist_event(event).await {
      Err(EventStoreError::OptimisticLock { .. }) => Ok(()),
      other => other,
    }
  }

  async fn persist_event_and_snapshot(
    &self,
    event: EventEnvelope<Self::AID, Self::P>,
    snapshot: SnapshotEnvelope<Self::A>,
  ) -> std::result::Result<(), EventStoreError> {
    match self.inner.persist_event_and_snapshot(event, snapshot).await {
      Err(EventStoreError::OptimisticLock { .. }) => Ok(()),
      other => other,
    }
  }

  async fn get_latest_snapshot_by_id(
    &self,
    aid: &Self::AID,
  ) -> std::result::Result<Option<SnapshotRead<Self::A>>, EventStoreError> {
    self.inner.get_latest_snapshot_by_id(aid).await
  }

  async fn get_events_by_id_since_seq_nr(
    &self,
    aid: &Self::AID,
    seq_nr: u64,
  ) -> std::result::Result<Vec<EventEnvelope<Self::AID, Self::P>>, EventStoreError> {
    self.inner.get_events_by_id_since_seq_nr(aid, seq_nr).await
  }
}
