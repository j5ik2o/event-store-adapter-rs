# Release path model (Quint)

`release_path.qnt` models the release path: the version pull request, the merge, the release gate, the tag, the publish job, the publish target (for crates.io, accepted means published), the checks after publishing and the GitHub release. `release_path_test.qnt` runs fixed paths through the model.

The model was written for the release path design of the event-store-adapter repositories (the js shape of j5ik2o/event-store-adapter-js#1158 applied to java, kotlin, scala, rs and go). This repository is event-store-adapter-rs. The model is the one of j5ik2o/event-store-adapter-scala (`.github/quint/` at `48e4256`) with one constant and one invariant added for rs (R6):

- `RELEASE_AFTER_CONFIRM`: the GitHub release is created only after the check after publishing (the sparse index serves the version) is `Confirmed`. The other instances keep `false` (the Maven Central shape: the release follows `PUBLISHED`), so their behaviour does not change.
- I17 `releaseOnlyAfterConfirmed`: in `safety` under `RELEASE_AFTER_CONFIRM`. The instance `rsReleaseNotGated` drops the constant and breaks it.
- `PRECHECK_ACCEPTED_LATEST`: the precheck takes the greatest version from every accepted version (the crates.io API `versions?sort=semver`), not only from the versions the publish target serves (`visibleLatest`, which lags). The other instances keep `false`.
- `TARGET_REFUSES_REPUBLISH`: when `true`, a duplicate `submit` on an already `Processing` or `Published` version records the version in `publishFailed` (modeling targets such as npm that reject republishing the same version and fail the job; `LEGACY` and `TAG_IS_PUBLISH` are excluded). Existing instances (including `rs`, where `PRECHECK_SEES_DEPLOYMENTS = true` prevents duplicate submits) keep `false`. Out of scope: manual recovery procedures (such as CONTRIBUTING's manual steps when a precheck like `npm_before` stops with an error on an already-published version instead of resuming via `resumePublishJob`).

The rs instances have the shape of `lib-release.yml`:

- `INIT_VER = 1, INIT_PRE = false`: `lib/Cargo.toml` holds `5.2.0`, which is on crates.io (`LEGACY = Set()`, `REQUIRED_PUBLISHED = Set()`).
- `ASYNC_PORTAL = false`: crates.io publishes what it accepts; there is no deployment that is processed later.
- `PRECHECK_SEES_DEPLOYMENTS = true`, `RECORD_VIEW = false`: the precheck reads the crates.io API, which returns an accepted version at once. It does not read records of earlier runs.
- `CONFIRM_ATTEMPTS = 8 > MAX_DELAY = 6`: the 30-minute wait for the sparse index covers its delay.

How the jobs map to the model: the `package` and `publish` jobs together are one `publishJob` action. Its decision (`publishGate`) is the gate and the precheck of the `publish` job, right before the authentication; the gate and the precheck of the `package` job filter earlier (a failure there is `publishFailed`, and its recovery is `rerunPublishJob`). The concurrency group of the `publish` job is `cancelPendingPublish`. The success of the `publish` job is `jobOk`: for synchronous targets (`ASYNC_PORTAL = false`, such as crates.io and npm), `jobOk` is recorded when `publishJob` finishes without failure or duplicate refusal, matching the real workflow where `confirm` starts after `publish` succeeds (so ungated negative instances such as `rsReleaseNotGated` can reach `githubRelease` even before the first `confirmPoll`). For asynchronous portals (`ASYNC_PORTAL = true`, Maven Central), `jobOk` is still recorded when `confirmPoll` reads `Published` (or on `resumePublishJob`), and a waiting publish job becomes re-runnable (`publishFailed`) only when `confirmPoll` reads `Failed` and transitions `confirm[v]` to `Rejected`, preventing a rerun from overwriting a `Waiting` confirmation before `Rejected` is observed. Outside the model: the version position in `lib/Cargo.toml` (P4r, P5), the checksum of the verified crate (I19), the OIDC scope (I20) and `trustpub_data` (I21), which the tests in `.github/tests/` check.

`rs`, `rsNoManual`, `rsReleasesOnly`, `rsNoLatestTagCheck` and `rsVisibleLatest` are expected to have no violation. `rsNoPrecheck` (the precheck reads only the delayed sparse index), `rsNoLatestCheck`, `rsShortConfirm` (a wait shorter than the index delay, as in js#1161) and `rsReleaseNotGated` are expected to violate an invariant. The three latest-version instances show that either check keeps I2 (`publishedMonotonic`): the greatest accepted version alone (`rsNoLatestTagCheck`), or the latest-tag check alone with the lagging greatest version (`rsVisibleLatest`); without both, I2 breaks (`rsNoLatestCheck`). For rs the latest-tag check is a second guard. `rsPathsTest` runs the fixed rs paths: the release waits for the index, an index timeout is recovered by re-running only the check, and a publish job that fails after crates.io accepted the crate does not publish twice.

Outside the model: a tag made by hand on a commit before R6 (`v5.2.0` at `35b83b6` or earlier). Such a commit runs its old `lib-release.yml` (tags `vX.Y.Z` and `vX.Y.Z-*`, no gate). CONTRIBUTING forbids such tags; tag rulesets would close it structurally.

## Legacy wait-timeout design (`rs#390`, `scala#937`, `rs#385`)

Pre-migration versions (`LEGACY`, e.g. `v5.2.0` in kotlin and scala) are published by re-running the old release workflow (`publishLegacy`) under manual procedure R3 (verify no `Processing` or `Published` deployment exists on Central Portal before re-running). They do not run the new `publishJob` / `resumePublishJob` workflow.

- **State on `confirmPoll` wait timeout (`waitTimedOut`)**: For `LEGACY` versions, `confirmPoll` does not delete `confirm[v]` and does not add `v` to `publishFailed` (matching `portalResolveAt`'s `Failed` branch). Instead, it marks `confirm[v]` as `TimedOut` with `whileProcessing: true`.
- **Recovery paths**:
  - While `Processing` or after `Published` (with reflection delay `d > 0`): `rerunConfirm(v)` resets `confirm[v]` to `Waiting` (allowed for `LEGACY` even when `whileProcessing` is `true`, modeling the operator re-checking Central Portal / repo1), and `confirmPoll(v)` advances `clock` until `isVisible(s, v)` and `Confirmed` hold.
  - If Central Portal resolves to `Failed`: `publishLegacy(v)` can resubmit under R3.
- **No duplicate legacy publish**: Because `LEGACY` versions never enter `publishPending`, `publishFailed`, or `publishSkipped`, `rerunPublishJob` / `publishJob` (including `OLD_PUBLISH` in `scalaBeforeR5`) can never run on a `LEGACY` version or race with manual `publishLegacy`.
- **Invariant and witness**: `I8d` (`legacyRecoverable`, included in `safety`) asserts that `LEGACY` versions never enter `publishPending`/`publishFailed`/`publishSkipped` and always keep a recoverable `confirm` entry while `inFlightOrDone` and not yet visible. `wLegacyWaitTimedOut` witnesses reachability of the `LEGACY` wait-timeout state, and `legacyTimeoutTest` exercises the `scala#937` path end to end.
- **Scope and limits**: `confirmPoll` polls at the current `clock` (`t0`) first and advances `clock` by 1 only when waiting for the next poll (`rs#386`), so the `k`-th poll runs at `t0 + (k - 1)` matching the implementation's sleep position. Time is abstracted as discrete `confirmPoll` ticks; wall-clock drift and out-of-band workflow edits outside the modeled actions are not modeled.

The instances of the other languages (java, kotlin, scala, go) and the migration and failure instances are kept unchanged, so that the model stays the same in every repository until it moves to a shared source.

## Running

```sh
bash .github/quint/run-quint.sh ci          # what CI runs: typecheck, every quint test (release_path_test + dynamodb_occ_test), positive and negative instances with 500 samples
bash .github/quint/run-quint.sh full 3000   # every instance (release_path + dynamodb_occ); run it locally when a model changes and put the result in the pull request
```

The script uses `quint` from `PATH`, or the command in `QUINT` (CI uses `npx --yes @informalsystems/quint@0.32.0`).

quint fetches its Rust evaluator (`evaluator/v0.6.0`) from the GitHub API without authentication when `$QUINT_HOME/rust-evaluator-v0.6.0/quint_evaluator` is missing (`QUINT_HOME` defaults to `~/.quint`). That API allows 60 requests an hour per IP, which shared runners often have used up. CI therefore runs `fetch-evaluator.sh` first: it downloads the evaluator with `gh` and the job's token, checks its SHA-256, and puts it in `$QUINT_HOME`.

When `release-gate.py` or `crates-io.py` changes what it decides, change the model first, then the code.

---

# DynamoDB EventStore OCC model (`dynamodb_occ.qnt`)

`dynamodb_occ.qnt` is a clean-room Quint specification of the runtime DynamoDB EventStore protocol implemented in `event-store-adapter-rs`: optimistic concurrency control (OCC), monotonic contiguous `seq_nr`, snapshot/event consistency, concurrent conflict-and-retry, and non-atomic `BatchGetItem` snapshot reads with replay consistency. `dynamodb_occ_test.qnt` executes deterministic paths, witness reachability tests, and negative control tests against the model.

Unlike dynamic-range specs that fail Apalache's constant-bound requirement (`Expected a constant integer expression`), `dynamodb_occ.qnt` is designed for both random simulation (`quint run`) and Apalache symbolic bounded model checking (`quint verify`) by using static constant bounds (`1.to(MAX_SEQ)`), flat integer event keys (`a * (MAX_SEQ + 1) + seqNr`), fixed-width `SeqBits` bitvectors (`MAX_SEQ <= 5`), independent `var` state variables (enabling Apalache `UNCHANGED` frame pruning), and `overlapsBits` / `loadedHasDuplicate` to detect duplicate event replay.

## Criterion 1: Real-System Correspondence

`event-store-adapter-rs` exposes the `EventStore` trait (`lib/src/event_store.rs`) implemented by `EventStoreForDynamoDB<AID, A, P>` (`lib/src/dynamodb/mod.rs`), with entry validation in `lib/src/generic_event_store.rs` (`check_event`, `check_event_and_snapshot`, `check_read_seq_nr`), sequence bounds in `lib/src/seq_nr.rs`, envelopes in `lib/src/event_envelope.rs`, and error taxonomy in `lib/src/error.rs` (`EventStoreError`, `ContractRule`). DynamoDB write preparation, `TransactWriteItems` construction, and `classify_append_error` live in `lib/src/dynamodb/persist_event.rs`, item builders in `lib/src/dynamodb/items.rs`, journal queries in `lib/src/dynamodb/read_events.rs`, and `BatchGetItem` snapshot reads in `lib/src/dynamodb/read_snapshot.rs`. The wire protocol is verified by `conformance/dynamodb/*.json`.

### State Variables

| Model State Variable | Real DynamoDB / Rust Implementation Correspondence |
|---|---|
| `journal: int -> int` (`eventKey(aid, seq_nr) -> eventId`) | `journal` table (`PK=aid (S)`, `SK=seq_nr (N)`): `transaction_items` Put (`lib/src/dynamodb/persist_event.rs`), `get_events_by_id_since_seq_nr` Query (`lib/src/dynamodb/read_events.rs`, `conformance/dynamodb/layout.json`) |
| `headSeq: aid -> int`, `headLastEventId: aid -> int` | `head` table (`PK=aid (S)`, `seq_nr (N)` serves as both current head and OCC version token, `events (L)`): `transaction_items` Put/Update (`lib/src/dynamodb/persist_event.rs`, `0` = absent) |
| `snapSeq: aid -> int`, `snapBits: aid -> SeqBits` | `snapshot` table current item (`PK=aid (S)`, `SK=skey (N)=0`, `seq_nr (N)`, `payload (B)`): `snapshot_transaction_items` Put (`lib/src/dynamodb/persist_event.rs`), `get_latest_snapshot_by_id` BatchGetItem (`lib/src/dynamodb/read_snapshot.rs`, `0` = absent) |
| `writers: w -> WriterState` | Concurrent callers holding `EventStoreForDynamoDB` (`EventStore`) and `SnapshotRead<A>` (`snapshot()`, `head_seq_nr()`, `lib/src/event_envelope.rs`) |
| `commitLog`, `commitCount`, `nextEventId`, `flags` | Ghost / specification history variables and witness flags used only by invariants and witnesses |

### Actions and DynamoDB Condition Expressions

| Model Action | Rust Method & DynamoDB Request | Guard / `ConditionExpression` |
|---|---|---|
| `readHeadFirst` → `readSnapshotSecond` | `EventStoreForDynamoDB::get_latest_snapshot_by_id` (`lib/src/dynamodb/read_snapshot.rs`, `BatchGetItem`, `consistent_read(true)`) | Non-atomic across `head` and `snapshot(skey=0)`; concurrent commits may interleave (`R-8`: `snapshot.seq_nr() > head_seq_nr()`). If `head` is absent, `restore_read` returns `Ok(None)` (`R-1`). |
| `readSnapshotFirst` → `readHeadSecond` | Same `BatchGetItem` with opposite item arrival order | Models `head` advancing ahead of `snapshot(skey=0)` (`head_seq_nr() > snapshot.seq_nr()`) and `R-1` when `head` is absent. |
| `readEventsSince` | `EventStoreForDynamoDB::get_events_by_id_since_seq_nr` (`lib/src/dynamodb/read_events.rs`, `Query`, `aid = :aid AND seq_nr >= :seq_nr`, `consistent_read(true)`, `scan_index_forward(true)`) | Replays from `snapshot.seq_nr() + 1` (or `1` when `SnapshotRead` or `snapshot()` is `None`), matching the `SnapshotRead` contract. Tracks duplicate overlap via `overlapsBits` / `loadedHasDuplicate`. |
| `persistEvent` | `EventStoreForDynamoDB::persist_event` → `transaction_items` (`lib/src/dynamodb/persist_event.rs`, `TransactWriteItems`: `journal` Put + `head` Put/Update) | `journal` (`JOURNAL_POSITION=0`): `attribute_not_exists(aid)` (composite key `(aid, seq_nr)`). `head` (`HEAD_POSITION=1`, `seq_nr == 1`): `attribute_not_exists(aid)` (`ReturnValuesOnConditionCheckFailure::AllOld`). `head` (`seq_nr > 1`): `seq_nr = :prev` (`:prev = seq_nr - 1`, `AllOld`). |
| `persistEventAndSnapshot` | `EventStoreForDynamoDB::persist_event_and_snapshot` → `transaction_items` + `snapshot_transaction_items` (`lib/src/dynamodb/persist_event.rs`, `TransactWriteItems`: `journal` Put + `head` Put/Update + `snapshot(skey=0)` Put) | Same `journal` and `head` conditions + `check_event_and_snapshot` (`lib/src/generic_event_store.rs`, `W-9`: `snapshot.seq_nr() == event.seq_nr()`). `snapshot(skey=0)` Put has no condition of its own and relies on `TransactWriteItems` atomicity. |
| `retryAfterConflict` | Caller retry loop after `EventStoreError::OptimisticLock` (`classify_append_error` in `lib/src/dynamodb/persist_event.rs` on `TransactionConflict`, `HEAD_POSITION` `ConditionalCheckFailed` with `seq_nr == 1` or `seq_nr <= h`, or `JOURNAL_POSITION` `ConditionalCheckFailed`) | Reloads via `get_latest_snapshot_by_id` + `get_events_by_id_since_seq_nr` before re-attempting write. |
| `attemptGapWrite` | `persist_event` with `seq_nr = head + 2` | Rejected by `head` condition (`seq_nr = :prev` / `attribute_not_exists(aid)`); classified by `classify_append_error` as `EventStoreError::ContractViolation { rule: ContractRule::W8Gap, .. }` when `seq_nr > h + 1`. |
| `attemptZeroSeqWrite` | `persist_event` with `seq_nr = 0` | Rejected before DynamoDB call by `check_event` (`lib/src/generic_event_store.rs`, `ContractRule::W6`). |
| `attemptMismatchedSnapshotWrite` | `persist_event_and_snapshot` with `snapshot.seq_nr() != event.seq_nr()` | Rejected before DynamoDB call by `check_event_and_snapshot` (`lib/src/generic_event_store.rs`, `ContractRule::W9`). |

## Criterion 2: Assumptions, Bounds, and Out-of-Scope Boundaries

- **Model bounds**:
  - `dynamodbOcc`: `AGGREGATES = 1.to(2)`, `WRITERS = 1.to(3)`, `MAX_SEQ = 4`.
  - `dynamodbOccHighContention`: `AGGREGATES = Set(1)`, `WRITERS = 1.to(3)`, `MAX_SEQ = 5`.
  - `dynamodbOccVerify`: `AGGREGATES = Set(1)`, `WRITERS = 1.to(2)`, `MAX_SEQ = 3`, using `init` + `stepCore` (protocol read/write/retry transitions without store-no-op invalid-input rejections, registered in `quint-verify.json` for Apalache `quint verify --max-steps=5 --invariant=safety` to cover initialization and first writes).
  - `dynamodbOccContentionVerify`: Same constants, using reachable `initSeeded` (after `e1+s1` committed and both writers loaded `seq=1`) + `stepCore`, registered in `quint-verify.json` (`--max-steps=4 --invariant=safety`) to reach concurrent stale-writer conflicts (2 steps) and non-empty replay after a committed event (4 steps).
  - `dynamodbOccRetryVerify`: Same constants, using reachable `initAfterConflict` (after `w1` committed `e2` and `w2` hit `OptimisticLock` into `Conflict`) + `stepCore`, registered in `quint-verify.json` (`--max-steps=4 --invariant=safety`) to reach non-empty replay (3 steps) and post-conflict retry commit success (`wConflictThenRetrySucceeded`, 4 steps).
  - Random exploration: `STEPS = 30`, `SEED = 7`, `500` samples in `run-quint.sh ci`, `3000` samples in `run-quint.sh full`.
- **Assumptions**:
  - Single-item reads (`head`, `snapshot(skey=0)`) and `journal` queries use `consistent_read(true)` (matches `DY-9`, `DY-10`, `DY-11`).
  - `TransactWriteItems` provides serializable all-or-nothing atomicity across `journal`, `head`, and `snapshot(skey=0)` in the positive instances.
  - Event payloads are abstracted as unique monotonic integer IDs in `journal` / `commitLog`; snapshot and restored writer coverage is tracked as exact `SeqBits` bitvectors over `1..MAX_SEQ` (`MAX_SEQ <= 5`) with `overlapsBits` duplicate detection so any missing, skipped, or replayed-twice sequence is immediately observable.
- **Intentionally unmodeled (out of scope)**:
  - **Snapshot retention and TTL** (`retain_history_after_append` in `lib/src/dynamodb/retention_delete.rs` and `lib/src/dynamodb/retention_ttl.rs`, `SnapshotKind::History`, `active_history_seq_nr` GSI, `ttl`): Runs best-effort after transaction commit and cannot alter commit outcome or `skey = 0` current snapshot state (`conformance/dynamodb/retention.json`).
  - **Network partitions / indeterminate commit outcomes** (timeout after server commit, SDK transport retries): `classify_append_error` maps non-cancellation transport failures directly to `EventStoreError::Storage` without client-side idempotency tokens.
  - **Item size limits (`item_size_upper_bound` / `ContractRule::ItemSizeLimit` 400KB in `lib/src/dynamodb/item_size.rs`), `Query` pagination (`last_evaluated_key`), `BatchGetItem` retry backoff (`unprocessed_keys`), `__config__` initialization (`lib/src/dynamodb/configuration.rs`, `configuration_create.rs`), `occurred_at` wall-clock timestamps, and serializer failures**: Orthogonally covered by `conformance/dynamodb/{configuration,item-shapes,read,write-errors}.json`.

## Criterion 3: Positive Invariants, Negative Mutations, and Witness Reachability

### Positive Invariants (`safety`)

1. `seqNrMonotonicAndContiguous` (I1): `headStepBroken == false`; when `headSeq[a] > 0`, `headSeq[a] <= MAX_SEQ` and `journal` keys for `a` equal `1..headSeq[a]` (no gaps, no orphans). When `headSeq[a] == 0`, `journal` and `snapshot` for `a` are empty.
2. `noDuplicateOrOverwrite` (I2): `journalOverwritten == false`, and every stored `journal[eventKey(a, k)]` matches the immutable `commitLog[eventKey(a, k)]`.
3. `snapshotConsistentWithJournal` (I3): `snapMonoBroken == false`; when `snapSeq[a] > 0`, `headSeq[a] > 0`, `snapSeq[a] <= headSeq[a]`, and `snapBits[a]` equals `prefixBits(snapSeq[a])` and is a subset of `journal` for `a`.
4. `headMatchesLatestJournal` (I4): `headSeq[a] == maxJournalSeqOf(journal, a)` and `journal[eventKey(a, headSeq[a])] == headLastEventId[a]`.
5. `replayConsistency` (I5): Every writer in `ReadyToWrite` holds `not(loadedHasDuplicate)` and `loadedBits == prefixBits(loadedSeqNr)` with `0 <= loadedSeqNr <= commitCount[a]` (even after non-atomic `R-8` reads where `observedSnapSeq > observedHeadSeq`), and combining current `snapBits[a]` with `journal` from `snapSeq[a] + 1` has no overlap (`not(overlapsBits(baseBits, tailBits))`) and equals `prefixBits(commitCount[a])`.
6. `occLinearizable` (I6): `commitCount[a] == headSeq[a]` (no lost updates under concurrent writers).

### Negative Mutation Instances (Non-Vacuity Proofs)

| Negative Instance | Disabled Safeguard | Expected Violated Invariant |
|---|---|---|
| `noHeadOccCheck` | `CHECK_HEAD_OCC = false` (drops `head` `ConditionExpression`) | `seqNrMonotonicAndContiguous` |
| `noJournalNotExists` | `CHECK_HEAD_OCC = false`, `CHECK_JOURNAL_NOT_EXISTS = false` (drops `journal` `attribute_not_exists(aid)`) | `noDuplicateOrOverwrite` |
| `noSnapshotSeqCheck` | `CHECK_SNAPSHOT_SEQ_MATCH = false` (drops `W-9` check) | `snapshotConsistentWithJournal` |
| `nonAtomicWrite` | `ATOMIC_TX = false` (allows partial `journal` write when `head` fails) | `seqNrMonotonicAndContiguous` |
| `replayFromHeadBug` | `REPLAY_FROM_SNAP_PLUS_ONE = false` (replays from `head_seq_nr() + 1` instead of `snapshot.seq_nr() + 1`) | `replayConsistency` |

### Witnesses and Path Tests (`dynamodb_occ_test.qnt`)

- `dynamodbOccPathsTest` exercises all actions and reaches all 8 witnesses (`wEventOnlyCommitted`, `wEventAndSnapCommitted`, `wConflictObserved`, `wConflictThenRetrySucceeded`, `wSnapAheadOfHeadObserved`, `wGapRejected`, `wInvalidInputRejected`, `wReplayCompleted`), including conformance scenarios `R-1`, `R-8` (`dynamodb-snapshot-ahead-of-head`), `W-6`, `W-8`, `W-9`, and `DY-19`.
- `dynamodbOccVerifyPathsTest` proves that `initSeeded` and `initAfterConflict` are exact reachable states from `init`, and verifies that concurrent conflict (2 steps), non-empty replay (4 steps), and post-conflict retry commit success (4 steps) are reachable within the `max_steps` bounds configured in `quint-verify.json`.
- `replayFromHeadBugTest` is a deterministic negative control proving that `REPLAY_FROM_SNAP_PLUS_ONE = false` triggers duplicate replay (`loadedHasDuplicate == true`) on the `R-8` (`headSeq=1`, `snapSeq=2`) path and violates `replayConsistency`.

## Criterion 4: CI Integration

- **Random simulation & path tests**: `.github/quint/run-quint.sh` executes `dynamodb_occ.qnt`, `dynamodb_occ_test.qnt`, and `dynamodb_occ_mbt.qnt` (`dynamodbOccMbt` / `dynamodbOccHighContentionMbt` with `--step=stepMbt`) alongside `release_path.qnt` in both `ci` (500 samples, invoked by `.github/workflows/ci.yml`'s `release-model` job) and `full` (default 3000 samples).
- **Model-based testing against Rust (`quint-connect`)**: `dynamodb_occ_mbt.qnt` wraps `dynamodb_occ.qnt` via qualified import (`as occ`) with atomic `readLatestSnapshot` / `retryReadLatestSnapshot` transitions matching the public `EventStore::get_latest_snapshot_by_id` contract. The private workspace crate `quint-mbt/` (`event-store-adapter-quint-mbt-rs`) replays traces against `EventStoreForMemory` and `EventStoreForSqlite` (plus negative controls) in CI's `quint-mbt` job, and locally via:
  ```sh
  cargo test -p event-store-adapter-quint-mbt-rs --all-features -- --ignored --nocapture
  ```
- **Apalache symbolic verification**: `quint-verify.json` registers `dynamodbOccVerify` (`max_steps: 5`, `timeout_sec: 300`), `dynamodbOccContentionVerify` (`max_steps: 4`, `timeout_sec: 300`), and `dynamodbOccRetryVerify` (`max_steps: 4`, `timeout_sec: 300`), executed by `.github/workflows/quint-verify.yml`.
