# Release path model (Quint)

`release_path.qnt` models the release path: the version pull request, the merge, the release gate, the tag, the publish job, the publish target (for crates.io, accepted means published), the checks after publishing and the GitHub release. `release_path_test.qnt` runs fixed paths through the model.

The model was written for the release path design of the event-store-adapter repositories (the js shape of j5ik2o/event-store-adapter-js#1158 applied to java, kotlin, scala, rs and go). This repository is event-store-adapter-rs. The model is the one of j5ik2o/event-store-adapter-scala (`.github/quint/` at `48e4256`) with one constant and one invariant added for rs (R6):

- `RELEASE_AFTER_CONFIRM`: the GitHub release is created only after the check after publishing (the sparse index serves the version) is `Confirmed`. The other instances keep `false` (the Maven Central shape: the release follows `PUBLISHED`), so their behaviour does not change.
- I17 `releaseOnlyAfterConfirmed`: in `safety` under `RELEASE_AFTER_CONFIRM`. The instance `rsReleaseNotGated` drops the constant and breaks it.
- `PRECHECK_ACCEPTED_LATEST`: the precheck takes the greatest version from every accepted version (the crates.io API `versions?sort=semver`), not only from the versions the publish target serves (`visibleLatest`, which lags). The other instances keep `false`.

The rs instances have the shape of `lib-release.yml`:

- `INIT_VER = 1, INIT_PRE = false`: `lib/Cargo.toml` holds `5.2.0`, which is on crates.io (`LEGACY = Set()`, `REQUIRED_PUBLISHED = Set()`).
- `ASYNC_PORTAL = false`: crates.io publishes what it accepts; there is no deployment that is processed later.
- `PRECHECK_SEES_DEPLOYMENTS = true`, `RECORD_VIEW = false`: the precheck reads the crates.io API, which returns an accepted version at once. It does not read records of earlier runs.
- `CONFIRM_ATTEMPTS = 8 > MAX_DELAY = 6`: the 30-minute wait for the sparse index covers its delay.

How the jobs map to the model: the `package` and `publish` jobs together are one `publishJob` action. Its decision (`publishGate`) is the gate and the precheck of the `publish` job, right before the authentication; the gate and the precheck of the `package` job filter earlier (a failure there is `publishFailed`, and its recovery is `rerunPublishJob`). The concurrency group of the `publish` job is `cancelPendingPublish`. The success of the `publish` job is `jobOk`, which the model sets at the first check after publishing (the Maven Central shape, where the wait is inside the job); since the release needs `Confirmed` (I17), the difference does not affect safety. Outside the model: the version position in `lib/Cargo.toml` (P4r, P5), the checksum of the verified crate (I19), the OIDC scope (I20) and `trustpub_data` (I21), which the tests in `.github/tests/` check.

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
bash .github/quint/run-quint.sh ci          # what CI runs: typecheck, every quint test, 5 rs and 5 negative instances with 500 samples
bash .github/quint/run-quint.sh full 3000   # every instance; run it locally when the model changes and put the result in the pull request
```

The script uses `quint` from `PATH`, or the command in `QUINT` (CI uses `npx --yes @informalsystems/quint@0.32.0`).

quint fetches its Rust evaluator (`evaluator/v0.6.0`) from the GitHub API without authentication when `$QUINT_HOME/rust-evaluator-v0.6.0/quint_evaluator` is missing (`QUINT_HOME` defaults to `~/.quint`). That API allows 60 requests an hour per IP, which shared runners often have used up. CI therefore runs `fetch-evaluator.sh` first: it downloads the evaluator with `gh` and the job's token, checks its SHA-256, and puts it in `$QUINT_HOME`.

When `release-gate.py` or `crates-io.py` changes what it decides, change the model first, then the code.
