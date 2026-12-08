// -*- mode: Bluespec; -*-
//
// event-store-adapter-rs の公開 EventStore API（原子的 get_latest_snapshot_by_id）に対する
// quint-connect 向け MBT ラッパー仕様。
// 既存の dynamodb_occ.qnt（Apalache 記号モデル検査・R-8 非原子的 BatchGetItem モデル）を
// 無変更で保ったまま、修飾インポート（as occ）と init / stepMbt / step / safety の自前定義により
// 非原子的 2 相読取り（readHeadFirst / readSnapshotFirst / readSnapshotSecond / readHeadSecond）
// および retryAfterConflict を遷移から除外する。

module dynamodbOccMbt {
  import dynamodb_occ(
    AGGREGATES = 1.to(2),
    WRITERS = 1.to(3),
    MAX_SEQ = 4,
    CHECK_HEAD_OCC = true,
    CHECK_JOURNAL_NOT_EXISTS = true,
    CHECK_SNAPSHOT_SEQ_MATCH = true,
    ATOMIC_TX = true,
    REPLAY_FROM_SNAP_PLUS_ONE = true
  ) as occ from "./dynamodb_occ"

  action init: bool = occ::init

  // EventStore::get_latest_snapshot_by_id の原子的読取り（Idle -> SnapshotReadDone）
  action readLatestSnapshot(w: int, a: int): bool = all {
    occ::WRITERS.contains(w),
    occ::AGGREGATES.contains(a),
    occ::writers.get(w).phase == occ::Idle,
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  // 競合後の原子的再読込み（Conflict -> SnapshotReadDone）
  action retryReadLatestSnapshot(w: int): bool = all {
    occ::WRITERS.contains(w),
    occ::writers.get(w).phase == occ::Conflict,
    val curW = occ::writers.get(w)
    val a = curW.aid
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
      hadConflict: true,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action readEventsSince(w: int): bool = occ::readEventsSince(w)
  action persistEvent(w: int): bool = occ::persistEvent(w)
  action persistEventAndSnapshot(w: int): bool = occ::persistEventAndSnapshot(w)
  action finishReadOnly(w: int): bool = occ::finishReadOnly(w)
  action attemptGapWrite(w: int, a: int): bool = occ::attemptGapWrite(w, a)
  action attemptZeroSeqWrite(w: int, a: int): bool = occ::attemptZeroSeqWrite(w, a)
  action attemptMismatchedSnapshotWrite(w: int): bool = occ::attemptMismatchedSnapshotWrite(w)

  action stepMbt: bool = any {
    nondet w = occ::WRITERS.oneOf()
    nondet a = occ::AGGREGATES.oneOf()
    readLatestSnapshot(w, a),
    nondet w = occ::WRITERS.oneOf()
    readEventsSince(w),
    nondet w = occ::WRITERS.oneOf()
    persistEvent(w),
    nondet w = occ::WRITERS.oneOf()
    persistEventAndSnapshot(w),
    nondet w = occ::WRITERS.oneOf()
    retryReadLatestSnapshot(w),
    nondet w = occ::WRITERS.oneOf()
    finishReadOnly(w),
    nondet w = occ::WRITERS.oneOf()
    nondet a = occ::AGGREGATES.oneOf()
    attemptGapWrite(w, a),
    nondet w = occ::WRITERS.oneOf()
    nondet a = occ::AGGREGATES.oneOf()
    attemptZeroSeqWrite(w, a),
    nondet w = occ::WRITERS.oneOf()
    attemptMismatchedSnapshotWrite(w),
  }

  action step: bool = stepMbt

  val safety: bool = occ::safety
}

// 高競合プロファイル：1 集約・3 並列ライター・MAX_SEQ=5（競合と再試行を高密度に探索）
module dynamodbOccHighContentionMbt {
  import dynamodb_occ(
    AGGREGATES = Set(1),
    WRITERS = 1.to(3),
    MAX_SEQ = 5,
    CHECK_HEAD_OCC = true,
    CHECK_JOURNAL_NOT_EXISTS = true,
    CHECK_SNAPSHOT_SEQ_MATCH = true,
    ATOMIC_TX = true,
    REPLAY_FROM_SNAP_PLUS_ONE = true
  ) as occ from "./dynamodb_occ"

  action init: bool = occ::init

  action readLatestSnapshot(w: int, a: int): bool = all {
    occ::WRITERS.contains(w),
    occ::AGGREGATES.contains(a),
    occ::writers.get(w).phase == occ::Idle,
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action retryReadLatestSnapshot(w: int): bool = all {
    occ::WRITERS.contains(w),
    occ::writers.get(w).phase == occ::Conflict,
    val curW = occ::writers.get(w)
    val a = curW.aid
    val hSeq = occ::headSeq.get(a)
    val curSnapSeq = occ::snapSeq.get(a)
    val hasSnap = hSeq > 0 and curSnapSeq > 0
    val obsSnapSeq = if (hasSnap) curSnapSeq else 0
    val obsSnapBits = if (hasSnap) occ::snapBits.get(a) else occ::emptyBits
    val nextW = {
      ...occ::idleWriter,
      phase: occ::SnapshotReadDone,
      aid: a,
      observedHeadSeq: hSeq,
      observedHasSnap: hasSnap,
      observedSnapSeq: obsSnapSeq,
      observedSnapBits: obsSnapBits,
      hadConflict: true,
    }
    all {
      occ::journal' = occ::journal,
      occ::headSeq' = occ::headSeq,
      occ::headLastEventId' = occ::headLastEventId,
      occ::snapSeq' = occ::snapSeq,
      occ::snapBits' = occ::snapBits,
      occ::writers' = occ::writers.put(w, nextW),
      occ::nextEventId' = occ::nextEventId,
      occ::commitLog' = occ::commitLog,
      occ::commitCount' = occ::commitCount,
      occ::flags' = occ::flags,
    },
  }

  action readEventsSince(w: int): bool = occ::readEventsSince(w)
  action persistEvent(w: int): bool = occ::persistEvent(w)
  action persistEventAndSnapshot(w: int): bool = occ::persistEventAndSnapshot(w)
  action finishReadOnly(w: int): bool = occ::finishReadOnly(w)

  action stepMbt: bool = any {
    nondet w = occ::WRITERS.oneOf()
    nondet a = occ::AGGREGATES.oneOf()
    readLatestSnapshot(w, a),
    nondet w = occ::WRITERS.oneOf()
    readEventsSince(w),
    nondet w = occ::WRITERS.oneOf()
    persistEvent(w),
    nondet w = occ::WRITERS.oneOf()
    persistEventAndSnapshot(w),
    nondet w = occ::WRITERS.oneOf()
    retryReadLatestSnapshot(w),
    nondet w = occ::WRITERS.oneOf()
    finishReadOnly(w),
  }

  action step: bool = stepMbt

  val safety: bool = occ::safety
}
