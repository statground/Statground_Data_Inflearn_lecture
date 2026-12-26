"""Owner-side one-off Inflearn stages. No job configuration or grants from MCP."""

import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMMANDS = {
    "new": ("inflearn-collect-new",),
    "update": ("inflearn-update-existing",),
    "translate": ("inflearn-translate-display",),
    "readers": ("inflearn-refresh-public-views", "--check-readers-only"),
    "freshness": ("inflearn-verify-public-freshness",),
}
LIMITS = {
    "STATE_BACKEND": "clickhouse",
    "INGEST_MODE": "clickhouse",
    "PRODUCER_SOURCE": "server",
    "CH_RAW_DATABASE": "Data_Lecture_Inflearn_Raw",
    "CH_SERVICE_DATABASE": "Data_Lecture_Inflearn_Service",
    "CH_LOG_DATABASE": "Data_Lecture_Inflearn_Log",
    "CH_CLUSTER": "statground_cluster",
    "CH_OUTBOX_REPLAY_LIMIT": "0",
    "CH_INSERT_CHUNK_SIZE": "100",
    "CH_INSERT_TIMEOUT_SECONDS": "300",
    "CLICKHOUSE_PREFLIGHT_RETRY_BUDGET_SECONDS": "90",
    "CLICKHOUSE_PREFLIGHT_RETRY_BACKOFF_SECONDS": "5",
    "CH_INSERT_DISTRIBUTED_SYNC": "true",
    "CH_DIRECT_OUTBOX_FALLBACK": "false",
    "CH_DIRECT_REPLICA_FALLBACK": "false",
    "MAX_URLS_PER_RUN": "1500",
    "BATCH_SIZE": "100",
    "UPDATE_BATCH_SIZE": "100",
    "WORKERS": "4",
    "REQUEST_SLEEP_MIN": "0.2",
    "REQUEST_SLEEP_MAX": "0.6",
    "INFLEARN_RECENT_HEAD_PAGES": "5",
    "INFLEARN_RECENT_HEAD_PAGE_SIZE": "100",
    "INFLEARN_TRANSLATION_BATCH_SIZE": "12",
    "INFLEARN_TRANSLATION_TARGET_LANGS": "ko,en,ja,zh-Hans,zh-Hant,es,fr,de,pt-BR,ru,id,vi,th,ms,fil,hi,ar,it,nl,pl,sv,tr,uk",
}


def command(stage, env, seconds):
    binary, *args = COMMANDS[stage]
    # A failed command can contain upstream text. Only pass the exit verdict across the adapter.
    return (
        subprocess.run(
            [ROOT / "bin" / binary, *args],
            check=False,
            timeout=seconds,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        ).returncode
        == 0
    )


class InflearnJob:
    """Owner supplies a fenced stage context and verified receipts, never an MCP argument.

    The TEST adapter has no publication command. A separately authorized owner
    must supply practice and publication receipts, including the exact refresh UUID.
    """

    def __init__(self, owner, execute=command):
        self.owner = owner
        self.execute = execute

    def __call__(self, plan, execution, save, timeout):
        mode = plan.mode
        if mode not in ("readers", "collect", "translations") or self.owner.admit(
            plan, execution
        ) is not True:
            return {"reason": "paused"}
        deadline = time.monotonic() + min(timeout, 600 if mode == "readers" else 6000)
        metrics = {"reason": "processed"}

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError
            return left

        def stage(name, refresh_id=None):
            # The guard retains pending state on loss of delivery or verification.
            with self.owner.guard(name, execution, remaining()) as guard:
                env = {**guard.credentials, **LIMITS}
                if any(key.startswith("GITHUB_") for key in env):
                    raise ValueError("unexpected runner configuration")
                env["INFLEARN_LECTURE_PUBLISHER_WRITER_ID"] = (
                    f"server:{execution}:{name}"
                )
                env["INFLEARN_TRANSLATION_MAX_PER_RUN"] = (
                    "12" if mode == "translations" else "80"
                )
                # A prior invocation's receipt must never flow into a writer.
                env.pop("PUBLIC_REFRESH_RUN_UUID", None)
                if name == "freshness" and refresh_id:
                    env["PUBLIC_REFRESH_RUN_UUID"] = refresh_id
                if self.execute(name, env, remaining()) is not True:
                    return False
                return guard.verify() is True

        if mode == "readers":
            metrics["readers_verified"] = stage("readers")
            return metrics
        if self.owner.pressure(mode, remaining()) is not True:
            return {"reason": "verification_failed"}
        if mode == "collect":
            for name in ("new", "update"):
                if not stage(name):
                    return {**metrics, "reason": "reconcile_required"}
                save("received", metrics)
            # Counts from retained deltas are independent of publication.
            for k, v in self.owner.deltas(execution).items():
                if k in {
                    "new",
                    "changed",
                    "price_changed",
                    "missing",
                    "stale",
                    "deleted",
                    "restricted",
                    "duplicates",
                    "received",
                    "loaded",
                    "last_seen_epoch",
                }:
                    metrics[k] = v
            metrics["source_verified"] = True
            save("loaded", metrics)
            metrics["practice_verified"] = (
                self.owner.practice_receipt(execution, remaining()) is True
            )
            if not metrics["practice_verified"]:
                return {**metrics, "reason": "verification_failed"}
        metrics["translation_verified"] = stage("translate")
        if not metrics["translation_verified"]:
            # A failed command or missing readback can follow a partial write.
            # Keep the collection journal active until its owner reconciles it.
            return {**metrics, "reason": "reconcile_required"}
        if mode == "collect":
            save("normalized", metrics)
            receipt = self.owner.publication_receipt(execution, remaining())
            if receipt and self.owner.pressure("public", remaining()) is True:
                metrics["public_verified"] = stage("freshness", receipt)
        return metrics


def replay_retained(
    directory, source, expected_sha256, execution, *, limit=100, binary=None
):
    """Append one bounded batch of approved, immutable NDJSON captures to private staging.

    Input rows are ObservationInput envelopes without Previous. Only this ledger
    can supply prior state. Never publish or replace canonical provider records.
    """
    import fcntl
    import hashlib
    import json
    import os
    import sqlite3
    import uuid
    from contextlib import closing

    directory = Path(directory)
    executable = binary or ROOT / "bin/inflearn-observe"
    if (
        directory.stat().st_mode & 0o077
        or directory.stat().st_uid != os.getuid()
        or not 1 <= limit <= 100
        or uuid.UUID(execution).version != 7
    ):
        raise ValueError("invalid staging scope")
    with (
        (directory / "intake.lock").open("ab") as lock,
        Path(source).open("rb") as stream,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        source_stat = os.fstat(stream.fileno())
        if not 0 < source_stat.st_size <= 64 << 20:
            raise ValueError("batch size")
        h = hashlib.sha256()
        while block := stream.read(1 << 20):
            h.update(block)
        if h.hexdigest() != expected_sha256:
            raise ValueError("capture mismatch")
        with closing(sqlite3.connect(directory / "inflearn.sqlite")) as db:
            db.executescript("""
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS batch(run TEXT PRIMARY KEY,seal TEXT UNIQUE,offset INTEGER);
            CREATE TABLE IF NOT EXISTS receipt(hash TEXT PRIMARY KEY,event TEXT UNIQUE,run TEXT,raw BLOB,delta TEXT);
            CREATE TABLE IF NOT EXISTS course(id INTEGER,locale TEXT,state TEXT,PRIMARY KEY(id,locale));
            """)
            with db:
                db.execute(
                    "INSERT OR IGNORE INTO batch VALUES(?,?,0)",
                    (execution, expected_sha256),
                )
                prior = db.execute(
                    "SELECT seal,offset FROM batch WHERE run=?", (execution,)
                ).fetchone()
                if not prior or prior[0] != expected_sha256:
                    raise ValueError("capture already claimed or changed")
                stream.seek(prior[1])
                counts = {
                    "received": 0,
                    "new": 0,
                    "changed": 0,
                    "duplicates": 0,
                    "price_changed": 0,
                    "missing": 0,
                    "stale": 0,
                    "restricted": 0,
                    "deleted": 0,
                }
                for _ in range(limit):
                    line = stream.readline(8 << 20)
                    if not line:
                        break
                    if len(line) >= 8 << 20:
                        raise ValueError("row size")
                    digest = hashlib.sha256(line).hexdigest()
                    if db.execute(
                        "SELECT 1 FROM receipt WHERE hash=?", (digest,)
                    ).fetchone():
                        counts["duplicates"] += 1
                        continue
                    envelope = json.loads(line)
                    course = envelope["Course"]
                    key = (course["CourseID"], course["Locale"])
                    if any(k.lower() == "previous" for k in envelope):
                        raise ValueError("unexpected prior state")
                    old = db.execute(
                        "SELECT state FROM course WHERE id=? AND locale=?", key
                    ).fetchone()
                    if old:
                        envelope["Previous"] = json.loads(old[0])
                    result = subprocess.run(
                        [executable],
                        input=json.dumps(envelope, ensure_ascii=False).encode(),
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                        env={},
                        timeout=10,
                        check=True,
                    )
                    delta = json.loads(result.stdout)
                    if (delta["State"]["CourseID"], delta["State"]["Locale"]) != key:
                        raise ValueError("observation identity")
                    db.execute(
                        "INSERT INTO receipt VALUES(?,?,?,?,?)",
                        (
                            digest,
                            delta["EventID"],
                            execution,
                            line,
                            result.stdout.decode(),
                        ),
                    )
                    if envelope["Outcome"] not in ("search_missing", "temporary"):
                        db.execute(
                            "INSERT OR REPLACE INTO course VALUES(?,?,?)",
                            (*key, json.dumps(delta["State"])),
                        )
                    changes = delta["Changes"] or []
                    counts["received"] += 1
                    for state in ("new", "restricted", "deleted"):
                        counts[state] += int(state in changes)
                    counts["changed"] += int(
                        bool(changes)
                        and envelope["Outcome"] == "observed"
                        and "new" not in changes
                    )
                    counts["price_changed"] += int(delta["PriceChanged"])
                    counts["missing"] += len(delta["TranslationMissing"] or [])
                    counts["stale"] += len(delta["TranslationStale"] or [])
                end = os.fstat(stream.fileno())
                if (source_stat.st_mtime_ns, source_stat.st_size) != (
                    end.st_mtime_ns,
                    end.st_size,
                ):
                    raise ValueError("source changed")
                db.execute(
                    "UPDATE batch SET offset=? WHERE run=?", (stream.tell(), execution)
                )
                return {
                    **counts,
                    "cursor": stream.tell(),
                    "complete": stream.tell() == end.st_size,
                }
