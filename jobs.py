"""Durable playbook queue shared by the web app and the runner."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

import utils

RESERVE_DB_BYTES = 32768
RESERVE_STATE_BYTES = 4096


class SubmissionConflict(ValueError):
    pass


class QueueFull(ValueError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def digest(content):
    return hashlib.sha256(content).hexdigest()


@contextmanager
def connect(database=None, *, read_only=False):
    database = database or utils.get_history_db_file()
    conn = None
    try:
        if read_only and os.path.exists(database):
            conn = sqlite3.connect(database, timeout=5)
            conn.row_factory = sqlite3.Row
            columns = {row[1] for row in conn.execute("PRAGMA table_info(jobs)")}
            if "acknowledged_at" in columns:
                yield conn
                return
            conn.close()
            conn = None

        db_dir = os.path.dirname(os.path.abspath(database))
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        conn = sqlite3.connect(database, timeout=5)
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL,
                target_key TEXT NOT NULL,
                spec TEXT NOT NULL,
                playbook TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'queued',
                output TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                started_at TEXT,
                finished_at TEXT
            );
            CREATE TABLE IF NOT EXISTS job_submissions (
                submission_key TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL,
                job_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS job_storage_reserves (
                job_id TEXT PRIMARY KEY,
                reserved_bytes BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS playbook_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                action TEXT NOT NULL,
                playbook TEXT NOT NULL,
                output TEXT NOT NULL,
                time TEXT NOT NULL
            );
        """)
        conn.execute("BEGIN IMMEDIATE")
        columns = {row[1] for row in conn.execute("PRAGMA table_info(jobs)")}
        for name, kind in (("exit_code", "INTEGER"), ("duration", "REAL"),
                           ("cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
                           ("process_identity", "TEXT"), ("acknowledged_at", "TEXT")):
            if name not in columns:
                conn.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
        conn.execute("DROP INDEX IF EXISTS jobs_active_target")
        conn.execute("""CREATE UNIQUE INDEX IF NOT EXISTS jobs_unreviewed_target ON jobs(target_key)
            WHERE state IN ('queued', 'running') OR
            (state IN ('uncertain', 'interrupted') AND acknowledged_at IS NULL)""")
        conn.commit()
        utils.ensure_history_schema(conn)
        yield conn
    except utils.StorageError:
        raise
    except (sqlite3.Error, OSError) as exc:
        utils.logger.error("Job storage error on %s: %s", database, exc)
        raise utils.StorageError(
            f"Job storage unavailable: {utils.describe_storage_error(exc)}"
        ) from exc
    finally:
        if conn is not None:
            conn.close()


def log_path(database, job_id, *, create_dir=True):
    directory = os.path.abspath(database or utils.get_history_db_file()) + ".logs"
    if create_dir:
        os.makedirs(directory, mode=0o700, exist_ok=True)
    return os.path.join(directory, job_id + ".log")


def finalization_path(database, job_id, *, create_dir=True):
    directory = os.path.abspath(database or utils.get_history_db_file()) + ".logs"
    if create_dir:
        os.makedirs(directory, mode=0o700, exist_ok=True)
    return os.path.join(directory, job_id + ".finalization.json")


def _write_exact_fd(fd, data):
    try:
        stream = os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise
    with stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def reserve_storage(database, job_id):
    """Pre-create and pre-allocate log and finalization files before execution.

    Raises ``utils.StorageError`` when storage cannot be reserved so callers
    never launch a playbook without reserved log and finalization storage.
    """
    try:
        logfile = log_path(database, job_id)
        fd = os.open(logfile, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        statefile = finalization_path(database, job_id)
        if not os.path.exists(statefile) or os.path.getsize(statefile) < RESERVE_STATE_BYTES:
            fd = os.open(statefile, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            _write_exact_fd(fd, b" " * RESERVE_STATE_BYTES)
    except OSError as exc:
        raise utils.StorageError(
            f"Could not reserve job storage before execution: {utils.describe_storage_error(exc)}"
        ) from exc


def _cleanup_files(database, job_id):
    for path in (log_path(database, job_id, create_dir=False),
                 finalization_path(database, job_id, create_dir=False)):
        try:
            os.unlink(path)
        except OSError:
            pass


def _remove_finalization_marker(database, job_id):
    try:
        os.unlink(finalization_path(database, job_id, create_dir=False))
    except OSError:
        pass


def read_finalization_failure(database, job_id):
    path = finalization_path(database, job_id, create_dir=False)
    try:
        raw = Path(path).read_bytes().strip()
    except OSError:
        return None
    if not raw:
        return None
    try:
        data = json.loads(raw.decode("utf-8", errors="replace"))
        return data if isinstance(data, dict) else None
    except ValueError:
        return {"observed_state": "uncertain", "error": "Finalization failed and state record was damaged."}


def record_finalization_failure(database, job_id, observed_state, exit_code, output_text, error_message):
    """Record a post-execution finalization failure into pre-reserved storage.

    Overwrites the pre-allocated reservation file in place so recording the
    failure succeeds even when the database is locked, read-only, or the disk
    has no remaining free blocks.
    """
    path = finalization_path(database, job_id, create_dir=False)
    tail = output_text[-1500:] if output_text else ""
    finished = now()
    while True:
        payload = json.dumps({
            "job_id": job_id,
            "observed_state": observed_state,
            "exit_code": exit_code,
            "finished_at": finished,
            "error": error_message,
            "output_tail": tail,
        }, separators=(",", ":")).encode("utf-8")
        if len(payload) <= RESERVE_STATE_BYTES or not tail:
            break
        tail = tail[len(tail) // 2 + 1:]
    if len(payload) > RESERVE_STATE_BYTES:
        payload = json.dumps({
            "job_id": job_id,
            "observed_state": observed_state,
            "exit_code": exit_code,
            "finished_at": finished,
            "error": error_message[:1024],
            "output_tail": "",
        }, separators=(",", ":")).encode("utf-8")
    try:
        if os.path.exists(path):
            fd = os.open(path, os.O_WRONLY | os.O_NOFOLLOW)
            data = payload.ljust(RESERVE_STATE_BYTES, b" ") if len(payload) < RESERVE_STATE_BYTES else payload
        else:
            os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            data = payload
        _write_exact_fd(fd, data)
    except OSError as exc:
        utils.logger.error("Could not write finalization failure marker for job %s: %s", job_id, exc)
        # Last-resort attempt to mark the DB row uncertain so it never appears stuck running.
        try:
            with connect(database) as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM job_storage_reserves WHERE job_id = ?", (job_id,))
                conn.execute(
                    "UPDATE jobs SET state = 'uncertain', output = ?, exit_code = ?, finished_at = ? "
                    "WHERE id = ? AND state = 'running'",
                    (f"[FINALIZATION FAILED] {error_message}", exit_code, finished, job_id),
                )
                conn.commit()
        except Exception:
            pass


def enqueue(spec, submission_key, capacity=100):
    database = utils.get_history_db_file()
    encoded = json.dumps(spec, sort_keys=True)
    fingerprint = digest(encoded.encode())
    target_key = digest(json.dumps([spec["playbook_path"], spec["execution_mode"],
                                    spec.get("inventory_path")]).encode())
    with connect(database) as conn:
        conn.execute("BEGIN IMMEDIATE")
        previous = conn.execute("""SELECT jobs.*, job_submissions.fingerprint AS request_fingerprint
            FROM job_submissions JOIN jobs ON jobs.id = job_submissions.job_id
            WHERE submission_key = ?""", (submission_key,)).fetchone()
        if previous:
            if previous["request_fingerprint"] != fingerprint:
                raise SubmissionConflict("This submission key belongs to a different run. Submit again with a new key.")
            return public(previous, database), False
        active = conn.execute("""SELECT * FROM jobs WHERE target_key = ? AND (state IN ('queued', 'running')
            OR (state IN ('uncertain', 'interrupted') AND acknowledged_at IS NULL))""",
                              (target_key,)).fetchone()
        if active:
            conn.execute("INSERT INTO job_submissions VALUES (?, ?, ?)", (submission_key, fingerprint, active["id"]))
            conn.commit()
            return public(active, database), False
        count = conn.execute("SELECT COUNT(*) FROM jobs WHERE state IN ('queued', 'running')").fetchone()[0]
        if count >= capacity:
            raise QueueFull("The run queue is full. Wait for a run to finish before submitting again.")
        job_id = uuid.uuid4().hex
        conn.execute("""INSERT INTO jobs
            (id, fingerprint, target_key, spec, playbook, created_at)
            VALUES (?, ?, ?, ?, ?, ?)""",
                     (job_id, fingerprint, target_key, encoded, spec["playbook"], now()))
        conn.execute("INSERT INTO job_submissions VALUES (?, ?, ?)", (submission_key, fingerprint, job_id))
        conn.execute("INSERT INTO job_storage_reserves VALUES (?, zeroblob(?))", (job_id, RESERVE_DB_BYTES))
        reserved = False
        try:
            reserve_storage(database, job_id)
            reserved = True
            conn.commit()
        except Exception:
            if reserved:
                _cleanup_files(database, job_id)
            raise
        return public(conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone(), database), True


def public(row, database=None):
    database = database or utils.get_history_db_file()
    result = {key: row[key] for key in ("id", "playbook", "state", "output", "created_at", "started_at",
                                        "finished_at", "exit_code", "duration", "cancel_requested")}
    finalization = (read_finalization_failure(database, row["id"])
                    if row["state"] in {"running", "uncertain"} else None)
    if finalization:
        result["state"] = "uncertain"
        result["observed_state"] = finalization.get("observed_state")
        if finalization.get("exit_code") is not None:
            result["exit_code"] = finalization.get("exit_code")
        result["finished_at"] = result["finished_at"] or finalization.get("finished_at")
        result["finalization_error"] = finalization.get("error")
        result["needs_review"] = True
        try:
            log_output = read_log(database, row["id"], "") or result["output"] or finalization.get("output_tail", "")
        except OSError:
            log_output = result["output"] or finalization.get("output_tail", "")
        result["output"] = f"{log_output}\n\n[FINALIZATION FAILED] {finalization.get('error')}".strip()
        return result
    if row["state"] == "running":
        try:
            result["output"] = read_log(database, row["id"], result["output"])
        except OSError:
            pass
    result["needs_review"] = row["state"] in {"uncertain", "interrupted"} and row["acknowledged_at"] is None
    return result


def get(job_id):
    database = utils.get_history_db_file()
    with connect(database, read_only=True) as conn:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return public(row, database) if row else None


def recent():
    database = utils.get_history_db_file()
    with connect(database, read_only=True) as conn:
        return [public(row, database) for row in conn.execute("SELECT * FROM jobs ORDER BY created_at DESC, rowid DESC LIMIT 20")]


def claim(database):
    """Commit running *before* starting a process. Never reclaim running jobs."""
    with connect(database) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM jobs WHERE state = 'queued' ORDER BY rowid LIMIT 1").fetchone()
        if not row:
            return None
        conn.execute("INSERT OR IGNORE INTO job_storage_reserves VALUES (?, zeroblob(?))",
                     (row["id"], RESERVE_DB_BYTES))
        conn.execute("UPDATE jobs SET state = 'running', started_at = ? WHERE id = ?", (now(), row["id"]))
        conn.commit()
        return {"id": row["id"], "spec": json.loads(row["spec"])}


def record_result(conn, row, state, output, exit_code=None):
    """Update one job and its history in the caller's transaction."""
    ended = now()
    duration = ((datetime.fromisoformat(ended) - datetime.fromisoformat(row["started_at"])).total_seconds()
                if row["started_at"] else None)
    conn.execute("""UPDATE jobs SET state = ?, output = ?, exit_code = ?, finished_at = ?, duration = ?
        WHERE id = ?""", (state, output, exit_code, ended, duration, row["id"]))
    conn.execute("""INSERT INTO playbook_runs
        (action, playbook, output, time, state, exit_code, started_at, finished_at, duration, job_id)
        VALUES ('run', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                 (row["playbook"], output, ended, state, exit_code, row["started_at"], ended, duration, row["id"]))


def finish(database, job_id, state, output, exit_code=None):
    """Persist the result and history together, once.

    If the database write fails, raises :class:`utils.StorageError` so
    callers never mistake a lost write for a completed job.
    """
    try:
        with connect(database) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM job_storage_reserves WHERE job_id = ?", (job_id,))
            row = conn.execute("SELECT * FROM jobs WHERE id = ? AND state = 'running'", (job_id,)).fetchone()
            if row:
                # A cancellation committed before completion wins this race.
                if row["cancel_requested"] and state in {"succeeded", "failed"}:
                    state = "canceled"
                    output += "\nCancellation requested before completion. Remote work may still be running."
                record_result(conn, row, state, output, exit_code)
            conn.commit()
    except utils.StorageError as exc:
        utils.logger.error("Finalization failed for job %s: %s", job_id, exc)
        raise utils.StorageError(
            f"Could not save final result for job {job_id}: {exc} "
            "Check affected hosts and repair storage before launching another run."
        ) from exc
    except Exception as exc:
        utils.logger.error("Finalization failed for job %s: %s", job_id, exc)
        raise utils.StorageError(
            f"Could not save final result for job {job_id}: {utils.describe_storage_error(exc)} "
            "Check affected hosts and repair storage before launching another run."
        ) from exc
    _remove_finalization_marker(database, job_id)


def read_log(database, job_id, fallback=""):
    try:
        return Path(log_path(database, job_id, create_dir=False)).read_bytes().decode("utf-8", errors="replace")
    except FileNotFoundError:
        return fallback


def register_process(database, job_id, owner):
    with connect(database) as conn:
        conn.execute("UPDATE jobs SET process_identity = ? WHERE id = ? AND state = 'running'",
                     (json.dumps(owner), job_id))
        conn.commit()


def recover(database):
    """Reconcile orphan groups under the exclusive runner lock; never replay."""
    import process_control

    with connect(database) as conn:
        rows = conn.execute("SELECT * FROM jobs WHERE state = 'running'").fetchall()
    for row in rows:
        if row["process_identity"]:
            process_control.terminate(json.loads(row["process_identity"]))
        finalization = read_finalization_failure(database, row["id"])
        if finalization:
            try:
                output = read_log(database, row["id"], "") or row["output"] or finalization.get("output_tail", "")
            except OSError:
                output = row["output"] or finalization.get("output_tail", "")
            message = f"[FINALIZATION FAILED] {finalization.get('error', 'Finalization failed.')}"
            finish(database, row["id"], "uncertain", (output + "\n\n" + message).strip(), finalization.get("exit_code"))
            continue
        try:
            output = read_log(database, row["id"], row["output"])
        except OSError:
            output = row["output"]
        cleanup = ("Local process group stopped." if row["process_identity"] else
                   "No process identity was recorded; local cleanup could not be verified.")
        message = f"Run interrupted before its result was recorded. {cleanup} Remote work may still be running. Check the affected hosts before acknowledging this run. It will not be replayed."
        finish(database, row["id"], "interrupted", output + "\n" + message)


def acknowledge(job_id):
    database = utils.get_history_db_file()
    with connect(database) as conn:
        conn.execute("BEGIN IMMEDIATE")
        result = conn.execute("""UPDATE jobs SET acknowledged_at = ? WHERE id = ?
            AND state IN ('uncertain', 'interrupted') AND acknowledged_at IS NULL""", (now(), job_id))
        if result.rowcount == 1:
            conn.commit()
            _remove_finalization_marker(database, job_id)
            return True
        finalization = read_finalization_failure(database, job_id)
        if finalization:
            row = conn.execute("SELECT * FROM jobs WHERE id = ? AND state = 'running'", (job_id,)).fetchone()
            if row:
                conn.execute("DELETE FROM job_storage_reserves WHERE job_id = ?", (job_id,))
                try:
                    log_output = read_log(database, job_id, "") or row["output"] or finalization.get("output_tail", "")
                except OSError:
                    log_output = row["output"] or finalization.get("output_tail", "")
                full_output = f"{log_output}\n\n[FINALIZATION FAILED] {finalization.get('error')}".strip()
                record_result(conn, row, "uncertain", full_output, finalization.get("exit_code"))
                conn.execute("UPDATE jobs SET acknowledged_at = ? WHERE id = ?", (now(), job_id))
                conn.commit()
                _remove_finalization_marker(database, job_id)
                return True
        conn.commit()
        return False


def cancel(job_id):
    """Cancel queued jobs atomically or ask the group owner to stop a live run."""
    database = utils.get_history_db_file()
    with connect(database) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if not row:
            return None
        if row["state"] not in {"queued", "running", "canceled"}:
            return False
        conn.execute("UPDATE jobs SET cancel_requested = 1 WHERE id = ?", (job_id,))
        queued = row["state"] == "queued"
        if queued:
            conn.execute("DELETE FROM job_storage_reserves WHERE job_id = ?", (job_id,))
            record_result(conn, row, "canceled", "Canceled before a local process was started.")
        conn.commit()
        if queued:
            _remove_finalization_marker(database, job_id)
        return public(conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone(), database)


def cancellation_requested(database, job_id):
    # The claim has already initialized the schema; polling needs no DDL locks.
    conn = sqlite3.connect(database, timeout=5)
    try:
        row = conn.execute("SELECT cancel_requested FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return bool(row[0]) if row else False
    finally:
        conn.close()
