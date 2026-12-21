"""VPC execution node (FastAPI).

Isolation model
---------------
* Admission acquires one permit from an ``asyncio.Semaphore(max_concurrency)`` without blocking.
  An over-full node answers HTTP 429, letting the gateway keep the task in its own queue.
* Async I/O handlers run on the event loop under ``asyncio.timeout``.
* CPU handlers and command-line sandbox jobs run in a ProcessPoolExecutor. Each pool slot owns
  exactly one single-worker executor, so a hard timeout can SIGKILL that worker (and, for a
  sandbox job, its whole process group) and replace the executor without poisoning other slots.
* SQLite records the admission before returning 202. Retries of the same task_id never execute
  twice on this node; completed tasks only schedule a callback redelivery.
* Terminal state is committed to SQLite with a pending callback. A persistent outbox loop
  delivers callbacks asynchronously with backoff, including across a worker restart.

This is at-most-once *per node* and at-least-once across the cluster. A retry on a different
node cannot see the first node's SQLite. Global exactly-once is intentionally not claimed.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import json
import logging
import math
import multiprocessing
import os
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import threading
import time
import traceback
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import Any

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Response, status

from common import (
    TaskMetadata,
    bearer_matches,
    load_config,
    validate_callback_target,
    validate_payload_target,
)
from handlers import (
    CPU_HANDLERS,
    IO_HANDLERS,
    SANDBOX_HANDLERS,
    SandboxSpec,
    TaskContext,
    supported_task_types,
)

logger = logging.getLogger("worker_node")

TERMINAL_STATES = frozenset({"completed", "failed", "timed_out"})
CALLBACK_STATUS = {"completed": "COMPLETED", "failed": "FAILED", "timed_out": "TIMEOUT"}


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class TaskExecutionError(Exception):
    """The task itself failed; it was not a timeout."""


class TaskTimeout(Exception):
    """The task exceeded a wall-clock execution budget."""


class ProcessJobTimeout(Exception):
    """A ProcessPool slot exceeded its hard timeout and was killed."""


class ProcessJobFailure(Exception):
    """A ProcessPool slot crashed or returned a structured failure."""


class TaskStore:
    """Small SQLite idempotency/outbox store. All calls are thread-safe via ``to_thread``."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self._lock = threading.Lock()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.path), timeout=15.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=15000")
        return connection

    def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, closing(self._connect()) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS task_runs (
                    task_id TEXT PRIMARY KEY,
                    task_type TEXT NOT NULL,
                    payload_url TEXT NOT NULL,
                    callback_url TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (
                        status IN ('accepted', 'running', 'completed', 'failed', 'timed_out')
                    ),
                    result_url TEXT,
                    error TEXT,
                    accepted_at REAL NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    callback_state TEXT NOT NULL DEFAULT 'pending' CHECK (
                        callback_state IN ('pending', 'delivered', 'failed')
                    ),
                    callback_attempts INTEGER NOT NULL DEFAULT 0,
                    callback_next_at REAL,
                    callback_last_error TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_task_runs_callback_due
                    ON task_runs(callback_state, callback_next_at);
                """
            )
            connection.commit()

    def get(self, task_id: str) -> dict[str, Any] | None:
        with self._lock, closing(self._connect()) as connection:
            row = connection.execute("SELECT * FROM task_runs WHERE task_id = ?", (task_id,)).fetchone()
            return dict(row) if row else None

    def accept(self, meta: TaskMetadata, now: float) -> None:
        with self._lock, closing(self._connect()) as connection:
            with connection:
                connection.execute(
                    """
                    INSERT INTO task_runs (
                        task_id, task_type, payload_url, callback_url, status, accepted_at
                    ) VALUES (?, ?, ?, ?, 'accepted', ?)
                    """,
                    (meta.task_id, meta.task_type, meta.payload_url, meta.callback_url, now),
                )

    def mark_running(self, task_id: str, now: float) -> None:
        with self._lock, closing(self._connect()) as connection:
            with connection:
                cursor = connection.execute(
                    "UPDATE task_runs SET status = 'running', started_at = ? "
                    "WHERE task_id = ? AND status = 'accepted'",
                    (now, task_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError(f"task {task_id} was not in accepted state")

    def mark_terminal(
        self,
        task_id: str,
        task_status: str,
        result_url: str | None,
        error: str | None,
        finished_at: float,
    ) -> None:
        if task_status not in {"completed", "failed", "timed_out"}:
            raise ValueError(f"invalid terminal status {task_status}")
        with self._lock, closing(self._connect()) as connection:
            with connection:
                cursor = connection.execute(
                    """
                    UPDATE task_runs
                    SET status = ?, result_url = ?, error = ?, finished_at = ?,
                        callback_state = 'pending', callback_attempts = 0,
                        callback_last_error = NULL, callback_next_at = ?
                    WHERE task_id = ?
                    """,
                    (task_status, result_url, error, finished_at, finished_at, task_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError(f"unknown task {task_id} at terminal transition")

    def recover_incomplete(self, now: float) -> int:
        """A process restart cannot know whether an interrupted task had side effects.

        Do not re-run it: record FAILED and let the callback loop notify Cloudflare. This keeps
        the per-node at-most-once guarantee even across crashes.
        """
        with self._lock, closing(self._connect()) as connection:
            with connection:
                cursor = connection.execute(
                    """
                    UPDATE task_runs
                    SET status = 'failed',
                        error = 'worker restarted before task completion; not re-executed',
                        finished_at = ?, callback_state = 'pending',
                        callback_attempts = 0, callback_last_error = NULL,
                        callback_next_at = ?
                    WHERE status IN ('accepted', 'running')
                    """,
                    (now, now),
                )
                return int(cursor.rowcount)

    def reset_callback(self, task_id: str, now: float) -> bool:
        """Used when a duplicate delivery asks us to resend a terminal result."""
        with self._lock, closing(self._connect()) as connection:
            with connection:
                cursor = connection.execute(
                    """
                    UPDATE task_runs
                    SET callback_state = 'pending', callback_attempts = 0,
                        callback_last_error = NULL, callback_next_at = ?
                    WHERE task_id = ? AND status IN ('completed', 'failed', 'timed_out')
                    """,
                    (now, task_id),
                )
                return cursor.rowcount == 1

    def due_callbacks(self, now: float, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock, closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT * FROM task_runs
                WHERE status IN ('completed', 'failed', 'timed_out')
                  AND callback_state = 'pending'
                  AND callback_next_at IS NOT NULL
                  AND callback_next_at <= ?
                ORDER BY callback_next_at ASC
                LIMIT ?
                """,
                (now, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    def next_callback_at(self) -> float | None:
        with self._lock, closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT MIN(callback_next_at) AS next_at FROM task_runs
                WHERE status IN ('completed', 'failed', 'timed_out')
                  AND callback_state = 'pending' AND callback_next_at IS NOT NULL
                """
            ).fetchone()
            value = row["next_at"] if row else None
            return float(value) if value is not None else None

    def callback_success(self, task_id: str) -> None:
        with self._lock, closing(self._connect()) as connection:
            with connection:
                connection.execute(
                    """
                    UPDATE task_runs
                    SET callback_state = 'delivered', callback_next_at = NULL,
                        callback_last_error = NULL
                    WHERE task_id = ?
                    """,
                    (task_id,),
                )

    def callback_failure(
        self,
        task_id: str,
        error: str,
        now: float,
        *,
        max_attempts: int,
        base_backoff: float,
        max_backoff: float,
        permanent: bool = False,
    ) -> tuple[int, str, float | None]:
        """Atomically increment the outbox attempt counter and schedule the next try."""
        with self._lock, closing(self._connect()) as connection:
            with connection:
                row = connection.execute(
                    "SELECT callback_attempts FROM task_runs WHERE task_id = ?", (task_id,)
                ).fetchone()
                attempts = (int(row["callback_attempts"]) if row else 0) + 1
                if permanent or attempts >= max_attempts:
                    state = "failed"
                    next_at = None
                else:
                    state = "pending"
                    next_at = now + min(base_backoff * (2 ** (attempts - 1)), max_backoff)
                connection.execute(
                    """
                    UPDATE task_runs
                    SET callback_attempts = ?, callback_next_at = ?,
                        callback_state = ?, callback_last_error = ?
                    WHERE task_id = ?
                    """,
                    (attempts, next_at, state, error[:2000], task_id),
                )
                return attempts, state, next_at


# ---------------------------------------------------------------------------
# ProcessPool child entry points (must be importable/picklable at module level)
# ---------------------------------------------------------------------------


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(data, handle)
    os.replace(temporary, path)


def _error_text(exc: BaseException, limit: int = 8000) -> str:
    try:
        text = "".join(traceback.format_exception_only(type(exc), exc)).strip()
    except Exception:
        text = repr(exc)
    return text[:limit]


def _sandbox_preexec(max_memory_mb: int, max_output_bytes: int, timeout_seconds: float):
    """Return a fork-time function applying per-command resource limits."""
    cpu_limit = max(1, math.ceil(timeout_seconds))

    def apply_limits() -> None:
        os.umask(0o077)
        try:
            import resource

            limits = [
                (resource.RLIMIT_CORE, (0, 0)),
                (resource.RLIMIT_FSIZE, (max_output_bytes, max_output_bytes)),
            ]
            if max_memory_mb > 0:
                memory = max_memory_mb * 1024 * 1024
                limits.append((resource.RLIMIT_AS, (memory, memory)))
            for limit_kind, limit_value in limits:
                try:
                    resource.setrlimit(limit_kind, limit_value)
                except (ValueError, OSError):
                    pass
            try:
                resource.setrlimit(resource.RLIMIT_CPU, (cpu_limit, cpu_limit + 1))
            except (ValueError, OSError):
                pass
        except ImportError:
            # resource is POSIX-only; the deployment target is Linux.
            pass

    return apply_limits


def _kill_process_group(pgid: int) -> None:
    if pgid <= 1 or pgid == os.getpgrp():
        return
    try:
        os.killpg(pgid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def _read_limited(path: Path, limit: int) -> tuple[str, bool]:
    with path.open("rb") as handle:
        data = handle.read(limit + 1)
    truncated = len(data) > limit
    return data[:limit].decode("utf-8", errors="replace"), truncated


def _run_sandbox_process(job: dict[str, Any]) -> dict[str, Any]:
    """Runs inside a ProcessPool worker. The command gets its own session/process group."""
    scratch_dir = Path(job["scratch_dir"])
    workdir = Path(job.get("workdir") or job["scratch_dir"])
    marker_path = Path(job["marker_path"])
    stdout_path = scratch_dir / "stdout.log"
    stderr_path = scratch_dir / "stderr.log"
    timeout_seconds = float(job["timeout_seconds"])
    max_output_bytes = int(job["max_output_bytes"])

    # Never leak the worker's cluster/storage secrets into untrusted commands.
    child_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "LC_ALL": "C.UTF-8",
        "HOME": str(workdir),
        "TMPDIR": str(workdir),
        "PYTHONUNBUFFERED": "1",
    }
    child_env.update(job.get("env", {}))

    preexec = _sandbox_preexec(int(job["max_memory_mb"]), max_output_bytes, timeout_seconds)
    with stdout_path.open("wb") as stdout_handle, stderr_path.open("wb") as stderr_handle:
        process = subprocess.Popen(
            job["argv"],
            stdin=subprocess.DEVNULL,
            stdout=stdout_handle,
            stderr=stderr_handle,
            cwd=str(workdir),
            env=child_env,
            start_new_session=True,
            close_fds=True,
            preexec_fn=preexec,
        )
        _atomic_write_json(
            marker_path,
            {
                "worker_pid": os.getpid(),
                "cmd_pid": process.pid,
                "cmd_pgid": process.pid,
            },
        )
        try:
            returncode = process.wait(timeout=timeout_seconds)
        except subprocess.TimeoutExpired:
            _kill_process_group(process.pid)
            try:
                process.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                try:
                    process.kill()
                    process.wait(timeout=2.0)
                except Exception:
                    pass
            return {
                "ok": False,
                "timed_out": True,
                "error": f"sandbox command exceeded {timeout_seconds:g}s wall-clock timeout",
            }

    stdout, stdout_truncated = _read_limited(stdout_path, max_output_bytes)
    stderr, stderr_truncated = _read_limited(stderr_path, max_output_bytes)
    if stdout_truncated or stderr_truncated:
        return {
            "ok": False,
            "timed_out": False,
            "error": f"sandbox output exceeded max_output_bytes={max_output_bytes}",
        }
    if returncode != 0:
        return {
            "ok": False,
            "timed_out": False,
            "error": f"sandbox command exited with code {returncode}: {stderr[:2000]}",
        }
    output = {
        "exit_code": returncode,
        "stdout": stdout,
        "stderr": stderr,
        "stdout_truncated": False,
        "stderr_truncated": False,
    }
    return {"ok": True, "output_json": json.dumps(output, ensure_ascii=False).encode("utf-8")}


def _process_entry(job: dict[str, Any]) -> dict[str, Any]:
    """ProcessPool target. Returns structured data; never relies on a parent-side timeout alone."""
    marker_path = Path(job["marker_path"])
    try:
        _atomic_write_json(marker_path, {"worker_pid": os.getpid()})
        if job["kind"] == "sandbox":
            return _run_sandbox_process(job)
        if job["kind"] == "cpu":
            function = CPU_HANDLERS[job["task_type"]]
            output = function(job["payload"], job["task_id"])
            encoded = json.dumps(output, ensure_ascii=False, allow_nan=False).encode("utf-8")
            return {"ok": True, "output_json": encoded}
        raise ValueError(f"unknown process job kind {job['kind']}")
    except BaseException as exc:
        return {"ok": False, "timed_out": False, "error": _error_text(exc)}


class ProcessJobRunner:
    """A pool of one-worker ProcessPoolExecutors with hard, per-slot kill/replace semantics."""

    def __init__(self, worker_cfg: dict[str, Any], work_dir: Path) -> None:
        process_cfg = worker_cfg.get("process_pool", {})
        self.max_workers = int(process_cfg.get("max_workers", 2))
        if self.max_workers < 1:
            raise ValueError("process_pool.max_workers must be >= 1")
        self.hard_timeout = float(process_cfg.get("hard_timeout_seconds", 120))
        self.grace = float(process_cfg.get("grace_seconds", 1.0))
        self.max_output_bytes = int(process_cfg.get("max_output_bytes", 1_048_576))
        self.max_memory_mb = int(process_cfg.get("max_memory_mb", 1024))
        self.max_result_bytes = int(worker_cfg.get("result_store", {}).get("max_result_bytes", 25 * 1024 * 1024))
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        # A single worker process owns this node-specific directory. Anything left from a
        # previous process is safe to remove before the event loop starts accepting jobs.
        for stale in self.work_dir.glob("job-*"):
            if stale.is_dir():
                shutil.rmtree(stale, ignore_errors=True)
        self._slots: asyncio.Queue[int] = asyncio.Queue()
        self._executors: list[concurrent.futures.ProcessPoolExecutor | None] = []
        self._closing = False
        context = multiprocessing.get_context("spawn")
        self._context = context
        for slot_index in range(self.max_workers):
            self._executors.append(self._new_executor())
            self._slots.put_nowait(slot_index)

    def _new_executor(self) -> concurrent.futures.ProcessPoolExecutor:
        return concurrent.futures.ProcessPoolExecutor(
            max_workers=1, mp_context=self._context
        )

    async def run_cpu(self, task_type: str, payload: Any, task_id: str) -> bytes:
        if self._closing:
            raise ProcessJobFailure("process runner is shutting down")
        timeout_seconds = self.hard_timeout
        return await self._run_job(
            {"kind": "cpu", "task_type": task_type, "payload": payload, "task_id": task_id},
            timeout_seconds,
        )

    async def run_sandbox(self, spec: SandboxSpec, workspace_dir: Path | None = None) -> bytes:
        if self._closing:
            raise ProcessJobFailure("process runner is shutting down")
        if not spec.argv:
            raise TaskExecutionError("sandbox argv must not be empty")
        timeout_seconds = min(spec.timeout_seconds or self.hard_timeout, self.hard_timeout)
        return await self._run_job(
            {
                "kind": "sandbox",
                "argv": spec.argv,
                "env": spec.env,
                "timeout_seconds": timeout_seconds,
                "max_output_bytes": self.max_output_bytes,
                "max_memory_mb": self.max_memory_mb,
            },
            timeout_seconds,
            workspace_dir=workspace_dir,
        )

    async def _run_job(
        self,
        job: dict[str, Any],
        timeout_seconds: float,
        workspace_dir: Path | None = None,
    ) -> bytes:
        slot_index = await self._slots.get()
        scratch_dir = Path(tempfile.mkdtemp(prefix="job-", dir=str(self.work_dir)))
        marker_path = scratch_dir / "marker.json"
        if workspace_dir is not None:
            workspace_dir.mkdir(parents=True, exist_ok=True)
            workdir = workspace_dir
        else:
            workdir = scratch_dir
        job = {
            **job,
            "scratch_dir": str(scratch_dir),
            "marker_path": str(marker_path),
            "workdir": str(workdir),
        }
        destroyed = False
        wrapped: asyncio.Future[dict[str, Any]] | None = None
        try:
            executor = self._executors[slot_index]
            if executor is None:
                raise ProcessJobFailure("process slot has no executor")
            future = executor.submit(_process_entry, job)
            wrapped = asyncio.wrap_future(future)

            def consume(done: asyncio.Future[dict[str, Any]]) -> None:
                if not done.cancelled():
                    try:
                        done.exception()
                    except BaseException:
                        pass

            wrapped.add_done_callback(consume)
            done, _ = await asyncio.wait({wrapped}, timeout=timeout_seconds + self.grace)
            if not done:
                await asyncio.to_thread(self._terminate_and_rebuild_slot, slot_index, scratch_dir)
                destroyed = True
                raise ProcessJobTimeout(
                    f"process job exceeded hard timeout {timeout_seconds:g}s "
                    f"(plus {self.grace:g}s grace) and was killed"
                )
            try:
                outcome = wrapped.result()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await asyncio.to_thread(self._terminate_and_rebuild_slot, slot_index, scratch_dir)
                destroyed = True
                raise ProcessJobFailure(f"process pool worker crashed: {exc!r}") from exc

            if not isinstance(outcome, dict):
                raise ProcessJobFailure("process worker returned an invalid outcome")
            if outcome.get("timed_out"):
                raise ProcessJobTimeout(str(outcome.get("error", "task timed out")))
            if not outcome.get("ok"):
                raise ProcessJobFailure(str(outcome.get("error", "process job failed")))
            output_json = outcome.get("output_json")
            if not isinstance(output_json, bytes):
                raise ProcessJobFailure("process worker returned no JSON result")
            if len(output_json) > self.max_result_bytes:
                raise TaskExecutionError(
                    f"result size {len(output_json)} exceeds result_store.max_result_bytes="
                    f"{self.max_result_bytes}"
                )
            return output_json
        except asyncio.CancelledError:
            if not destroyed:
                await asyncio.shield(
                    asyncio.to_thread(self._terminate_and_rebuild_slot, slot_index, scratch_dir)
                )
                destroyed = True
            raise
        finally:
            if not destroyed:
                await asyncio.to_thread(shutil.rmtree, scratch_dir, ignore_errors=True)
            if not self._closing:
                self._slots.put_nowait(slot_index)

    def _read_and_kill_marker(self, marker_path: Path, executor: concurrent.futures.ProcessPoolExecutor) -> None:
        marker: dict[str, Any] = {}
        try:
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            marker = {}

        cmd_pgid = marker.get("cmd_pgid")
        if isinstance(cmd_pgid, int):
            _kill_process_group(cmd_pgid)

        worker_pid = marker.get("worker_pid")
        if isinstance(worker_pid, int) and worker_pid > 1 and worker_pid != os.getpid():
            try:
                os.kill(worker_pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        else:
            # Last-resort fallback for a worker that never got as far as writing its marker.
            processes = getattr(executor, "_processes", None) or {}
            for pid in list(processes):
                try:
                    os.kill(pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass

    def _terminate_and_rebuild_slot(self, slot_index: int, scratch_dir: Path) -> None:
        """Blocking helper run in a thread. Kill, reap, and replace exactly one slot executor."""
        executor = self._executors[slot_index]
        if executor is not None:
            self._read_and_kill_marker(Path(scratch_dir) / "marker.json", executor)
            try:
                executor.shutdown(wait=True, cancel_futures=True)
            except Exception:
                logger.exception("error shutting down a dead process slot")
        if not self._closing:
            self._executors[slot_index] = self._new_executor()
        shutil.rmtree(scratch_dir, ignore_errors=True)

    async def aclose(self) -> None:
        self._closing = True
        executors = list(self._executors)
        self._executors = [None] * len(executors)

        def shutdown_all() -> None:
            for executor in executors:
                if executor is not None:
                    try:
                        executor.shutdown(wait=True, cancel_futures=True)
                    except Exception:
                        logger.exception("error closing process pool")

        await asyncio.to_thread(shutdown_all)


# ---------------------------------------------------------------------------
# Worker node
# ---------------------------------------------------------------------------


class WorkerNode:
    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.cfg = config["worker"]
        self.auth_token: str = config["auth"]["token"]

        self.node_id = str(self.cfg.get("node_id", "gh-linux-1"))
        self.advertise_url = str(self.cfg.get("advertise_url", "")).rstrip("/")
        self.gateway_url = str(self.cfg.get("gateway_url", "")).rstrip("/")
        self.bind_host = str(self.cfg.get("host", "0.0.0.0"))
        self.port = int(self.cfg.get("port", 8001))
        self.tags = tuple(str(tag) for tag in self.cfg.get("tags", []))
        self.max_concurrency = int(self.cfg.get("max_concurrency", 4))
        if self.max_concurrency < 1:
            raise ValueError("worker.max_concurrency must be >= 1")
        self.io_timeout = float(self.cfg.get("io_timeout_seconds", 60))
        self.heartbeat_interval = float(self.cfg.get("heartbeat_interval_seconds", 2.0))
        self.heartbeat_request_timeout = float(self.cfg.get("heartbeat_request_timeout_seconds", 3.0))
        self.drain_after_seconds = max(0.0, float(self.cfg.get("drain_after_seconds", 0) or 0))
        self._started_monotonic = time.monotonic()
        self._draining = False
        self.max_payload_bytes = int(self.cfg.get("max_payload_bytes", 10 * 1024 * 1024))
        self.allowed_payload_origins: list[str] = list(self.cfg.get("allowed_payload_origins", []))
        self.allowed_callback_origins: list[str] = list(self.cfg.get("allowed_callback_origins", []))
        self.task_types = supported_task_types()

        self.store = TaskStore(Path(self.cfg.get("db_path", "./data/worker.sqlite3")))
        self.work_dir = Path(self.cfg.get("work_dir", "./data/work")) / self.node_id
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.session_workspace_ttl_seconds = max(
            60.0, float(self.cfg.get("session_workspace_ttl_seconds", 86400))
        )
        self.sessions_dir = self.work_dir / "sessions"
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._prune_session_workspaces()

        store_cfg = self.cfg.get("result_store", {})
        self.upload_url_template = str(store_cfg.get("upload_url_template", ""))
        self.public_url_template = str(store_cfg.get("public_url_template", ""))
        self.result_request_headers = dict(store_cfg.get("request_headers", {}))
        self.result_timeout = float(store_cfg.get("timeout_seconds", 20.0))
        self.max_result_bytes = int(store_cfg.get("max_result_bytes", 25 * 1024 * 1024))
        for key, template in (("upload_url_template", self.upload_url_template), ("public_url_template", self.public_url_template)):
            if not template or "{task_id}" not in template:
                raise ValueError(f"worker.result_store.{key} must contain the {{task_id}} placeholder")

        callback_cfg = self.cfg.get("callback", {})
        self.callback_max_attempts = max(1, int(callback_cfg.get("max_attempts", 12)))
        self.callback_timeout = float(callback_cfg.get("timeout_seconds", 5.0))
        self.callback_base_backoff = float(callback_cfg.get("base_backoff_seconds", 1.0))
        self.callback_max_backoff = float(callback_cfg.get("max_backoff_seconds", 60.0))

        self.http: httpx.AsyncClient | None = None
        self.runner: ProcessJobRunner | None = None
        self.active_ids: set[str] = set()
        self._slot_semaphore = asyncio.Semaphore(self.max_concurrency)
        # Keep enough history for heartbeats lost during transient gateway downtime.
        self.recent_finished: deque[str] = deque(maxlen=1024)
        self._admission_lock = asyncio.Lock()
        self._callback_wake = asyncio.Event()
        self._callback_inflight: set[str] = set()
        self._run_tasks: set[asyncio.Task[Any]] = set()
        self._callback_tasks: set[asyncio.Task[Any]] = set()
        self._background: list[asyncio.Task[Any]] = []

    def _prune_session_workspaces(self) -> None:
        cutoff = time.time() - self.session_workspace_ttl_seconds
        for entry in self.sessions_dir.iterdir():
            if not entry.is_dir():
                continue
            try:
                if entry.stat().st_mtime < cutoff:
                    shutil.rmtree(entry, ignore_errors=True)
            except OSError:
                continue

    def _session_workspace(self, session_id: str) -> Path:
        # Hash the opaque session handle so it can never escape the node's session root.
        digest = hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:32]
        path = self.sessions_dir / digest
        path.mkdir(parents=True, exist_ok=True)
        return path

    # ----------------------------------------------------------------- lifecycle

    def build_app(self) -> FastAPI:
        @asynccontextmanager
        async def lifespan(_: FastAPI) -> AsyncIterator[None]:
            await asyncio.to_thread(self.store.initialize)
            recovered = await asyncio.to_thread(self.store.recover_incomplete, time.time())
            if recovered:
                logger.warning("recovered %d interrupted task(s): marked FAILED, will callback", recovered)
            self.http = httpx.AsyncClient(
                follow_redirects=False,
                timeout=httpx.Timeout(120.0, connect=10.0),
                limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
            )
            self.runner = ProcessJobRunner(self.cfg, self.work_dir)
            self._background = [
                asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
                asyncio.create_task(self._callback_loop(), name="callback-outbox"),
            ]
            try:
                yield
            finally:
                for task in list(self._run_tasks):
                    task.cancel()
                if self._run_tasks:
                    await asyncio.gather(*list(self._run_tasks), return_exceptions=True)
                for task in self._background:
                    task.cancel()
                await asyncio.gather(*self._background, return_exceptions=True)
                for task in list(self._callback_tasks):
                    task.cancel()
                if self._callback_tasks:
                    await asyncio.gather(*list(self._callback_tasks), return_exceptions=True)
                if self.runner:
                    await self.runner.aclose()
                if self.http:
                    await self.http.aclose()

        app = FastAPI(title=f"VPC worker node {self.node_id}", version="1.0.0", lifespan=lifespan)

        async def auth(authorization: str | None = Header(default=None)) -> None:
            if not bearer_matches(authorization, self.auth_token):
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="invalid or missing Bearer token",
                    headers={"WWW-Authenticate": "Bearer"},
                )

        @app.get("/health")
        async def health() -> dict[str, Any]:
            return {
                "status": "healthy",
                "node_id": self.node_id,
                "active_slots": len(self.active_ids),
                "max_concurrency": self.max_concurrency,
                "tags": list(self.tags),
                "task_types": self.task_types,
                "advertise_url": self.advertise_url,
                "draining": self._draining,
            }

        @app.post("/execute", status_code=status.HTTP_202_ACCEPTED)
        async def execute(
            meta: TaskMetadata,
            response: Response,
            _: None = Depends(auth),
        ) -> dict[str, Any]:
            try:
                validate_callback_target(meta, self.allowed_callback_origins)
                validate_payload_target(meta, self.allowed_payload_origins)
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            if self._draining:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="worker node is draining and not accepting new tasks",
                    headers={"Retry-After": "5"},
                )
            if meta.task_type not in self.task_types:
                raise HTTPException(status_code=422, detail=f"no handler for task_type {meta.task_type}")

            async with self._admission_lock:
                existing = await asyncio.to_thread(self.store.get, meta.task_id)
                if existing is not None:
                    if (
                        existing["task_type"] != meta.task_type
                        or existing["payload_url"] != meta.payload_url
                        or existing["callback_url"] != meta.callback_url
                    ):
                        raise HTTPException(status_code=409, detail="task_id exists with different metadata")
                    if existing["status"] in TERMINAL_STATES:
                        await asyncio.to_thread(self.store.reset_callback, meta.task_id, time.time())
                        self._callback_wake.set()
                    response.status_code = 200
                    return {
                        "task_id": meta.task_id,
                        "status": existing["status"],
                        "duplicate": True,
                        "node_id": self.node_id,
                    }

                if self._slot_semaphore.locked():
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail="no free execution slot",
                        headers={"Retry-After": "1"},
                    )

                accepted_at = time.time()
                await asyncio.to_thread(self.store.accept, meta, accepted_at)
                # The permit is acquired before returning 202. No other admission can take it
                # while admission_lock is held; acquire() returns immediately because locked()
                # was false at the capacity check above.
                await self._slot_semaphore.acquire()
                self.active_ids.add(meta.task_id)

            task = asyncio.create_task(self._run_task(meta, accepted_at), name=f"task-{meta.task_id}")
            self._run_tasks.add(task)
            task.add_done_callback(self._run_tasks.discard)
            return {
                "task_id": meta.task_id,
                "status": "accepted",
                "node_id": self.node_id,
            }

        return app

    # ----------------------------------------------------------------- execution

    async def _run_task(self, meta: TaskMetadata, accepted_at: float) -> None:
        task_id = meta.task_id
        try:
            await asyncio.to_thread(self.store.mark_running, task_id, time.time())
            try:
                result_url = await self._execute(meta)
            except asyncio.CancelledError:
                await asyncio.shield(
                    self._finalize(meta, "failed", None, "worker shutting down; task interrupted")
                )
                raise
            except TaskTimeout as exc:
                await self._finalize(meta, "timed_out", None, str(exc))
                logger.warning("task=%s timed out: %s", task_id, exc)
            except TaskExecutionError as exc:
                await self._finalize(meta, "failed", None, str(exc))
                logger.warning("task=%s failed: %s", task_id, exc)
            except Exception as exc:
                await self._finalize(meta, "failed", None, f"{type(exc).__name__}: {exc}")
                logger.exception("task=%s failed unexpectedly", task_id)
            else:
                await self._finalize(meta, "completed", result_url, None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("task=%s infrastructure failure before terminal commit", task_id)
            try:
                await asyncio.shield(
                    self._finalize(
                        meta,
                        "failed",
                        None,
                        f"worker internal error: {type(exc).__name__}: {exc}",
                    )
                )
            except Exception:
                logger.exception("task=%s could not persist infrastructure failure", task_id)
        finally:
            self.active_ids.discard(task_id)
            self._slot_semaphore.release()
            self.recent_finished.append(task_id)
            self._callback_wake.set()

    async def _finalize(
        self, meta: TaskMetadata, task_status: str, result_url: str | None, error: str | None
    ) -> None:
        error = error[:8000] if error is not None else None
        await asyncio.to_thread(
            self.store.mark_terminal,
            meta.task_id,
            task_status,
            result_url,
            error,
            time.time(),
        )
        self._callback_wake.set()

    @staticmethod
    def _serialize_json(value: Any) -> bytes:
        try:
            return json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise TaskExecutionError(f"handler result is not valid JSON: {exc}") from exc

    async def _fetch_payload(self, meta: TaskMetadata) -> Any:
        assert self.http is not None
        try:
            try:
                validate_payload_target(meta, self.allowed_payload_origins)
            except ValueError as exc:
                raise TaskExecutionError(str(exc)) from exc

            timeout = httpx.Timeout(
                connect=min(10.0, self.io_timeout),
                read=self.io_timeout,
                write=self.io_timeout,
                pool=5.0,
            )
            async with self.http.stream("GET", meta.payload_url, timeout=timeout) as response:
                response.raise_for_status()
                declared = response.headers.get("content-length")
                if declared is not None:
                    try:
                        if int(declared) > self.max_payload_bytes:
                            raise TaskExecutionError(
                                f"payload exceeds max_payload_bytes={self.max_payload_bytes}"
                            )
                    except ValueError:
                        pass
                chunks: list[bytes] = []
                total = 0
                async for chunk in response.aiter_bytes():
                    total += len(chunk)
                    if total > self.max_payload_bytes:
                        raise TaskExecutionError(
                            f"payload exceeds max_payload_bytes={self.max_payload_bytes}"
                        )
                    chunks.append(chunk)
        except TaskExecutionError:
            raise
        except Exception as exc:
            raise TaskExecutionError(f"failed to download payload pointer: {type(exc).__name__}: {exc}") from exc

        try:
            return json.loads(b"".join(chunks).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TaskExecutionError("payload_url must return UTF-8 JSON") from exc

    async def _upload_result(self, task_id: str, body: bytes) -> str:
        assert self.http is not None
        if len(body) > self.max_result_bytes:
            raise TaskExecutionError(
                f"result size {len(body)} exceeds result_store.max_result_bytes={self.max_result_bytes}"
            )
        upload_url = self.upload_url_template.replace("{task_id}", task_id)
        public_url = self.public_url_template.replace("{task_id}", task_id)
        response = await self.http.put(
            upload_url,
            content=body,
            headers={**self.result_request_headers, "Content-Type": "application/json"},
            timeout=self.result_timeout,
        )
        response.raise_for_status()
        return public_url

    async def _execute(self, meta: TaskMetadata) -> str:
        assert self.runner is not None
        assert self.http is not None
        payload = await self._fetch_payload(meta)
        context = TaskContext(
            task_id=meta.task_id,
            task_type=meta.task_type,
            payload=payload,
            http=self.http,
        )
        workspace_dir: Path | None = None
        if meta.session_id and meta.task_type in SANDBOX_HANDLERS:
            workspace_dir = self._session_workspace(meta.session_id)

        if meta.task_type in IO_HANDLERS:
            try:
                async with asyncio.timeout(self.io_timeout):
                    result = await IO_HANDLERS[meta.task_type](context)
            except TimeoutError as exc:
                raise TaskTimeout(
                    f"io handler exceeded io_timeout_seconds={self.io_timeout:g}"
                ) from exc
            output = self._serialize_json(result)
        elif meta.task_type in CPU_HANDLERS:
            try:
                output = await self.runner.run_cpu(meta.task_type, payload, meta.task_id)
            except ProcessJobTimeout as exc:
                raise TaskTimeout(str(exc)) from exc
            except ProcessJobFailure as exc:
                raise TaskExecutionError(str(exc)) from exc
        elif meta.task_type in SANDBOX_HANDLERS:
            spec = SANDBOX_HANDLERS[meta.task_type](context)
            try:
                output = await self.runner.run_sandbox(spec, workspace_dir=workspace_dir)
            except ProcessJobTimeout as exc:
                raise TaskTimeout(str(exc)) from exc
            except ProcessJobFailure as exc:
                raise TaskExecutionError(str(exc)) from exc
            if workspace_dir is not None:
                try:
                    os.utime(workspace_dir, None)
                except OSError:
                    pass
        else:
            raise TaskExecutionError(f"unsupported task_type {meta.task_type}")

        return await self._upload_result(meta.task_id, output)

    # ----------------------------------------------------------------- heartbeat

    async def _heartbeat_loop(self) -> None:
        assert self.http is not None
        logger.info("heartbeat loop started; gateway=%s", self.gateway_url)
        while True:
            if (
                self.drain_after_seconds > 0
                and time.monotonic() - self._started_monotonic >= self.drain_after_seconds
                and not self._draining
            ):
                self._draining = True
                logger.info(
                    "heartbeat drain started after %.0fs; no new task types will be advertised",
                    self.drain_after_seconds,
                )
            payload = {
                "node_id": self.node_id,
                "advertise_url": self.advertise_url,
                "tags": list(self.tags),
                # Empty task_types is the gateway's capability filter: existing tasks continue,
                # but no new task can be scheduled to a draining node.
                "task_types": [] if self._draining else self.task_types,
                "max_concurrency": self.max_concurrency,
                "active_task_ids": sorted(self.active_ids),
                "recently_finished_task_ids": list(self.recent_finished),
            }
            try:
                response = await self.http.post(
                    f"{self.gateway_url}/internal/heartbeat",
                    json=payload,
                    headers={"Authorization": f"Bearer {self.auth_token}"},
                    timeout=self.heartbeat_request_timeout,
                )
                if response.status_code != 200:
                    logger.warning(
                        "heartbeat rejected: HTTP %d %s", response.status_code, response.text[:300]
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("heartbeat failed: %r", exc)
            await asyncio.sleep(self.heartbeat_interval)

    # ----------------------------------------------------------------- callback outbox

    async def _callback_loop(self) -> None:
        assert self.http is not None
        logger.info("callback outbox loop started")
        while True:
            try:
                self._callback_wake.clear()
                now = time.time()
                rows = await asyncio.to_thread(self.store.due_callbacks, now, 20)
                for row in rows:
                    task_id = row["task_id"]
                    if task_id in self._callback_inflight:
                        continue
                    self._callback_inflight.add(task_id)
                    task = asyncio.create_task(
                        self._deliver_callback(row), name=f"callback-{task_id}"
                    )
                    self._callback_tasks.add(task)
                    task.add_done_callback(self._callback_tasks.discard)

                next_at = await asyncio.to_thread(self.store.next_callback_at)
                if next_at is None:
                    timeout: float | None = None
                else:
                    timeout = max(0.05, min(5.0, next_at - time.time()))
                try:
                    await asyncio.wait_for(self._callback_wake.wait(), timeout=timeout)
                except TimeoutError:
                    pass
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("callback outbox loop failed; retrying")
                await asyncio.sleep(1.0)

    async def _deliver_callback(self, row: dict[str, Any]) -> None:
        assert self.http is not None
        task_id = row["task_id"]
        started_at = row.get("started_at")
        finished_at = row.get("finished_at") or time.time()
        execution_time_ms = (
            max(0, int((finished_at - started_at) * 1000)) if started_at is not None else None
        )
        payload: dict[str, Any] = {
            "status": CALLBACK_STATUS[row["status"]],
            "node_id": self.node_id,
            "result_url": row.get("result_url"),
            "error": row.get("error"),
            "execution_time_ms": execution_time_ms,
        }
        try:
            try:
                response = await self.http.post(
                    row["callback_url"],
                    json=payload,
                    headers={"Authorization": f"Bearer {self.auth_token}"},
                    timeout=self.callback_timeout,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                attempts, state, next_at = await asyncio.to_thread(
                    self.store.callback_failure,
                    task_id,
                    f"callback transport error: {type(exc).__name__}: {exc}",
                    time.time(),
                    max_attempts=self.callback_max_attempts,
                    base_backoff=self.callback_base_backoff,
                    max_backoff=self.callback_max_backoff,
                )
                logger.warning(
                    "callback task=%s attempt=%d transport error %r; state=%s next_at=%s",
                    task_id,
                    attempts,
                    exc,
                    state,
                    next_at,
                )
                return

            if 200 <= response.status_code < 300:
                await asyncio.to_thread(self.store.callback_success, task_id)
                logger.info("callback delivered task=%s HTTP %d", task_id, response.status_code)
                return

            permanent = (
                400 <= response.status_code < 500 and response.status_code not in (408, 425, 429)
            )
            attempts, state, next_at = await asyncio.to_thread(
                self.store.callback_failure,
                task_id,
                f"callback HTTP {response.status_code}: {response.text[:500]}",
                time.time(),
                max_attempts=self.callback_max_attempts,
                base_backoff=self.callback_base_backoff,
                max_backoff=self.callback_max_backoff,
                permanent=permanent,
            )
            log = logger.error if permanent or state == "failed" else logger.warning
            log(
                "callback task=%s attempt=%d HTTP %d permanent=%s state=%s next_at=%s",
                task_id,
                attempts,
                response.status_code,
                permanent,
                state,
                next_at,
            )
        finally:
            self._callback_inflight.discard(task_id)
            self._callback_wake.set()


def create_app(config: dict[str, Any] | None = None) -> FastAPI:
    settings = config or load_config()
    return WorkerNode(settings).build_app()


def main() -> None:
    import uvicorn

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = load_config()
    worker_cfg = settings["worker"]
    logging.getLogger(__name__).info("starting worker node %s", worker_cfg.get("node_id"))
    uvicorn.run(
        create_app(settings),
        host=str(worker_cfg.get("host", "0.0.0.0")),
        port=int(worker_cfg.get("port", 8001)),
    )


app = create_app()

if __name__ == "__main__":
    main()
