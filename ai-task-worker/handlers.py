"""Example I/O, CPU and command handlers.

There are three execution contracts, matching the three workers in worker_node.py:

* ``IO_HANDLERS``      — async ``(TaskContext) -> JSON value``; runs on the event loop.
* ``CPU_HANDLERS``     — sync ``(payload, task_id) -> JSON value``; runs in ProcessPoolExecutor.
* ``SANDBOX_HANDLERS`` — sync ``(TaskContext) -> SandboxSpec``; the command runs as a separate
  process group inside a ProcessPoolExecutor worker.

Every return value must be JSON serialisable. The worker uploads it to object storage and puts
only the resulting ``result_url`` in the callback.
"""

from __future__ import annotations

import base64
import os
import re
import shlex
import shutil
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

from common import require_nonempty_string


@dataclass(slots=True)
class TaskContext:
    task_id: str
    task_type: str
    payload: Any
    # A shared httpx.AsyncClient is supplied by the worker for I/O handlers.
    http: httpx.AsyncClient | None = None


@dataclass(slots=True)
class SandboxSpec:
    argv: list[str]
    timeout_seconds: float | None = None
    env: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# I/O handlers (asyncio; must not block and must not do CPU-heavy work)
# ---------------------------------------------------------------------------


async def handle_echo(ctx: TaskContext) -> Any:
    """Round-trip test handler. The payload is a small JSON document."""
    return {"echo": ctx.payload, "task_id": ctx.task_id}


async def handle_remote_llm(ctx: TaskContext) -> Any:
    """Call an OpenAI-compatible chat-completions endpoint (pure network I/O).

    Configure on the worker node:
        LLM_API_URL=https://api.example.com/v1/chat/completions
        LLM_API_KEY=...
        LLM_MODEL=...                     # optional default
    Payload: {"prompt": "...", "max_tokens": 512, "model": "..."}.

    No inference library is required on this node; this is the cheap I/O path.
    """
    payload = ctx.payload
    if not isinstance(payload, dict):
        raise ValueError("llm_remote payload must be a JSON object")
    prompt = require_nonempty_string(payload.get("prompt"), "prompt", max_length=100_000)
    url = os.environ.get("LLM_API_URL", "").strip()
    api_key = os.environ.get("LLM_API_KEY", "").strip()
    if not url or not api_key:
        raise RuntimeError("LLM_API_URL and LLM_API_KEY must be set in the worker environment")
    model = payload.get("model") or os.environ.get("LLM_MODEL")
    if not isinstance(model, str) or not model:
        raise ValueError("payload.model or LLM_MODEL is required")
    max_tokens = _bounded_int(payload.get("max_tokens", 512), "max_tokens", 1, 8192)

    request_body = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
    }
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    own_client = ctx.http is None
    client = ctx.http or httpx.AsyncClient(timeout=httpx.Timeout(120.0))
    try:
        response = await client.post(url, json=request_body, headers=headers)
        response.raise_for_status()
        data = response.json()
    finally:
        if own_client:
            await client.aclose()
    try:
        text = data["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError) as exc:
        raise RuntimeError("unexpected chat-completions response shape") from exc
    return {"model": model, "text": text, "usage": data.get("usage")}


# ---------------------------------------------------------------------------
# CPU handlers (sync functions executed in a ProcessPoolExecutor)
# ---------------------------------------------------------------------------


def handle_text_summarize(payload: Any, task_id: str) -> Any:
    """A dependency-free, deterministic starter "AI" processor.

    It is deliberately simple (first N sentences); replace it with your model. Keeping it in
    CPU_HANDLERS demonstrates the rule: CPU-bound Python never blocks the FastAPI event loop.

    Payload: {"text": "...", "max_sentences": 3}.
    """
    if not isinstance(payload, dict):
        raise ValueError("text_summarize payload must be a JSON object")
    text = require_nonempty_string(payload.get("text"), "text", max_length=2_000_000)
    max_sentences = _bounded_int(payload.get("max_sentences", 3), "max_sentences", 1, 20)
    sentences = [part.strip() for part in re.split(r"(?<=[.!?。！？])\s+|\n+", text) if part.strip()]
    if not sentences:
        sentences = [text.strip()]
    return {
        "summary": " ".join(sentences[:max_sentences]),
        "selected_sentences": min(max_sentences, len(sentences)),
        "input_chars": len(text),
        "task_id": task_id,
    }


# ---------------------------------------------------------------------------
# Command-line sandbox preparation (execution itself lives in worker_node.py)
# ---------------------------------------------------------------------------


def prepare_sandbox_exec(ctx: TaskContext) -> SandboxSpec:
    """Turn a JSON payload into a sandbox command specification.

    Payload: {"argv": ["python3", "-c", "print('hi')"], "timeout_seconds": 2,
              "env": {"NAME": "value"}}.

    The worker applies the hard timeout and resource limits. There is intentionally no
    command-name allowlist; argv is executed directly. This is process-level isolation,
    NOT a security boundary for hostile tenants (use a container or microVM runtime for that).
    """
    payload = ctx.payload
    if not isinstance(payload, dict):
        raise ValueError("sandbox_exec payload must be a JSON object")
    argv = payload.get("argv")
    if not isinstance(argv, list) or not argv or not all(isinstance(item, str) for item in argv):
        raise ValueError("argv must be a non-empty list of strings")
    if len(argv) > 64 or any(not item or len(item) > 16_384 for item in argv):
        raise ValueError("argv is too long")
    timeout = payload.get("timeout_seconds")
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout_seconds must be a positive number")
        timeout = float(timeout)
    raw_env = payload.get("env", {})
    if not isinstance(raw_env, dict) or len(raw_env) > 32:
        raise ValueError("env must be an object with at most 32 entries")
    env: dict[str, str] = {}
    for key, value in raw_env.items():
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError("invalid environment variable name")
        if key in {"LD_PRELOAD", "LD_LIBRARY_PATH", "PYTHONPATH", "PYTHONSTARTUP"}:
            raise ValueError(f"{key} is not allowed in sandbox env")
        if not isinstance(value, str) or len(value) > 4096 or "\x00" in value:
            raise ValueError("invalid environment variable value")
        env[key] = value
    return SandboxSpec(argv=argv, timeout_seconds=timeout, env=env)


# ---------------------------------------------------------------------------
# Headless cyber-harness (cyber-scan / aiscan) agent task
# ---------------------------------------------------------------------------

AGENT_DEFAULT_TIMEOUT_SECONDS = 1800
AGENT_MAX_TIMEOUT_SECONDS = 3600


def prepare_agent_exec(ctx: TaskContext) -> SandboxSpec:
    """Turn a prompt into a one-shot `aiscan agent` execution.

    Payload: {"prompt": "...", "timeout_seconds": 1800}.
    The agent binary, model endpoint and key come from the node environment
    (CYBER_SCAN_BIN, CYBER_PROVIDER, CYBER_BASE_URL, CYBER_MODEL, CYBER_API_KEY).
    The agent runs in the job's scratch directory and may call shell and file tools;
    it is not a container or multi-tenant security boundary.
    """
    payload = ctx.payload
    if not isinstance(payload, dict):
        raise ValueError("agent_exec payload must be a JSON object")
    prompt = require_nonempty_string(payload.get("prompt"), "prompt", max_length=100_000)
    timeout = _bounded_int(
        payload.get("timeout_seconds", AGENT_DEFAULT_TIMEOUT_SECONDS),
        "timeout_seconds",
        5,
        AGENT_MAX_TIMEOUT_SECONDS,
    )

    binary = os.environ.get("CYBER_SCAN_BIN", "").strip()
    if not binary:
        binary = shutil.which("cyber-scan") or shutil.which("aiscan") or ""
    if not binary or not os.path.isfile(binary):
        raise RuntimeError(
            "cyber-harness is not installed on this worker node (set CYBER_SCAN_BIN or install aiscan)"
        )

    env: dict[str, str] = {}
    for key in ("CYBER_PROVIDER", "CYBER_BASE_URL", "CYBER_MODEL", "CYBER_API_KEY"):
        value = os.environ.get(key, "").strip()
        if value:
            env[key] = value
    if not env.get("CYBER_API_KEY"):
        raise RuntimeError("CYBER_API_KEY is not configured on this worker node")

    # `--prompt` accepts a natural-language prompt or a prompt-file path. Passing long
    # prompts directly makes the CLI stat() a path longer than NAME_MAX on Linux, so
    # always hand it a real temp file (base64 keeps arbitrary prompt text off the shell).
    prompt_b64 = base64.b64encode(prompt.encode("utf-8")).decode("ascii")
    script = "\n".join(
        [
            "set -euo pipefail",
            'prompt_file="$(mktemp /tmp/cyber-agent-prompt.XXXXXX)"',
            'trap \'rm -f "$prompt_file"\' EXIT',
            f"printf '%s' '{prompt_b64}' | base64 -d > \"$prompt_file\"",
            f"{shlex.quote(binary)} agent --no-color --output-format=json --timeout={int(timeout)} --prompt=\"$prompt_file\"",
        ]
    )
    argv = ["/bin/bash", "-c", script]
    return SandboxSpec(argv=argv, timeout_seconds=float(timeout), env=env)


# ---------------------------------------------------------------------------
# Registries consumed by worker_node.py
# ---------------------------------------------------------------------------

IO_HANDLERS: dict[str, Callable[[TaskContext], Awaitable[Any]]] = {
    "echo": handle_echo,
    "llm_remote": handle_remote_llm,
}
CPU_HANDLERS: dict[str, Callable[[Any, str], Any]] = {
    "text_summarize": handle_text_summarize,
}
SANDBOX_HANDLERS: dict[str, Callable[[TaskContext], SandboxSpec]] = {
    "sandbox_exec": prepare_sandbox_exec,
    "agent_exec": prepare_agent_exec,
}


def supported_task_types() -> list[str]:
    return sorted({*IO_HANDLERS, *CPU_HANDLERS, *SANDBOX_HANDLERS})


def _bounded_int(value: Any, name: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number")
    integer = int(value)
    if integer != value or integer < low or integer > high:
        raise ValueError(f"{name} must be an integer in [{low}, {high}]")
    return integer
