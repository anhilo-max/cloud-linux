"""Example AI / CPU / command handlers.

There are three execution contracts, matching the three workers in worker_node.py:

* ``IO_HANDLERS``      — async ``(TaskContext) -> JSON value``; runs on the event loop.
* ``CPU_HANDLERS``     — sync ``(payload, task_id) -> JSON value``; runs in ProcessPoolExecutor.
* ``SANDBOX_HANDLERS`` — sync ``(TaskContext) -> SandboxSpec``; the command runs as a separate
  process group inside a ProcessPoolExecutor worker.

Every return value must be JSON serialisable. The worker uploads it to object storage and puts
only the resulting ``result_url`` in the callback.
"""

from __future__ import annotations

import os
import re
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

    No inference library or GPU is required on this node; this is the cheap I/O path.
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


# Pipelines are cached per worker process. A ProcessPoolExecutor slot is recycled on timeout.
_GPU_PIPELINES: dict[tuple[str, str], Any] = {}


def handle_gpu_infer(payload: Any, task_id: str) -> Any:
    """Optional real GPU text-generation example.

    Install the optional packages first:
        pip install torch transformers accelerate
    (Use the CUDA wheel matching the node's driver; see requirements-ai.txt.)

    Payload: {"prompt": "...", "model": "...", "max_new_tokens": 128}.
    A missing ``model`` can be supplied through GPU_INFER_DEFAULT_MODEL. If no CUDA device is
    available the handler still runs on CPU, unless payload.require_cuda is true.
    """
    if not isinstance(payload, dict):
        raise ValueError("gpu_infer payload must be a JSON object")
    prompt = require_nonempty_string(payload.get("prompt"), "prompt", max_length=100_000)
    model = payload.get("model") or os.environ.get("GPU_INFER_DEFAULT_MODEL")
    if not isinstance(model, str) or not model:
        raise ValueError("payload.model (or GPU_INFER_DEFAULT_MODEL) is required")
    max_new_tokens = _bounded_int(payload.get("max_new_tokens", 128), "max_new_tokens", 1, 2048)

    try:
        import torch
        from transformers import pipeline
    except ImportError as exc:  # pragma: no cover - depends on optional GPU packages
        raise RuntimeError("install optional GPU dependencies: pip install -r requirements-ai.txt") from exc

    use_cuda = bool(torch.cuda.is_available())
    if not use_cuda and bool(payload.get("require_cuda", False)):
        raise RuntimeError("require_cuda=true but CUDA is not available in this process")
    device = 0 if use_cuda else -1
    key = (model, "cuda" if use_cuda else "cpu")
    generator = _GPU_PIPELINES.get(key)
    if generator is None:
        generator = pipeline("text-generation", model=model, device=device)
        _GPU_PIPELINES[key] = generator
    outputs = generator(prompt, max_new_tokens=max_new_tokens, do_sample=False, return_full_text=False)
    return {
        "model": model,
        "device": key[1],
        "output": outputs[0]["generated_text"],
        "task_id": task_id,
    }


# ---------------------------------------------------------------------------
# Command-line sandbox preparation (execution itself lives in worker_node.py)
# ---------------------------------------------------------------------------


def prepare_sandbox_exec(ctx: TaskContext) -> SandboxSpec:
    """Turn a JSON payload into a sandbox command specification.

    Payload: {"argv": ["python3", "-c", "print('hi')"], "timeout_seconds": 2,
              "env": {"NAME": "value"}}.

    The worker applies the hard timeout, resource limits and allowed-command policy. This is
    process-level isolation, NOT a security boundary for hostile tenants (use a container or
    microVM runtime for that).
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
# Registries consumed by worker_node.py
# ---------------------------------------------------------------------------

IO_HANDLERS: dict[str, Callable[[TaskContext], Awaitable[Any]]] = {
    "echo": handle_echo,
    "llm_remote": handle_remote_llm,
}
CPU_HANDLERS: dict[str, Callable[[Any, str], Any]] = {
    "text_summarize": handle_text_summarize,
    "gpu_infer": handle_gpu_infer,
}
SANDBOX_HANDLERS: dict[str, Callable[[TaskContext], SandboxSpec]] = {
    "sandbox_exec": prepare_sandbox_exec,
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
