"""Exact OpenViking session identity and digest helpers matching DeerFlow origin/main.

Mirrors backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py
so Python 2.x and TypeScript pi-durable Bot Units produce byte-for-byte identical IDs.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

_SAFE_PEER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
GENERATED_PEER_PREFIX = "df-agent-"
_SESSION_NAMESPACE = "deerflow-openviking-adapter-v1"
_TENANT_SESSION_NAMESPACE = "deerflow-openviking-adapter-v2"
_DEFAULT_AGENT_SCOPE = "__default__"


def is_safe_peer_id(value: str) -> bool:
    """Return whether *value* matches OpenViking's safe peer ID grammar."""
    return _SAFE_PEER_RE.fullmatch(value) is not None


def canonical_peer_id(
    agent_name: str | None,
    default_peer_id: str = "deerflow",
) -> str:
    """Map DeerFlow's case-insensitive agent names to disjoint peer IDs."""
    if agent_name is None:
        return default_peer_id

    value = str(agent_name).strip().lower()
    if not value or value == _DEFAULT_AGENT_SCOPE:
        raise ValueError(f"Invalid OpenViking peer scope: {agent_name!r}")
    if (
        is_safe_peer_id(value)
        and value != default_peer_id
        and not value.startswith(GENERATED_PEER_PREFIX)
    ):
        return value

    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
    return f"{GENERATED_PEER_PREFIX}{digest}"


def session_id(
    owner_user_id: str,
    peer_id: str,
    thread_id: str,
    *,
    tenant_id: str | None = None,
) -> str:
    """Derive one stable OpenViking session ID (`df_<48-hex>`) for one thread."""
    if tenant_id is None:
        raw = f"{_SESSION_NAMESPACE}\x00{owner_user_id}\x00{peer_id}\x00{thread_id}"
    else:
        raw = f"{_TENANT_SESSION_NAMESPACE}\x00{tenant_id}\x00{owner_user_id}\x00{peer_id}\x00{thread_id}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"df_{digest[:48]}"


def _message_value(message: Any, key: str, default: Any) -> Any:
    if isinstance(message, Mapping):
        return message.get(key, default)
    return getattr(message, key, default)


def message_signature(message: Any) -> str:
    """Hash stable message semantics without retaining transcript content."""
    additional_kwargs = _message_value(message, "additional_kwargs", {})
    if not isinstance(additional_kwargs, Mapping):
        additional_kwargs = {}
    tool_calls = _message_value(message, "tool_calls", None)
    if not tool_calls:
        tool_calls = additional_kwargs.get("tool_calls") or []

    value = {
        "id": _message_value(message, "id", None),
        "role": _message_value(message, "type", None) or _message_value(message, "role", None),
        "content": _message_value(message, "content", ""),
        "tool_calls": tool_calls,
        "tool_call_id": _message_value(message, "tool_call_id", None) or _message_value(message, "tool_id", None),
        "tool_name": _message_value(message, "name", None) or _message_value(message, "tool_name", None),
        "tool_status": _message_value(message, "status", None) or _message_value(message, "tool_status", None),
    }
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def sequence_digest(signatures: list[str]) -> str:
    """Length-prefixed SHA-256 over ordered message signatures (matches session.py)."""
    digest = hashlib.sha256()
    for signature in signatures:
        encoded = signature.encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()
