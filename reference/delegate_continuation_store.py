"""Durable child identity and exclusive continuation/cleanup claims.

The caller supplies a profile-specific database path and independently re-resolved
identity and exact tool names. Unknown or abandoned owners remain locked until a
safe recovery protocol exists.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

_FIELDS = frozenset({"version", "owner_session_id", "child_session_id", "subagent_id",
                     "profile", "provider", "model", "endpoint_digest", "tools"})


def _validated(snapshot: dict[str, Any]) -> str:
    if not isinstance(snapshot, dict) or set(snapshot) != _FIELDS or type(snapshot["version"]) is not int or snapshot["version"] != 1:
        raise ValueError("invalid continuation snapshot schema")
    for field in _FIELDS - {"version", "tools", "endpoint_digest"}:
        if not isinstance(snapshot[field], str) or not snapshot[field].strip():
            raise ValueError(f"invalid {field}")
    digest = snapshot["endpoint_digest"]
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise ValueError("invalid endpoint digest")
    tools = snapshot["tools"]
    if not isinstance(tools, list) or any(not isinstance(t, str) or not t.strip() for t in tools) or len(set(tools)) != len(tools):
        raise ValueError("invalid exact tools")
    return json.dumps({**snapshot, "tools": sorted(tools)}, sort_keys=True, separators=(",", ":"))


class ContinuationStore:
    """Explicit store; each state transition is a token-guarded SQLite write."""

    def __init__(self, path: str | Path):
        self.path = str(path)
        with closing(self._connect()) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS child_continuations ("
                       "subagent_id TEXT PRIMARY KEY, snapshot TEXT NOT NULL, "
                       "state TEXT NOT NULL, token TEXT UNIQUE)")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=10)

    def register(self, snapshot: dict[str, Any]) -> str:
        encoded = _validated(snapshot)
        token = secrets.token_urlsafe(32)
        with closing(self._connect()) as db, db:
            db.execute("INSERT INTO child_continuations VALUES (?, ?, 'running', ?)",
                       (snapshot["subagent_id"], encoded, token))
        return token

    def claim(self, authority: dict[str, Any]) -> dict[str, Any] | None:
        encoded = _validated(authority)
        token = secrets.token_urlsafe(32)
        with closing(self._connect()) as db, db:
            result = db.execute("UPDATE child_continuations SET state='claimed', token=? "
                                "WHERE subagent_id=? AND state='ready' AND snapshot=?",
                                (token, authority["subagent_id"], encoded))
            if result.rowcount != 1:
                return None
        return {"snapshot": json.loads(encoded), "token": token}

    def _transition(self, token: str, previous: str, next_state: str, *, clear: bool) -> bool:
        if not isinstance(token, str) or not token:
            return False
        with closing(self._connect()) as db, db:
            result = db.execute("UPDATE child_continuations SET state=?, token=? "
                                "WHERE token=? AND state=?",
                                (next_state, None if clear else token, token, previous))
            return result.rowcount == 1

    def start(self, token: str) -> bool:
        return self._transition(token, "claimed", "running", clear=False)

    def release(self, token: str) -> bool:
        return self._transition(token, "claimed", "ready", clear=True)

    def finish(self, token: str) -> bool:
        return self._transition(token, "running", "ready", clear=True)


def endpoint_digest_for(base_url: Any) -> str:
    """SHA-256 hex digest of the canonicalized route base_url."""
    from hermes_cli.route_identity import normalize_route_base_url
    normalized = normalize_route_base_url(base_url)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def continuation_db_path_for(parent_agent: Any = None, *, hermes_home: str | Path | None = None) -> Path | None:
    """Resolve the profile-scoped state.db path for continuation storage."""
    if parent_agent is not None:
        db = getattr(parent_agent, "_session_db", None)
        db_path = getattr(db, "db_path", None) if db is not None else None
        if db_path is not None:
            return Path(db_path).resolve()
    if hermes_home is not None:
        return (Path(hermes_home) / "state.db").resolve()
    from hermes_constants import get_hermes_home
    return (get_hermes_home() / "state.db").resolve()


def profile_name_for_db_path(db_path: str | Path | None) -> str:
    """Resolve the canonical profile name for a state.db path or active HERMES_HOME."""
    from hermes_cli.profiles import _PROFILE_ID_RE, _get_default_hermes_home, _get_profiles_root, get_active_profile_name
    if db_path is None:
        return get_active_profile_name()
    try:
        home = Path(db_path).resolve().parent
        if home == _get_default_hermes_home().resolve():
            return "default"
        parts = home.relative_to(_get_profiles_root().resolve()).parts
        if len(parts) == 1 and _PROFILE_ID_RE.match(parts[0]):
            return parts[0]
        return home.name or "custom"
    except Exception:
        return get_active_profile_name()


def build_child_continuation_snapshot(
    child: Any, parent_agent: Any, subagent_id: Optional[str], *, db_path: str | Path | None = None,
) -> dict[str, Any] | None:
    """Build a version-1 continuation snapshot for a top-level delegated child, or None when ineligible."""
    if not isinstance(subagent_id, str) or not subagent_id.strip():
        return None
    if getattr(child, "_parent_subagent_id", None) or getattr(child, "_delegate_depth", 1) != 1:
        return None
    owner_sid = str(getattr(child, "_parent_session_id", "") or getattr(parent_agent, "session_id", "") or "").strip()
    child_sid = str(getattr(child, "session_id", "") or "").strip()
    provider = str(getattr(child, "provider", "") or "").strip()
    model = str(getattr(child, "model", "") or "").strip()
    raw_tools = getattr(child, "valid_tool_names", None)
    if not raw_tools and getattr(child, "tools", None):
        raw_tools = [
            t["function"]["name"] for t in child.tools
            if isinstance(t, dict) and isinstance(t.get("function"), dict) and t["function"].get("name")
        ]
    tools = sorted({str(t).strip() for t in (raw_tools or ()) if str(t).strip()})
    if not all((owner_sid, child_sid, provider, model)) or not tools:
        return None
    resolved_db = continuation_db_path_for(parent_agent) if db_path is None else Path(db_path).resolve()
    profile = profile_name_for_db_path(resolved_db)
    base_url = getattr(child, "base_url", None) or ""
    snapshot = {
        "version": 1,
        "owner_session_id": owner_sid,
        "child_session_id": child_sid,
        "subagent_id": subagent_id.strip(),
        "profile": profile,
        "provider": provider,
        "model": model,
        "endpoint_digest": endpoint_digest_for(base_url),
        "tools": tools,
    }
    _validated(snapshot)
    return snapshot


def register_child_continuation(child: Any, parent_agent: Any, subagent_id: Optional[str]) -> Optional[str]:
    """Register a top-level child in ContinuationStore when persistence is enabled; return the run token."""
    try:
        db_path = continuation_db_path_for(parent_agent)
        if db_path is None or getattr(parent_agent, "_session_db", None) is None:
            return None
        snapshot = build_child_continuation_snapshot(child, parent_agent, subagent_id, db_path=db_path)
        if snapshot is None:
            return None
        store = ContinuationStore(db_path)
        token = store.register(snapshot)
        child._continuation_db_path = str(db_path)
        child._continuation_token = token
        return token
    except Exception:
        return None


def finish_child_continuation(child: Any, *, close_deferred: bool = False) -> bool:
    """Transition the child's continuation row from 'running' to 'ready' once the run has settled."""
    if close_deferred:
        return False
    token = getattr(child, "_continuation_token", None)
    db_path = getattr(child, "_continuation_db_path", None)
    if not isinstance(token, str) or not token or not isinstance(db_path, (str, Path)) or not db_path:
        return False
    try:
        child._continuation_token = None
        return ContinuationStore(db_path).finish(token)
    except Exception:
        return False


def check_child_quiescence(db_path: str | Path, binding: dict[str, Any]) -> tuple[bool, Optional[bool]]:
    """Return ``(active, pending)`` for a Discord child binding against the live registry and ContinuationStore.

    ``active`` is True when the subagent is in ``_active_subagents``.
    ``pending`` is False ONLY when a matching ``ready`` row exists in ``child_continuations`` for
    this exact ``subagent_id``, ``child_session_id``, and ``owner_session_id`` with ``token IS NULL``.
    Returns ``(active, None)`` when state is unknown/mismatched, or ``(active, True)`` when claimed/running.
    """
    from tools.delegate_tool_registry import _active_subagents, _active_subagents_lock
    sid = binding.get("subagent_id")
    child_sid = binding.get("child_session_id")
    owner_sid = binding.get("session_id") or (binding.get("route") or {}).get("session_id")
    with _active_subagents_lock:
        active = bool(sid and sid in _active_subagents)
    path = Path(db_path)
    if not all((isinstance(sid, str) and sid, isinstance(child_sid, str) and child_sid,
                isinstance(owner_sid, str) and owner_sid)) or not path.is_file():
        return active, None
    try:
        with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=10)) as conn:
            row = conn.execute(
                "SELECT snapshot, state, token FROM child_continuations WHERE subagent_id=?",
                (sid,),
            ).fetchone()
    except Exception:
        return active, None
    if not row:
        return active, None
    try:
        snap = json.loads(row[0])
    except Exception:
        return active, None
    if (not isinstance(snap, dict)
            or snap.get("subagent_id") != sid
            or snap.get("child_session_id") != child_sid
            or snap.get("owner_session_id") != owner_sid):
        return active, None
    state, token = row[1], row[2]
    pending = (state != "ready" or token is not None)
    return active, pending


@contextmanager
def reserve_child_for_cleanup(db_path: str | Path, binding: dict[str, Any]):
    """Atomically claim a ready child row in ``child_continuations`` during Discord idle deletion.

    Holds ``_active_subagents_lock`` while transitioning ``state='ready' -> 'claimed'`` so no
    in-process or cross-process continuation can start while the thread is being deleted.
    Always releases the claim back to ``'ready'`` on exit so the durable child transcript remains
    usable even after its temporary Discord thread is removed.
    """
    from tools.delegate_tool_registry import _active_subagents, _active_subagents_lock
    sid = binding.get("subagent_id")
    child_sid = binding.get("child_session_id")
    owner_sid = binding.get("session_id") or (binding.get("route") or {}).get("session_id")
    path = Path(db_path)
    if not all((isinstance(sid, str) and sid, isinstance(child_sid, str) and child_sid,
                isinstance(owner_sid, str) and owner_sid)) or not path.is_file():
        yield False
        return
    token = secrets.token_urlsafe(32)
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=rw", uri=True, timeout=10)
    acquired = False
    try:
        with _active_subagents_lock:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT snapshot, state, token FROM child_continuations WHERE subagent_id=?",
                (sid,),
            ).fetchone()
            if row and sid not in _active_subagents and row[1] == "ready" and row[2] is None:
                try:
                    snap = json.loads(row[0])
                except Exception:
                    snap = None
                if (isinstance(snap, dict)
                        and snap.get("subagent_id") == sid
                        and snap.get("child_session_id") == child_sid
                        and snap.get("owner_session_id") == owner_sid):
                    cur = conn.execute(
                        "UPDATE child_continuations SET state='claimed', token=? "
                        "WHERE subagent_id=? AND state='ready' AND token IS NULL AND snapshot=?",
                        (token, sid, row[0]),
                    )
                    acquired = (cur.rowcount == 1)
            conn.commit()
        yield acquired
    finally:
        try:
            if acquired:
                conn.execute(
                    "UPDATE child_continuations SET state='ready', token=NULL "
                    "WHERE subagent_id=? AND state='claimed' AND token=?",
                    (sid, token),
                )
                conn.commit()
        finally:
            conn.close()


def _get_ai_agent_cls() -> Any:
    from run_agent import AIAgent
    return AIAgent


def continue_claimed_subagent(
    subagent_id: str,
    message: str,
    parent_agent: Any,
    *,
    expected_child_session_id: str,
    expected_owner_session_id: Optional[str] = None,
    toolsets: Optional[List[str]] = None,
) -> dict[str, Any]:
    """Re-resolve authority from the parent agent, claim the child in ContinuationStore, and run one follow-up turn."""
    from agent.delegation_context import delegated_child_context
    from tools.delegate_tool import (
        DEFAULT_MAX_ITERATIONS,
        _apply_child_cache_ttl,
        _apply_child_compression_cap,
        _attach_child,
        _load_config,
        _open_child_session_db,
        _resolve_child_credential_pool,
        _resolve_child_runtime,
        _resolve_child_toolsets,
        _resolve_delegation_credentials,
        _run_single_child,
    )
    AIAgent: Any = _get_ai_agent_cls()
    from tools.delegate_tool_progress import _build_child_progress_callback, _quiet, _safe_progress
    from tools.delegate_tool_results import _CHILD_CONSTRUCTION_LOCK, _finalize_child_results
    import model_tools
    import weakref

    text = (message or "").strip()
    if not text:
        return {"error": "Follow-up message cannot be empty."}
    if parent_agent is None:
        return {"error": "Continuation requires a parent agent context."}
    owner_sid = str(expected_owner_session_id or getattr(parent_agent, "session_id", "") or "").strip()
    child_sid = str(expected_child_session_id or "").strip()
    sid = str(subagent_id or "").strip()
    if not all((sid, child_sid, owner_sid)):
        return {"error": "Missing subagent continuation identity."}

    db_path = continuation_db_path_for(parent_agent)
    if db_path is None or not db_path.is_file():
        return {"error": "Subagent continuation store is unavailable."}

    # Independently re-resolve delegation credentials, runtime, and exact tool names from parent_agent.
    delegation_cfg = _load_config()
    default_max_iter = delegation_cfg.get("max_iterations", DEFAULT_MAX_ITERATIONS)
    try:
        creds = _resolve_delegation_credentials(delegation_cfg, parent_agent)
    except Exception as exc:
        return {"error": str(exc)}

    child_toolsets, child_disabled_toolsets = _resolve_child_toolsets(parent_agent, toolsets, "leaf")
    parent_api_key = getattr(parent_agent, "api_key", None)
    if (not parent_api_key) and hasattr(parent_agent, "_client_kwargs"):
        parent_api_key = parent_agent._client_kwargs.get("api_key")

    rt = _resolve_child_runtime(
        parent_agent,
        delegation_cfg,
        parent_api_key,
        model=creds.get("model"),
        override_provider=creds.get("provider"),
        override_base_url=creds.get("base_url"),
        override_api_key=creds.get("api_key"),
        override_api_mode=creds.get("api_mode"),
        override_acp_command=creds.get("command"),
        override_acp_args=creds.get("args"),
        routing_cfg=delegation_cfg,
    )
    if creds.get("request_overrides") is not None:
        request_overrides = dict(creds["request_overrides"])
    else:
        request_overrides = {} if creds.get("provider") else dict(getattr(parent_agent, "request_overrides", {}) or {})

    child_session_db = _open_child_session_db(parent_agent)
    if child_session_db is None:
        return {"error": "Child session database is unavailable."}

    # Verify the stored child session row and load its persisted conversation history and system prompt.
    try:
        session_row = child_session_db.get_session(child_sid)
        if not isinstance(session_row, dict) or session_row.get("parent_session_id") != owner_sid:
            from hermes_state_registry import release_or_close
            release_or_close(child_session_db)
            return {"error": "Subagent session lineage mismatch."}
        history = child_session_db.get_messages_as_conversation(child_sid)
        stored_prompt = session_row.get("system_prompt")
    except Exception:
        with _quiet(None):
            from hermes_state_registry import release_or_close
            release_or_close(child_session_db)
        return {"error": "Could not load subagent session history."}

    child_session_ref: Dict[str, Any] = {"session_id": child_sid}
    child_progress_cb = _build_child_progress_callback(
        0, text, parent_agent, 1, subagent_id=sid, parent_id=None,
        depth=0, model=rt.get("model"), toolsets=child_toolsets, session_ref=child_session_ref,
    )

    with _CHILD_CONSTRUCTION_LOCK:
        parent_tool_names = list(model_tools._last_resolved_tool_names)
        try:
            with delegated_child_context():
                try:
                    child = AIAgent(
                        **rt,
                        max_iterations=default_max_iter,
                        prefill_messages=getattr(parent_agent, "prefill_messages", None),
                        enabled_toolsets=child_toolsets,
                        disabled_toolsets=child_disabled_toolsets,
                        quiet_mode=True,
                        ephemeral_system_prompt=stored_prompt or None,
                        log_prefix="[subagent-0]",
                        platform="subagent",
                        side_agent=True,
                        skip_context_files=True,
                        skip_memory=True,
                        clarify_callback=None,
                        thinking_callback=(
                            (lambda t_text: _safe_progress(child_progress_cb, "_thinking", t_text) if t_text else None)
                            if child_progress_cb else None
                        ),
                        session_id=child_sid,
                        session_db=child_session_db,
                        parent_session_id=owner_sid,
                        request_overrides=request_overrides,
                        tool_progress_callback=child_progress_cb,
                        iteration_budget=None,
                    )
                except BaseException:
                    with _quiet(None):
                        from hermes_state_registry import release_or_close
                        release_or_close(child_session_db)
                    raise
        finally:
            model_tools._last_resolved_tool_names = parent_tool_names

    child._delegate_saved_tool_names = parent_tool_names
    child._print_fn = getattr(parent_agent, "_print_fn", None)
    _apply_child_cache_ttl(child)
    child._owns_session_db = True
    child._progress_identity_ref = child_session_ref
    child._delegate_depth, child._delegate_role = 1, "leaf"
    child._subagent_id, child._parent_subagent_id = sid, None
    _apply_child_compression_cap(child, delegation_cfg)
    try:
        child._delegate_parent_ref = weakref.ref(parent_agent)
    except TypeError:
        child._delegate_parent_ref = None
    if stored_prompt:
        child._cached_system_prompt = stored_prompt
    child._continuation_history = list(history or [])

    child_pool = _resolve_child_credential_pool(
        rt["provider"], parent_agent, rt["base_url"], effective_requested_provider=rt.get("requested_provider"),
    )
    if child_pool is not None:
        child._credential_pool = child_pool

    # Re-resolved authority must byte-match the registered snapshot in ContinuationStore.
    authority = build_child_continuation_snapshot(child, parent_agent, sid, db_path=db_path)
    if authority is None:
        with _quiet(None):
            child.close()
        return {"error": "Could not resolve subagent continuation authority."}

    store = ContinuationStore(db_path)
    claimed = store.claim(authority)
    if claimed is None:
        with _quiet(None):
            child.close()
        return {"error": "This subagent cannot be continued (busy, missing, or authority changed)."}

    token = claimed["token"]
    if not store.start(token):
        store.release(token)
        with _quiet(None):
            child.close()
        return {"error": "Could not start subagent continuation."}

    child._continuation_db_path = str(db_path)
    child._continuation_token = token
    with _quiet(None):
        child_session_db.reopen_session(child_sid)

    _attach_child(parent_agent, child)
    overall_start = time.monotonic()
    try:
        entry = _run_single_child(0, text, child=child, parent_agent=parent_agent)
        task = {"goal": text}
        _finalize_child_results([entry], [task], [(0, task, child)], parent_agent)
        return {
            "results": [entry],
            "total_duration_seconds": round(time.monotonic() - overall_start, 2),
        }
    finally:
        if isinstance(getattr(child, "_continuation_token", None), str) and child._continuation_token:
            finish_child_continuation(child, close_deferred=False)
