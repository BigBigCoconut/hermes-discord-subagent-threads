"""Conservative child-thread cleanup eligibility and persistent lease primitives.

The scheduler is responsible for coordinating ingress and verifying archives
before deletion; prepare_cleanup itself only archives.
"""
from __future__ import annotations

import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import secrets
import sqlite3

from .adapter_child_thread_archive import archive_and_reconcile


@contextlib.contextmanager
def child_cleanup_reservation(path, binding):
    """Reserve a completed child in ContinuationStore until deletion finishes.

    Exceptions and cancellation release the reservation during stack unwinding.
    """
    from tools.delegate_continuation_store import reserve_child_for_cleanup
    with reserve_child_for_cleanup(path, binding) as acquired:
        yield acquired


@dataclass(frozen=True)
class CleanupResult:
    status: str
    reason: str
    receipt: object = None


@contextlib.contextmanager
def cleanup_lease(path, thread_id):
    """Acquire a persistent, non-expiring lease; a crash requires manual recovery.

    Non-expiring leases prevent an expired holder from racing a later holder.
    The path must be shared by all processes that might attempt cleanup.
    """
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    os.chmod(path, 0o600)
    token = secrets.token_hex(32)
    conn = sqlite3.connect(path, timeout=10)
    acquired = False
    try:
        conn.execute('PRAGMA synchronous=FULL')
        conn.execute('CREATE TABLE IF NOT EXISTS cleanup_leases (thread_id TEXT PRIMARY KEY, token TEXT NOT NULL)')
        try:
            conn.execute('INSERT INTO cleanup_leases VALUES (?, ?)', (str(thread_id), token))
            conn.commit()
            acquired = True
        except sqlite3.IntegrityError:
            conn.rollback()
        yield acquired
    finally:
        try:
            if acquired:
                conn.execute('DELETE FROM cleanup_leases WHERE thread_id=? AND token=?', (str(thread_id), token))
                conn.commit()
        finally:
            conn.close()


def eligibility(binding, thread, *, bot_id, last_activity, now, active, pending, idle_seconds=3600):
    """Return a reason when eligibility is uncertain, or None when checks pass.

    active and pending must be definitive booleans from authoritative sources.
    last_activity must include all user/bot messages and edits, as well as thread
    creation; callers must establish it through a complete authoritative read.
    """
    if not isinstance(binding, dict):
        return 'unregistered thread'
    names = ('thread_id', 'channel_id', 'guild_id', 'owner_id', 'creator_bot_id', 'child_session_id')
    if any(not str(binding.get(k) or '').isdigit() or int(binding[k]) <= 0 for k in names[:-1]) or not binding.get('child_session_id'):
        return 'incomplete binding or creator identity'
    if (str(getattr(thread, 'id', '')) != binding['thread_id']
            or str(getattr(thread, 'parent_id', '')) != binding['channel_id']
            or str(getattr(getattr(thread, 'guild', None), 'id', '')) != binding['guild_id']
            or str(getattr(thread, 'owner_id', '')) != binding['creator_bot_id']
            or str(bot_id) != binding['creator_bot_id']
            or getattr(getattr(thread, 'type', None), 'name', None) != 'private_thread'):
        return 'thread identity mismatch'
    if active is not False or pending is not False:
        return 'active or pending state is unsafe or unknown'
    if (not isinstance(now, datetime) or not isinstance(last_activity, datetime)
            or now.tzinfo is None or last_activity.tzinfo is None
            or now.utcoffset() is None or last_activity.utcoffset() is None
            or type(idle_seconds) not in (int, float) or not 0 < idle_seconds < float('inf')):
        return 'invalid activity timestamp or interval'
    if last_activity > now or now - last_activity < timedelta(seconds=idle_seconds):
        return 'thread is not idle'
    return None


async def prepare_cleanup(binding, thread, *, bot_id, last_activity, active, pending,
                          archive_path, lease_path, now=None, idle_seconds=3600):
    """Archive an eligible thread under a cross-process lease; never delete it.

    Callers must obtain authoritative live thread, activity, and child state.
    Exceptions from Discord and storage propagate; no deletion follows failures.
    """
    now = datetime.now(UTC) if now is None else now
    reason = eligibility(binding, thread, bot_id=bot_id, last_activity=last_activity,
                         now=now, active=active, pending=pending, idle_seconds=idle_seconds)
    if reason:
        return CleanupResult('skipped', reason)
    with cleanup_lease(lease_path, binding['thread_id']) as acquired:
        if not acquired:
            return CleanupResult('skipped', 'cleanup lease held')
        receipt = await archive_and_reconcile(thread, archive_path)
        return CleanupResult('archived', 'deletion disabled: no ingress and child-state barrier', receipt)
