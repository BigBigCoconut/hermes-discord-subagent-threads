"""Durable, reconciled snapshots of a Discord child thread.

No deletion is performed here. A successful snapshot proves what was read twice,
not that Discord cannot receive another message immediately afterwards.
"""
from __future__ import annotations

import base64
from contextlib import closing
import hashlib
import json
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path


class ArchiveUncertain(RuntimeError):
    """The complete content could not be established or verified."""


@dataclass(frozen=True)
class ArchiveReceipt:
    thread_id: str
    digest: str
    message_count: int


def _identifier(value):
    if value is None or not str(value).isdigit() or int(value) <= 0:
        raise ArchiveUncertain('missing or invalid Discord identity')
    return str(value)


def _timestamp(value):
    if value is None or value.tzinfo is None or value.utcoffset() is None:
        raise ArchiveUncertain('missing or naive timestamp')
    return value.isoformat()


async def _capture(thread):
    thread_id = _identifier(getattr(thread, 'id', None))
    records = []
    seen = set()
    async for message in thread.history(limit=None, oldest_first=True):
        mid = _identifier(getattr(message, 'id', None))
        if mid in seen or str(getattr(getattr(message, 'channel', None), 'id', '')) != thread_id:
            raise ArchiveUncertain('duplicate or foreign message')
        seen.add(mid)
        # Rich content cannot be represented by the text-and-file format safely.
        if any(getattr(message, field, None) for field in ('embeds', 'stickers', 'components', 'poll', 'reference', 'forwarded_messages')):
            raise ArchiveUncertain('unsupported message content')
        content = getattr(message, 'content', None)
        attachments = getattr(message, 'attachments', None)
        if not isinstance(content, str) or attachments is None:
            raise ArchiveUncertain('message content unavailable')
        files = []
        for attachment in attachments:
            aid = _identifier(getattr(attachment, 'id', None))
            size = getattr(attachment, 'size', None)
            filename = getattr(attachment, 'filename', None)
            if type(size) is not int or size < 0 or not isinstance(filename, str):
                raise ArchiveUncertain('attachment metadata unavailable')
            data = await attachment.read()
            if not isinstance(data, bytes) or len(data) != size:
                raise ArchiveUncertain('attachment truncated')
            files.append({'id': aid, 'filename': filename, 'size': size,
                          'content_type': getattr(attachment, 'content_type', None),
                          'sha256': hashlib.sha256(data).hexdigest(),
                          'data': base64.b64encode(data).decode('ascii')})
        edited = getattr(message, 'edited_at', None)
        records.append({'id': mid, 'author_id': _identifier(getattr(getattr(message, 'author', None), 'id', None)),
                        'created_at': _timestamp(getattr(message, 'created_at', None)),
                        'edited_at': _timestamp(edited) if edited is not None else None,
                        'content': content, 'attachments': files})
    return json.dumps({'version': 1, 'thread_id': thread_id, 'messages': records},
                      ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')


def _open(path):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    os.chmod(path, 0o600)
    conn = sqlite3.connect(path)
    conn.execute('PRAGMA journal_mode=DELETE')
    conn.execute('PRAGMA synchronous=FULL')
    conn.execute('CREATE TABLE IF NOT EXISTS archives (thread_id TEXT PRIMARY KEY, digest TEXT NOT NULL, payload BLOB NOT NULL)')
    return conn


def read_verified_archive(path, thread_id):
    """Read and verify a stored snapshot; raise on missing or corrupt data."""
    if not Path(path).is_file():
        raise ArchiveUncertain('archive missing')
    with sqlite3.connect(path) as conn:
        row = conn.execute('SELECT digest, payload FROM archives WHERE thread_id=?', (_identifier(thread_id),)).fetchone()
    if not row or hashlib.sha256(row[1]).hexdigest() != row[0]:
        raise ArchiveUncertain('archive missing or corrupt')
    try:
        decoded = json.loads(row[1])
        if decoded['thread_id'] != str(thread_id) or decoded['version'] != 1:
            raise ValueError('identity mismatch')
        for message in decoded['messages']:
            for attachment in message['attachments']:
                data = base64.b64decode(attachment['data'], validate=True)
                if len(data) != attachment['size'] or hashlib.sha256(data).hexdigest() != attachment['sha256']:
                    raise ValueError('attachment mismatch')
    except (ValueError, KeyError, TypeError) as exc:
        raise ArchiveUncertain('invalid archive') from exc
    return decoded


async def archive_and_reconcile(thread, path):
    """Persist one complete history, then reread storage and Discord to reconcile.

    Raises on network, storage, unsupported content, and concurrent mutations.
    No receipt is returned unless all three representations agree.
    """
    first = await _capture(thread)
    digest = hashlib.sha256(first).hexdigest()
    thread_id = _identifier(thread.id)
    with closing(_open(path)) as conn:
        with conn:
            conn.execute('INSERT OR REPLACE INTO archives VALUES (?, ?, ?)', (thread_id, digest, first))
    # Persist creation of the database directory entry as well as SQLite's commit.
    directory_fd = os.open(Path(path).parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    stored = read_verified_archive(path, thread_id)
    stored_bytes = json.dumps(stored, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
    if stored_bytes != first:
        raise ArchiveUncertain('stored snapshot changed')
    second = await _capture(thread)
    if first != second:
        raise ArchiveUncertain('thread changed during archive')
    return ArchiveReceipt(thread_id, digest, len(stored['messages']))
