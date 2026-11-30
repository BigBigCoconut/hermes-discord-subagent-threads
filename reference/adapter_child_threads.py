"""Discord private threads for delegated children: live progress, steering, continuation, archive & idle cleanup."""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
import weakref
from typing import Any

from gateway.config import Platform
from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)
_ingress_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[Path, str], asyncio.Lock]] = weakref.WeakKeyDictionary()
_spawn_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[Path, asyncio.Lock]] = weakref.WeakKeyDictionary()


def _ingress_lock(path: Path, thread_id: Any) -> asyncio.Lock:
    locks = _ingress_locks.setdefault(asyncio.get_running_loop(), {})
    return locks.setdefault((path.resolve(), str(thread_id)), asyncio.Lock())


def _same_home(first: Path, second: Path) -> bool:
    return first.resolve() == second.resolve()


def _format_subagent_thread_name(subagent_id: str, title: str | None = None, goal: str | None = None) -> str:
    clean_title = ' '.join((title or '').strip().split())
    if clean_title:
        if len(clean_title) > 24:
            clean_title = clean_title[:21].rstrip() + '...'
        return f'{clean_title} · {subagent_id}'

    raw = ' '.join((goal or '').strip().split())
    if not raw:
        return f'Subagent {subagent_id}'
    for sep in ('。', '！', '？', '；', '. ', '! ', '? ', '; '):
        if sep in raw:
            first = raw.split(sep, 1)[0].strip()
            if first:
                raw = first
                break
    for comma in ('，', ', '):
        if comma in raw:
            head = raw.split(comma, 1)[0].strip()
            if len(head) >= 6:
                raw = head
                break
    for prefix in ('请帮我', '帮我', '请你', '请'):
        if raw.startswith(prefix) and len(raw) > len(prefix) + 4:
            raw = raw[len(prefix):].strip()
            break
    if len(raw) > 20:
        raw = raw[:17].rstrip() + '...'
    return f'{raw} · {subagent_id}'


def _child_quiescence(db_path: Path, binding: dict[str, Any]) -> tuple[bool, bool | None]:
    from tools.delegate_continuation_store import check_child_quiescence
    return check_child_quiescence(db_path, binding)


def _store_child_binding(path: Path, thread_id: Any, binding: dict[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    os.chmod(path, 0o600)
    with sqlite3.connect(path) as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS bindings (thread_id TEXT PRIMARY KEY, binding TEXT NOT NULL)')
        conn.execute('INSERT OR REPLACE INTO bindings VALUES (?, ?)', (str(thread_id), json.dumps(binding)))


def _remove_child_binding(path: Path, thread_id: Any, binding: dict[str, Any]) -> None:
    if not path.is_file():
        return
    with sqlite3.connect(path) as conn:
        conn.execute('DELETE FROM bindings WHERE thread_id=? AND binding=?', (str(thread_id), json.dumps(binding)))


def _normalize_binding(binding: dict[str, Any]) -> dict[str, Any]:
    """Normalize both legacy flat bindings and route-nested bindings."""
    out = dict(binding)
    route = out.get('route')
    if not isinstance(route, dict):
        route = {}
    session_key = str(out.get('session_key') or route.get('session_key') or '')
    session_id = str(out.get('session_id') or route.get('session_id') or '')
    if session_key:
        out['session_key'] = session_key
        route['session_key'] = session_key
    if session_id:
        out['session_id'] = session_id
        route['session_id'] = session_id
    out['route'] = route
    if 'toolsets' not in out or not isinstance(out['toolsets'], list):
        out['toolsets'] = []
    return out


class DiscordChildThreadsMixin:
    _child_archive_task: Any = None
    _client: Any
    _dedup: Any
    _discord_recovery_store: Any
    _is_allowed_user: Any
    _is_sender_authorized: Any
    config: Any
    gateway_runner: Any
    send: Any

    def _child_thread_db(self) -> Path:
        return self._discord_recovery_store._hermes_home / 'gateway' / 'discord_child_threads.db'

    def _child_thread_binding(self, thread_id: Any) -> dict[str, Any] | None:
        path = self._child_thread_db()
        if not path.exists():
            return None
        with sqlite3.connect(path) as conn:
            row = conn.execute('SELECT binding FROM bindings WHERE thread_id=?', (str(thread_id),)).fetchone()
        return _normalize_binding(json.loads(row[0])) if row else None

    def _child_store(self, binding: dict[str, Any]) -> None:
        normalized = _normalize_binding(binding)
        _store_child_binding(self._child_thread_db(), normalized['thread_id'], normalized)

    def _is_child_owner_authorized(self, user_id: str, author: Any = None, *, guild: Any = None, channel_ids: set[str] | None = None) -> bool:
        """Check whether the child owner is authorized via sender callback or Discord allowlist."""
        primary_channel = next(iter(channel_ids), None) if channel_ids else None
        verdict = self._is_sender_authorized(str(user_id), 'group', primary_channel)
        if verdict is True:
            return True
        if verdict is False:
            return False
        return bool(self._is_allowed_user(str(user_id), author, guild=guild, is_dm=False, channel_ids=channel_ids))

    def _ensure_child_archive_task(self) -> None:
        if self.config.extra.get('subagent_threads') is not True:
            return
        task = getattr(self, '_child_archive_task', None)
        if task is None or task.done():
            self._child_archive_task = asyncio.create_task(self._child_archive_loop())

    async def _cancel_child_archive_task(self) -> None:
        task = getattr(self, '_child_archive_task', None)
        self._child_archive_task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _child_archive_loop(self) -> None:
        while True:
            try:
                await self._archive_registered_child_threads()
            except Exception:
                logger.exception('Discord child archive scan failed')
            await asyncio.sleep(300)

    async def _archive_registered_child_threads(self) -> None:
        """Archive and conservatively delete idle registered children.

        A durable reservation in ContinuationStore excludes continuations during deletion.
        """
        import hashlib
        from .adapter_child_thread_archive import _capture, archive_and_reconcile, read_verified_archive
        from .adapter_child_thread_cleanup import child_cleanup_reservation, cleanup_lease, eligibility

        if self.config.extra.get('subagent_threads') is not True:
            return
        path = self._child_thread_db()
        if not path.exists() or not self._client:
            return
        with sqlite3.connect(path) as conn:
            rows = conn.execute('SELECT thread_id, binding FROM bindings').fetchall()
        bot_id = str(getattr(getattr(self._client, 'user', None), 'id', '') or '')
        interval = self.config.extra.get('subagent_thread_idle_seconds', 3600)
        archive_path = path.parent / 'discord_child_archives.db'
        state_db_path = path.parent.parent / 'state.db'
        for thread_id, raw in rows:
            if self.config.extra.get('subagent_threads') is not True:
                return
            try:
                raw_binding = json.loads(raw)
                if not isinstance(raw_binding, dict) or raw_binding.get('thread_id') != thread_id:
                    continue
                binding = _normalize_binding(raw_binding)
                async with _ingress_lock(path, thread_id):
                    with cleanup_lease(path.parent / 'discord_child_cleanup_leases.db', thread_id) as acquired:
                        if not acquired or self._child_thread_binding(thread_id) != binding:
                            continue
                        thread = await self._client.fetch_channel(int(thread_id))
                        # Preserve the scheduler's archive-only behavior for registered
                        # threads whose deletion eligibility cannot be established.
                        if eligibility(binding, thread, bot_id=bot_id,
                                       last_activity=datetime(2000, 1, 1, tzinfo=UTC),
                                       now=datetime.now(UTC), active=False, pending=False):
                            continue
                        receipt = await archive_and_reconcile(thread, archive_path)
                        snapshot = await _capture(thread)
                        content = json.loads(snapshot)
                        activity = [thread.created_at]
                        for message in content['messages']:
                            activity.append(datetime.fromisoformat(message['created_at']))
                            if message['edited_at']:
                                activity.append(datetime.fromisoformat(message['edited_at']))
                        active, pending = _child_quiescence(state_db_path, binding)
                        if eligibility(binding, thread, bot_id=bot_id, last_activity=max(activity),
                                       now=datetime.now(UTC), active=active, pending=pending,
                                       idle_seconds=interval):
                            continue
                        archived = read_verified_archive(archive_path, thread_id)
                        archive_bytes = json.dumps(archived, ensure_ascii=False, sort_keys=True,
                                                   separators=(',', ':')).encode('utf-8')
                        if (receipt.thread_id != thread_id or receipt.digest != hashlib.sha256(snapshot).hexdigest()
                                or receipt.digest != hashlib.sha256(archive_bytes).hexdigest()
                                or receipt.message_count != len(archived['messages'])):
                            continue
                        thread = await self._client.fetch_channel(int(thread_id))
                        final_snapshot = await _capture(thread)
                        active, pending = _child_quiescence(state_db_path, binding)
                        if (final_snapshot != snapshot or thread.created_at != activity[0]
                                or self._child_thread_binding(thread_id) != binding
                                or eligibility(binding, thread, bot_id=bot_id, last_activity=max(activity),
                                               now=datetime.now(UTC), active=active, pending=pending,
                                               idle_seconds=interval)):
                            continue
                        with child_cleanup_reservation(state_db_path, binding) as reserved:
                            if (not reserved or self.config.extra.get('subagent_threads') is not True
                                    or self._child_thread_binding(thread_id) != binding):
                                continue
                            await thread.delete()
                            with sqlite3.connect(path) as conn:
                                conn.execute('DELETE FROM bindings WHERE thread_id=? AND binding=?', (thread_id, raw))
            except Exception:
                logger.exception('Discord child cleanup failed for thread %s', thread_id)

    async def create_subagent_thread(self, channel, owner, subagent_id, route, toolsets, *, child_session_id=None, title=None, goal=None):
        """Create a private thread and persist its owner and parent before accepting messages."""
        if self.config.extra.get('subagent_threads') is not True:
            return None
        if not all((getattr(channel, 'id', None), getattr(getattr(channel, 'guild', None), 'id', None),
                    getattr(owner, 'id', None), subagent_id, route.get('session_key'), route.get('session_id'))):
            raise ValueError('A guild channel, owner and parent identity are required')
        if not await asyncio.to_thread(_same_home, get_hermes_home(), self._discord_recovery_store._hermes_home):
            raise ValueError('Routed profiles are not supported by child threads')
        import discord
        from gateway.run import _redact_gateway_user_facing_secrets
        thread_name = _redact_gateway_user_facing_secrets(
            _format_subagent_thread_name(subagent_id, title=title, goal=goal)
        )[:100]
        thread = await channel.create_thread(
            name=thread_name,
            type=discord.ChannelType.private_thread,
            invitable=False,
            auto_archive_duration=60,
        )
        pending = self.__dict__.setdefault('_pending_child_thread_ids', set())
        pending.add(str(thread.id))
        try:
            await thread.add_user(owner)
            binding = _normalize_binding({
                'thread_id': str(thread.id),
                'channel_id': str(channel.id),
                'guild_id': str(channel.guild.id),
                'owner_id': str(owner.id),
                'subagent_id': subagent_id,
                'child_session_id': child_session_id,
                'creator_bot_id': str(getattr(getattr(self._client, 'user', None), 'id', '') or ''),
                'session_key': route['session_key'],
                'session_id': route['session_id'],
                'route': {'session_key': route['session_key'], 'session_id': route['session_id']},
                'toolsets': list(toolsets or []),
            })
            store_task = asyncio.create_task(asyncio.to_thread(_store_child_binding, self._child_thread_db(), thread.id, binding))
            try:
                await asyncio.shield(store_task)
            except asyncio.CancelledError:
                await store_task
                await asyncio.to_thread(_remove_child_binding, self._child_thread_db(), thread.id, binding)
                raise
        except BaseException:
            if callable(getattr(thread, 'delete', None)):
                await thread.delete()
            raise
        finally:
            pending.discard(str(thread.id))
        return thread

    async def child_event(self, source, session_key, session_id, parent, kind, tool_name, text, event):
        if (self.config.extra.get('subagent_threads') is not True or not self._client
                or getattr(source, 'platform', None) != Platform.DISCORD
                or getattr(source, 'chat_type', None) not in ('group', 'channel')
                or getattr(source, 'thread_id', None) or getattr(source, 'is_bot', False)
                or getattr(source, 'delivered_via_upstream_relay', False) or event.get('parent_id')
                or not all((source.chat_id, source.scope_id, source.user_id, session_key, session_id,
                            event.get('subagent_id'), event.get('child_session_id')))):
            return
        if not await asyncio.to_thread(_same_home, get_hermes_home(), self._discord_recovery_store._hermes_home):
            return
        from gateway.run import _redact_gateway_user_facing_secrets
        lock = self.__dict__.setdefault('_child_event_lock', asyncio.Lock())
        async with lock:
            state = self.__dict__.setdefault('_child_event_state', {})
            key = (session_id, event['subagent_id'], event['child_session_id'])
            item = state.get(key)
            if kind == 'subagent.start' and item is None:
                path = self._child_thread_db()
                existing_binding = None
                if path.exists():
                    with sqlite3.connect(path) as conn:
                        rows = conn.execute('SELECT binding FROM bindings').fetchall()
                    for row in rows:
                        b = _normalize_binding(json.loads(row[0]))
                        if (b.get('subagent_id') == event['subagent_id']
                                and b.get('child_session_id') == event['child_session_id']
                                and b.get('session_id') == session_id):
                            existing_binding = b
                            break
                channel = self._client.get_channel(int(source.chat_id))
                if channel is None and hasattr(self._client, 'fetch_channel'):
                    try:
                        channel = await self._client.fetch_channel(int(source.chat_id))
                    except Exception:
                        logger.warning('Discord child thread fetch_channel(%s) failed', source.chat_id, exc_info=True)
                guild = getattr(channel, 'guild', None)
                if not channel or not guild or str(guild.id) != str(source.scope_id):
                    logger.warning('Discord child thread skipped: missing/mismatched guild for chat %s (scope=%s)', source.chat_id, source.scope_id)
                    return
                owner = guild.get_member(int(source.user_id))
                if owner is None and hasattr(guild, 'fetch_member'):
                    try:
                        owner = await guild.fetch_member(int(source.user_id))
                    except Exception:
                        logger.warning('Discord child thread fetch_member(%s) failed', source.user_id, exc_info=True)
                if not owner or getattr(owner, 'bot', False) or not self._is_child_owner_authorized(
                    str(source.user_id), owner, guild=guild, channel_ids={str(channel.id)},
                ):
                    logger.warning('Discord child thread skipped: owner %s missing/bot/unauthorized in channel %s', source.user_id, channel.id)
                    return
                if existing_binding is not None:
                    thread = self._client.get_channel(int(existing_binding['thread_id'])) if hasattr(self._client, 'get_channel') else None
                    if thread is None and hasattr(self._client, 'fetch_channel'):
                        thread = await self._client.fetch_channel(int(existing_binding['thread_id']))
                    item = state[key] = {'binding': existing_binding, 'thread': thread, 'parent': parent, 'last': 0}
                else:
                    thread = await self.create_subagent_thread(
                        channel,
                        owner,
                        event['subagent_id'],
                        {'session_key': session_key, 'session_id': session_id},
                        event.get('toolsets') or [],
                        child_session_id=event['child_session_id'],
                        title=event.get('title'),
                        goal=event.get('goal') or text,
                    )
                    if thread is None:
                        return
                    binding = self._child_thread_binding(thread.id)
                    item = state[key] = {'binding': binding, 'thread': thread, 'parent': parent, 'last': 0}
            if not item:
                return
            if parent is not None:
                item['parent'] = parent
            binding = item['binding']
            if (binding['owner_id'] != str(source.user_id) or binding['channel_id'] != str(source.chat_id)
                    or binding['guild_id'] != str(source.scope_id) or binding['session_key'] != session_key):
                return
            if kind == 'subagent.final':
                output = str(text or '')
            elif kind == 'subagent.text':
                fragment = str(text or '')
                if item.get('discarding'):
                    if '\n' not in fragment:
                        return
                    fragment = fragment.split('\n', 1)[1]
                    item['discarding'] = False
                pending_text = item.get('text', '') + fragment
                if len(pending_text) > 8192:
                    item['text'] = ''
                    item['discarding'] = True
                    return
                item['text'] = pending_text
                if '\n' not in pending_text or time.monotonic() - item['last'] < 2:
                    return
                output, item['text'] = pending_text.rsplit('\n', 1)
                output = _redact_gateway_user_facing_secrets(output)[-1000:]
                item['last'] = time.monotonic()
            elif kind == 'subagent.tool' and time.monotonic() - item['last'] >= 2:
                import re
                if not re.fullmatch(r'[A-Za-z0-9_.-]{1,80}', str(tool_name or '')):
                    return
                output = f'正在使用工具：{tool_name}'
                item['last'] = time.monotonic()
            else:
                return
            safe = _redact_gateway_user_facing_secrets(output)
            target_thread = item.get('thread')
            if target_thread is not None and hasattr(target_thread, 'send'):
                for i in range(0, len(safe), 1900):
                    await target_thread.send(safe[i:i + 1900])
            elif hasattr(self, 'send'):
                await self.send(binding['thread_id'], safe, metadata={'_interim_send': kind != 'subagent.final'})

    async def _dispatch_child_thread(self, message, *, recovered=False):
        channel = getattr(message, 'channel', None)
        thread_id = str(getattr(channel, 'id', ''))
        if thread_id in self.__dict__.get('_pending_child_thread_ids', set()):
            return True
        try:
            was_bound = self._child_thread_binding(thread_id) is not None
        except (OSError, sqlite3.Error, ValueError):
            logger.exception('Discord child ledger unavailable')
            return True
        async with _ingress_lock(self._child_thread_db(), thread_id):
            try:
                binding = self._child_thread_binding(thread_id)
                if was_bound and binding is None:
                    return True
            except (OSError, sqlite3.Error, ValueError):
                logger.exception('Discord child ledger unavailable')
                return True
            if binding is None:
                return False
            if recovered:
                return True
            admitted = await self._dispatch_child_thread_locked(message, binding)
            if not isinstance(admitted, tuple):
                return admitted
            binding, text = admitted
            started = asyncio.Event()
            task = asyncio.create_task(self._run_child_thread_message(message, binding, text, started))
            ready = asyncio.create_task(started.wait())
            try:
                await asyncio.wait((task, ready), return_when=asyncio.FIRST_COMPLETED)
            finally:
                ready.cancel()
        return await task

    async def _dispatch_child_thread_locked(self, message, binding):
        author = getattr(message, 'author', None)
        channel = getattr(message, 'channel', None)
        guild = getattr(message, 'guild', None)
        if (self.config.extra.get('subagent_threads') is not True or getattr(author, 'bot', True)
                or str(getattr(author, 'id', '')) != binding['owner_id']
                or str(getattr(guild, 'id', '')) != binding['guild_id']
                or str(getattr(channel, 'parent_id', '')) != binding['channel_id']):
            return True
        if not self._is_child_owner_authorized(
            str(author.id), author, guild=guild, channel_ids={binding['channel_id'], binding['thread_id']},
        ):
            return True
        text = str(getattr(message, 'content', '') or '').strip()
        if not text or not getattr(message, 'id', None) or self._dedup.is_duplicate(str(message.id)):
            return True
        return binding, text

    async def _run_child_thread_message(self, message, binding, text, started: asyncio.Event):
        from gateway.run import _profile_runtime_scope, _redact_gateway_user_facing_secrets
        from gateway.session import SessionSource
        from tools.delegate_tool_registry import steer_discord_child

        channel = message.channel
        key = (binding['session_id'], binding['subagent_id'], binding['child_session_id'])
        item = self.__dict__.get('_child_event_state', {}).get(key)
        if item is not None:
            item['thread'] = channel
        profile_home = self._discord_recovery_store._hermes_home
        profile_db = str((profile_home / 'state.db').resolve())

        def _call_steer(db_path: str) -> str:
            try:
                return steer_discord_child(
                    binding['subagent_id'],
                    binding['child_session_id'],
                    binding['session_id'],
                    item.get('parent') if item else None,
                    text,
                    profile_db=db_path,
                )
            except TypeError:
                return steer_discord_child(
                    binding['subagent_id'],
                    binding['child_session_id'],
                    binding['session_id'],
                    item.get('parent') if item else None,
                    text,
                )

        if not getattr(self, 'gateway_runner', None):
            started.set()
            result = await asyncio.to_thread(_call_steer, profile_db)
            if result == 'absent':
                safe_notice = _redact_gateway_user_facing_secrets('这个子代理已经结束了，续聊功能还没开放')
                await channel.send(safe_notice)
            return True

        loop = asyncio.get_running_loop()
        pending = []
        final_sent = []
        source = SessionSource(
            platform=Platform.DISCORD,
            chat_id=binding['channel_id'],
            user_id=binding['owner_id'],
            scope_id=binding['guild_id'],
            chat_type='channel',
        )

        class _ContinuationProgressReceiver:
            def __call__(_self, kind, tool_name=None, preview=None, args=None, **event):
                if kind not in {'subagent.start', 'subagent.tool', 'subagent.text', 'subagent.complete'}:
                    return
                if event.get('parent_id') or event.get('profile_routed'):
                    return
                if kind == 'subagent.start':
                    loop.call_soon_threadsafe(started.set)
                if kind in {'subagent.start', 'subagent.tool', 'subagent.text'}:
                    pending.append(asyncio.run_coroutine_threadsafe(
                        self.child_event(
                            source, binding['session_key'], binding['session_id'],
                            item.get('parent') if item else None, kind, tool_name, preview, event,
                        ),
                        loop,
                    ))

            def private_child_result(_self, identity, full_text):
                final_sent.append(True)
                pending.append(asyncio.run_coroutine_threadsafe(
                    self.child_event(
                        source, binding['session_key'], binding['session_id'],
                        item.get('parent') if item else None, 'subagent.final', None, full_text, identity,
                    ),
                    loop,
                ))

        progress_receiver = _ContinuationProgressReceiver()

        def continue_in_profile():
            with _profile_runtime_scope(profile_home, None):
                state = _call_steer(str((get_hermes_home() / 'state.db').resolve()))
                if state == 'queued':
                    loop.call_soon_threadsafe(started.set)
                    return {'queued': True}
                if state != 'absent':
                    loop.call_soon_threadsafe(started.set)
                    return {'error': 'This subagent cannot accept steering now; no new turn was started.'}
                return self.gateway_runner._continue_delegated_child(binding, text, progress_receiver)

        try:
            cont_result = await asyncio.to_thread(continue_in_profile)
            started.set()
            if pending:
                await asyncio.gather(*(asyncio.wrap_future(f) for f in pending))
            if cont_result.get('queued'):
                return True
            if final_sent and not cont_result.get('error'):
                return True
            if cont_result.get('notice'):
                response = str(cont_result['notice'])
            elif cont_result.get('error'):
                response = str(cont_result['error'])
            else:
                entries = cont_result.get('results') or []
                response = str(entries[0].get('summary') or entries[0].get('error') or 'Finished.') if entries else 'Finished.'
            response = _redact_gateway_user_facing_secrets(response)
            for offset in range(0, len(response), 1900):
                await channel.send(response[offset:offset + 1900])
        except Exception:
            started.set()
            logger.exception('Discord child continuation failed')
            await channel.send('Could not continue this subagent.')
        return True
