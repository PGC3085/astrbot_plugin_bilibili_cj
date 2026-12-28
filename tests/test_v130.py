"""Regression coverage for v1.3.0. All repositories and message transports are local."""

import asyncio
import json
from types import SimpleNamespace

import pytest

import push
from db import Database
from repository import BiliNetworkError, SdkRepository
from . import (
    test_dynamic_poller as dynamic,
    test_collection_poller as collection,
    test_live_poller as live,
)
from . import test_scheduler as sched


@pytest.mark.parametrize("module", [dynamic, collection])
def test_cancel_reopen_and_retry_only_failed_session(tmp_path, module):
    async def scenario():
        path = tmp_path / "state.db"
        db = Database(path)
        await db.init()
        repo = module.FakeRepo([])
        sub = module._make_subscription()
        second = "telegram:GroupMessage:2"
        sub.push_session_ids.append(second)
        ctx = module.FakeContext()

        async def transport(session, chain):
            ctx.sent.append(session)
            return session != second

        ctx.send_message = transport
        p, _ = module._make_poller(repo, db, context=ctx, subscription=sub)
        try:
            await p.poll()
            if module == dynamic:
                repo.pages = [dynamic._page([dynamic._item(9, 8)] * 3)]
            else:
                repo.items = [collection._item(9)] * 3

            async def cancel(*args):
                raise asyncio.CancelledError

            p.build_chain = cancel
            with pytest.raises(asyncio.CancelledError):
                await p.poll()
            assert len(await db.pending(sub.id)) == 1
            await db.close()
            db = Database(path)
            await db.init()
            p, _ = module._make_poller(repo, db, context=ctx, subscription=sub)
            await p.poll()
            assert ctx.sent == sub.push_session_ids
            assert (await db.pending(sub.id))[0][2:] == ([second], 1)
            repo.pages = []
            repo.items = []
            ctx.send_message = module.FakeContext.send_message.__get__(ctx)
            await p.poll()
            assert len(ctx.sent) == 3 and ctx.sent[-1][0] == second
            assert not await db.pending(sub.id)
        finally:
            await db.close()

    asyncio.run(scenario())


def test_live_recovery_and_frozen_end(tmp_path):
    async def scenario():
        db = Database(tmp_path / "state.db")
        await db.init()
        ctx, repo, clock = live.FakeContext(), live.FakeRepo(), live.Clock()
        p, _ = live._make_poller(repo, db, ctx, now=clock)
        try:
            for st in [0, 1, 0, 1, 0]:
                repo.room = live._room(st)
                await p.poll()
            assert len(ctx.sent) == 1
            repo.room_error = BiliNetworkError("timeout")
            await p.poll()
            repo.room_error = None
            repo.roomid = 777
            ctx.ok = False
            clock.tick(360)
            await p.poll()
            assert "bilibili.com/777" in ctx.sent[-1][1]
            assert "6分" in ctx.sent[-1][1]
            ctx.ok = True
            clock.tick(60)
            await p.poll()
            assert len(ctx.sent) == 3 and ctx.sent[-1] == ctx.sent[-2]
        finally:
            await db.close()

    asyncio.run(scenario())


def test_live_pending_survives_transient_offline(tmp_path):
    async def scenario():
        db = Database(tmp_path / "state.db")
        await db.init()
        ctx, repo = live.FakeContext(False), live.FakeRepo()
        p, _ = live._make_poller(repo, db, ctx)
        try:
            for st in [0, 1, 0]:
                repo.room = live._room(st)
                await p.poll()
            assert (
                json.loads((await db.get_live_state("live-1")).pending_push)["tries"]
                == 1
            )
            repo.room = live._room(1)
            ctx.ok = True
            await p.poll()
            assert len(ctx.sent) == 2
            state = await db.get_live_state("live-1")
            assert not state.pending_push and not state.consecutive_offline_count
        finally:
            await db.close()

    asyncio.run(scenario())


def test_full_scan_keeps_pin_and_finds_late_items(tmp_path):
    async def scenario():
        db = Database(tmp_path / "state.db")
        await db.init()
        ctx = dynamic.FakeContext()
        page = dynamic._page([dynamic._item(1, 8)], 1, "next")
        repo = dynamic.FakeRepo([])

        async def fetch(uid, offset):
            repo.calls.append(offset)
            return page if not offset else dynamic._page(repo.pages)

        repo.get_dynamics = fetch
        p, _ = dynamic._make_poller(repo, db, ctx)
        try:
            await p.poll()
            await db.stage_feed(
                p.subscription, {str(i): (8, None) for i in range(2, 1005)}, True, None
            )
            await db.prune_old()
            assert "1" in await db.known_ids("sub-1", "dynamic")
            repo.pages = [dynamic._item(2001, 8)]
            for _ in range(9):
                await p.poll()
            assert len(repo.calls) == 11 and not ctx.sent
            await p.poll()
            assert len(repo.calls) == 13 and len(ctx.sent) == 1
            assert "2001" in ctx.sent[0][1]
        finally:
            await db.close()

    asyncio.run(scenario())


def test_stale_cursor_does_not_seed_partial_history(tmp_path):
    async def scenario():
        db = Database(tmp_path / "state.db")
        await db.init()
        repo = dynamic.FakeRepo([dynamic._page([dynamic._item(1, 8)], 1, "same")])
        p, _ = dynamic._make_poller(repo, db)
        try:
            await p.poll()
            assert len(repo.calls) == 2
            assert not await db.get_seeded("dynamic_state_v2", "sub-1")
        finally:
            await db.close()

    asyncio.run(scenario())


def test_lark_text_precedes_first_usable_image(monkeypatch):
    events = []

    class Chain:
        def __init__(self):
            self.chain = []

        def message(self, text):
            self.chain.append(text)
            return self

    async def load(url, session):
        events.append(url)
        if url == "bad":
            raise ValueError()
        return "image"

    async def send(session, chain):
        events.append(chain.chain[0])
        return True

    monkeypatch.setattr(push, "MessageChain", Chain)
    monkeypatch.setattr(push, "Comp", object)
    monkeypatch.setattr(push, "_ASTRBOT_AVAILABLE", True)
    monkeypatch.setattr(push, "_image_from_url", load)

    async def scenario():
        sub = dynamic._make_subscription()
        sub.push_session_ids = ["lark:GroupMessage:1"]
        chain = await push.build_chain(
            "dynamic",
            {
                "name": "tester",
                "images": ["bad", "good", "unused"],
                "_targets": sub.push_session_ids,
            },
        )
        await push.send(sub, chain, SimpleNamespace(send_message=send), {})
        assert "tester" in events[0]
        assert events[1:] == ["bad", "good", "image"]

    asyncio.run(scenario())


def test_per_sdk_request_limit():
    async def scenario():
        repo = object.__new__(SdkRepository)
        clock = sched.FakeClock()
        sleep = sched.ControlledSleep(clock)
        bucket = sched.TokenBucket(3, 2, now=clock, sleep=sleep)
        repo.acquire_request = bucket.acquire

        async def request():
            return {}

        for _ in range(3):
            await repo._call_sdk(request)
        task = asyncio.create_task(repo._call_sdk(request))
        await sched._settle()
        assert not task.done()
        await sleep.advance(0.5)
        assert await task == {}

    asyncio.run(scenario())


def test_rebuild_drains_tasks_before_cleanup():
    async def scenario():
        clock = sched.FakeClock()
        sleep = sched.ControlledSleep(clock)
        scheduler, _ = sched._make_scheduler(
            [sched._live_sub("a", 123, interval=5)],
            sched.LiveFakeRepo(),
            sched.InstantDb(),
            clock,
            sleep,
        )
        scheduler.start()
        old = list(scheduler._tasks)
        checks = []

        async def cleanup():
            checks.append(all(t.done() for t in old))

        try:
            await scheduler.rebuild([], before_restart=cleanup)
            assert checks == [True]
        finally:
            await scheduler.stop()

    asyncio.run(scenario())


def test_send_timeout_does_not_block_other_targets(monkeypatch):
    monkeypatch.setattr(push, "_SEND_TIMEOUT", 0.1)

    async def scenario():
        sub = dynamic._make_subscription()
        sub.push_session_ids = [f"telegram:GroupMessage:{i}" for i in range(8)]
        active = peak = 0

        async def send(session, body):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            try:
                if session.endswith(":0"):
                    await asyncio.Event().wait()
                await asyncio.sleep(0)
                return True
            finally:
                active -= 1

        result = await push.send(sub, "text", SimpleNamespace(send_message=send), {})
        assert not result[sub.push_session_ids[0]]
        assert sum(result.values()) == 7 and peak == 4 and active == 0

    asyncio.run(scenario())


def test_oversize_stream_stops_before_reading_rest(monkeypatch):
    monkeypatch.setattr(push, "_MAX_IMAGE_BYTES", 5)

    class Response:
        status = 200

        async def __aenter__(self):
            self.content = self
            return self

        async def __aexit__(self, *args):
            pass

        async def iter_chunked(self, size):
            yield b"123"
            yield b"456"
            raise AssertionError("read past limit")

    with pytest.raises(ValueError, match="超过"):
        asyncio.run(
            push._image_from_url(
                "https://example.com/a.png",
                SimpleNamespace(get=lambda *a, **kw: Response()),
            )
        )


def test_upgrade_keeps_existing_seed_and_history(tmp_path):
    import sqlite3

    path = tmp_path / "state.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE dynamic_state_v2(sub_id TEXT PRIMARY KEY,seeded INTEGER);
        INSERT INTO dynamic_state_v2 VALUES ('sub-1',1);
        CREATE TABLE known_dynamics(sub_id TEXT,dynamic_id TEXT,type INTEGER,seen_at TEXT,PRIMARY KEY(sub_id,dynamic_id));
        INSERT INTO known_dynamics VALUES ('sub-1','1',8,'2026-01-01');
    """)
    conn.close()

    async def scenario():
        db = Database(path)
        await db.init()
        repo = dynamic.FakeRepo(
            [dynamic._page([dynamic._item(1, 8), dynamic._item(2, 8)])]
        )
        ctx = dynamic.FakeContext(False)
        p, _ = dynamic._make_poller(repo, db, ctx)
        try:
            await p.poll()
            assert len(ctx.sent) == 1 and "bilibili.com/2" in ctx.sent[0][1]
            assert (await db.pending("sub-1"))[0][0] == "2"
            await db.delete_sub_state("sub-1")
            assert not await db.pending("sub-1")
            assert not await db.known_ids("sub-1", "dynamic")
        finally:
            await db.close()

    asyncio.run(scenario())
