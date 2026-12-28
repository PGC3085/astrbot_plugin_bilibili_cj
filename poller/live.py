"""直播轮询器：状态机 + 推送（计划 todo 6）。

live_status 0=未播/1=直播/2=轮播（2 视同未播）；room_id 首次经
``get_live_info(uid).live_room.roomid`` 解析并缓存到 ``live_state.room_id``，
仅 roomid==0/失败时重解析（roomid==0 时跳过 get_room_info、按未播处理）。
首轮静默 seed；0/2→1 推"开播"并重置离线计数/offline_notified（与推送成败
无关）；1→1 且标题变化且 push_title_change 推"改标题"；1→0/2 两连确认推
"下播"（时长=now-last_live_time，经 format_duration 格式化为可读文本，
offline_notified 首次尝试即置、失败也置，每离线期一次、计数不重置；从未
观测到 status==1 的 sub 不计数不推；调度器在下播确认中按短间隔快速复查，
延迟不再叠加完整轮询间隔）。开播/
下播推送失败记 pending_push（``{"kind", "tries", "timestamp"}``，24h 过期，
先于状态分支按 kind 匹配重投、当轮唯一推送，最多 3 次丢弃告警，相反转移
清空/覆盖）。重启按 DB last_status==1 抑制首次成功轮询的常规推送（静默刷新
last_title/last_live_time，不含 pending）。last_title/last_live_time 仅
status==1 时更新（live_start_time>0 取之，0/2→1 且为 0 回退 now）。错误
独立计数，永不触发下播、永不崩溃。
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

try:
    from .. import util
    from ..config import Subscription
    from ..db import Database
    from ..push import format_duration, format_event_time
    from ..repository import BiliError, BiliRepository
except ImportError:  # pragma: no cover - 离线裸模块导入（自检脚本）
    import util  # type: ignore[import-not-found]
    from config import Subscription  # type: ignore[import-not-found]
    from db import Database  # type: ignore[import-not-found]
    from push import format_duration, format_event_time  # type: ignore[import-not-found]
    from repository import BiliError, BiliRepository  # type: ignore[import-not-found]

#: 连续离线轮数阈值，达到才推送"下播"（调度器在下播确认中会以
#: ``_FAST_RECHECK_SEC`` 短间隔快速复查，因此阈值取 2 即可：既保留一次
#: 复查防 API 抖动误报，又不再叠加完整轮询间隔）。
_OFFLINE_STRIKES: int = 2
#: pending_push 重投上限（含首次失败），达上限后丢弃并告警。
_MAX_RETRY_ROUNDS: int = 3
#: pending_push 过期时间（秒）。
_PENDING_TTL: int = 24 * 60 * 60


class LivePoller:
    """直播订阅轮询器：检测开播/下播/改标题并推送。

    Args:
        subscription: 规范化后的 live 订阅（id/uid/name 非空）。
        repo: :class:`BiliRepository` 实现（或测试 fake）。
        db: 数据层 :class:`Database`（已 init）。
        build_chain: ``push.build_chain``（event_type, payload）。
        send: ``push.send``（subscription, chain, context, status）。
        status: 按 sub_id 的 runtime status dict（可变对象）。
        logger: 显式 logger；缺省用插件统一 logger。
        context: AstrBot Context（或 fake）。
        push_title_change: 标题变化时是否推送"改标题"。
        now: 时钟注入（可调用），测试用可控时钟。
        acquire: 每轮轮询开始前调用的异步取牌函数（调度器注入令牌桶，
            per-poll 限速）；缺省为无操作，行为不变。
        push_cover: 是否在开播推送中携带直播间封面（``poll.push_live_cover``）；
            部分平台（如飞书）图文混合消息存在兼容问题时关闭以仅推送文字。
    """

    def __init__(
        self,
        subscription: Subscription,
        repo: BiliRepository,
        db: Database,
        build_chain: Any,
        send: Any,
        status: dict[str, Any],
        logger: Any | None = None,
        context: Any = None,
        push_title_change: bool = True,
        now: Any = time.time,
        acquire: Callable[[], Awaitable[None]] | None = None,
        push_cover: bool = True,
    ) -> None:
        self.subscription = subscription
        self.repo = repo
        self.db = db
        self.build_chain = build_chain
        self.send = send
        self.status = status
        self._logger = logger if logger is not None else util.get_logger(__name__)
        self.context = context
        self.push_title_change = push_title_change
        self.now = now
        self._acquire: Callable[[], Awaitable[None]] = (
            acquire if acquire is not None else util.noop_acquire
        )
        self.push_cover = push_cover
        self.error_count = 0
        self._suppress = False
        self._state_seen = False

    async def poll(self) -> bool:
        """执行一轮直播轮询；返回本轮是否投递了推送。

        轮询开始前取一枚令牌（per-poll 限速：每轮只取一枚，SDK 调用另有限速）。
        ``asyncio.CancelledError`` 透传；仓库/未知异常吞掉记日志并计数。
        """
        try:
            await self._acquire()
            return await self._poll_once()
        except asyncio.CancelledError:
            raise
        except BiliError as exc:
            self._logger.warning(
                "直播轮询失败（sub=%s）: %s", self.subscription.name, exc
            )
            self._record_error(exc, "poll")
            return False
        except Exception as exc:  # noqa: BLE001 - 轮询任务不允许未捕获异常
            self._logger.error(
                "直播轮询异常（sub=%s）: %s", self.subscription.name, exc, exc_info=True
            )
            self._record_error(exc, "poll")
            return False

    async def _poll_once(self) -> bool:
        sub = self.subscription
        state = await self.db.get_live_state(sub.id)
        if state is None:
            await self._seed(sub)
            return False
        if not self._state_seen:
            self._state_seen = True
            # 重启抑制集：DB 上次状态为直播 → 首次成功轮询观测到 status==1
            # 时静默刷新并抑制常规推送（失败/超时保留）。
            self._suppress = int(state.last_status or 0) == 1
        try:
            status, room = await self._observe(sub, state)
        except BiliError as exc:
            # 错误独立计数，不触发"下播"；room_id 置 0 使下轮重解析。
            self._record_error(exc, "fetch")
            await self.db.upsert_live_state(sub.id, room_id=0)
            return False
        if room and room["room_id"] != state.room_id:
            state = await self.db.get_live_state(sub.id)
        pending = self._decode_pending(state.pending_push)
        if pending is not None:
            return await self._handle_pending(sub, state, pending, status, room)
        return await self._handle_status(sub, state, status, room)

    async def _seed(self, sub: Subscription) -> None:
        """首轮静默 seed：解析 room_id、观测一次、写 live_state，不推送。"""
        try:
            room_id = await self._resolve_room_id(sub.uid)
            if room_id == 0:
                await self.db.upsert_live_state(
                    sub.id,
                    uid=sub.uid,
                    room_id=0,
                    last_status=0,
                    consecutive_offline_count=0,
                    offline_notified=0,
                    last_checked_at=util.now_iso(),
                )
                return
            room = await self._fetch_room(room_id)
        except BiliError as exc:
            self._record_error(exc, "seed")
            return
        status = int(room["status"])
        fields: dict[str, Any] = {
            "uid": sub.uid,
            "room_id": room_id,
            "last_status": status,
            "last_title": "",
            "last_live_time": 0,
            "consecutive_offline_count": 0,
            "offline_notified": 0,
            "last_checked_at": util.now_iso(),
        }
        if status == 1:
            fields["last_title"] = room["title"]
            start = int(room["live_start_time"])
            fields["last_live_time"] = start if start > 0 else self._now_int()
        await self.db.upsert_live_state(sub.id, **fields)

    async def _observe(
        self, sub: Subscription, state: Any
    ) -> tuple[int, dict[str, Any] | None]:
        """解析 room_id（仅当缓存为 0 时）并拉取一次房间信息。"""
        room_id = int(state.room_id or 0)
        if room_id == 0:
            room_id = await self._resolve_room_id(sub.uid)
            if room_id == 0:
                await self.db.upsert_live_state(sub.id, room_id=0)
                return 0, None  # 从未开播：视同未播，跳过 get_room_info
            await self.db.upsert_live_state(sub.id, room_id=room_id)
        room = await self._fetch_room(room_id)
        return int(room["status"]), room

    async def _handle_pending(
        self,
        sub: Subscription,
        state: Any,
        pending: dict[str, Any],
        status: int,
        room: dict[str, Any] | None,
    ) -> bool:
        """重投失败的 开播/下播：kind 匹配才投，成功/超限/过期/相反转移即清。"""
        kind = pending.get("kind")
        now = self._now_int()
        timestamp = int(pending.get("timestamp", 0))
        if timestamp and now - timestamp > _PENDING_TTL:
            self._logger.info("直播 pending_push 已过期（kind=%s），丢弃", kind)
            await self.db.upsert_live_state(sub.id, pending_push=None)
            return await self._handle_status(sub, state, status, room)
        if kind == "live" and status in (0, 2) and not state.consecutive_offline_count:
            # 首次离线尚未确认，保留失败目标，恢复后继续重试。
            return await self._handle_status(sub, state, status, room)
        if kind == "live" and status == 1:
            if state.consecutive_offline_count:
                if (
                    room["live_start_time"]
                    and state.last_live_time
                    and room["live_start_time"] != state.last_live_time
                ):
                    return await self._handle_status(sub, state, status, room)
                await self.db.upsert_live_state(
                    sub.id, last_status=1, consecutive_offline_count=0
                )
            event, payload = "live_on", self._live_payload(room)
        elif kind == "offline" and status in (0, 2):
            event, payload = (
                "live_off",
                self._offline_payload(
                    sub, state, timestamp or state.live_ended_at or now
                ),
            )
        elif kind == "title" and status == 1 and room["title"] == state.last_title:
            event, payload = "live_title", pending["payload"]
        else:
            await self.db.upsert_live_state(sub.id, pending_push=None)
            return await self._handle_status(sub, state, status, room)
        return await self._attempt(sub, pending, event, payload)

    async def _attempt(self, sub, pending, event, payload):
        targets = [
            s
            for s in pending.get("sessions", sub.push_session_ids)
            if s in sub.push_session_ids
        ]
        results = {}
        if targets:
            chain = await self.build_chain(event, dict(payload, _targets=targets))
            results = await self.send(
                replace(sub, push_session_ids=targets), chain, self.context, self.status
            )
        remaining = [s for s in targets if not results.get(s)]
        pending["tries"] += 1
        if remaining and pending["tries"] >= _MAX_RETRY_ROUNDS:
            self._logger.warning(
                "直播 %s 推送连续 %d 次失败，丢弃重投: sub=%s",
                pending["kind"],
                pending["tries"],
                sub.name,
            )
            remaining = []
        if remaining:
            pending["sessions"] = remaining
        await self.db.upsert_live_state(
            sub.id, pending_push=json.dumps(pending) if remaining else None
        )
        return any(results.values())

    async def _transition(self, sub, fields, kind, event, payload, now):
        pending = {
            "kind": kind,
            "tries": 0,
            "timestamp": now,
            "sessions": sub.push_session_ids,
        }
        if kind == "title":
            pending["payload"] = payload
        await self.db.upsert_live_state(
            sub.id, **fields, pending_push=json.dumps(pending)
        )
        return await self._attempt(sub, pending, event, payload)

    async def _handle_status(
        self, sub: Subscription, state: Any, status: int, room: dict[str, Any] | None
    ) -> bool:
        try:
            if status in (0, 2):
                return await self._handle_offline(sub, state, status)
            return await self._handle_live(sub, state, room)
        finally:
            self._suppress = False  # 抑制集在首次成功轮询后清除

    async def _handle_live(
        self, sub: Subscription, state: Any, room: dict[str, Any]
    ) -> bool:
        """status==1：开播 / 改标题 / 重启抑制静默刷新。"""
        title = room["title"]
        start = int(room["live_start_time"])
        prev_status = int(state.last_status or 0)
        if (
            prev_status in (0, 2)
            and state.consecutive_offline_count
            and not state.offline_notified
            and not (start and state.last_live_time and start != state.last_live_time)
        ):
            # 一次离线后同场恢复，未发生已确认的下播。
            prev_status = 1
        prev_title = state.last_title or ""
        now = self._now_int()

        fields: dict[str, Any] = {
            "last_status": 1,
            "last_title": title,
            "consecutive_offline_count": 0,
            "last_checked_at": util.now_iso(),
        }
        if start > 0:
            fields["last_live_time"] = start
        elif prev_status in (0, 2):
            fields["last_live_time"] = now  # 0/2→1 且 live_start_time==0 回退 now

        if self._suppress:
            # 重启抑制：静默刷新 last_title/last_live_time，不推送常规内容
            # （pending 先于状态分支处理，不受抑制）。
            await self.db.upsert_live_state(sub.id, **fields)
            return False

        if prev_status in (0, 2):
            # 0/2→1 开播：重置离线计数与 offline_notified（与推送成败无关）。
            fields["offline_notified"] = 0
            return await self._transition(
                sub, fields, "live", "live_on", self._live_payload(room), now
            )
        if title != prev_title and self.push_title_change:
            return await self._transition(
                sub,
                fields,
                "title",
                "live_title",
                {
                    "name": sub.name,
                    "old_title": prev_title,
                    "new_title": title,
                    "event_time": format_event_time(now),
                    "url": self._room_url(room["room_id"]),
                },
                now,
            )
        await self.db.upsert_live_state(sub.id, **fields)
        return False

    async def _handle_offline(self, sub: Subscription, state: Any, status: int) -> bool:
        """status in (0,2)：2 连确认后推一次下播，计数不重置。"""
        now = self._now_int()
        armed = (
            int(state.last_status or 0) == 1
            or int(state.consecutive_offline_count or 0) > 0
        )
        count = int(state.consecutive_offline_count or 0) + 1
        fields: dict[str, Any] = {
            "last_status": status,
            "consecutive_offline_count": count,
            "last_checked_at": util.now_iso(),
        }
        if not armed:
            fields["consecutive_offline_count"] = 0  # 从未直播：不计数不推
            await self.db.upsert_live_state(sub.id, **fields)
            return False
        if count < _OFFLINE_STRIKES or state.offline_notified:
            await self.db.upsert_live_state(sub.id, **fields)
            return False
        fields["offline_notified"] = 1
        fields["live_ended_at"] = now
        return await self._transition(
            sub,
            fields,
            "offline",
            "live_off",
            self._offline_payload(sub, state, now),
            now,
        )

    def _live_payload(self, room: dict[str, Any]) -> dict[str, Any]:
        """构造开播推送载荷（封面按 push_cover 开关携带，位于消息链尾部）。"""
        payload: dict[str, Any] = {
            "name": self.subscription.name,
            "title": room["title"],
            "area_name": room["area_name"],
            "live_start_time": format_event_time(room["live_start_time"]),
            "url": self._room_url(int(room["room_id"])),
        }
        if self.push_cover and room.get("cover"):
            payload["cover"] = room["cover"]
        return payload

    def _offline_payload(self, sub: Subscription, state: Any, ended: int) -> dict:
        return {
            "name": sub.name,
            "duration": format_duration(
                max(0, ended - int(state.last_live_time or ended))
            ),
            "event_time": format_event_time(ended),
            "url": self._room_url(int(state.room_id or 0)),
        }

    # -- 仓库 / 数据层 -----------------------------------------------------

    async def _resolve_room_id(self, uid: int) -> int:
        info = await self.repo.get_live_info(uid)
        try:
            return int(info["live_room"]["roomid"])
        except (KeyError, TypeError, ValueError):
            return 0

    async def _fetch_room(self, room_id: int) -> dict[str, Any]:
        info = await self.repo.get_room_info(room_id)
        if isinstance(info.get("room_info"), dict):  # SDK 嵌套 room_info 形状
            info = info["room_info"]
        return {
            "room_id": room_id,
            "status": int(info.get("live_status", 0)),
            "title": str(info.get("title", "")),
            "area_name": str(info.get("area_name", "")),
            "live_start_time": int(info.get("live_start_time", 0)),
            "cover": str(info.get("cover", "")),
        }

    @staticmethod
    def _decode_pending(raw: str | None) -> dict[str, Any] | None:
        if not raw:
            return None
        try:
            pending = json.loads(raw)
        except (TypeError, ValueError):
            return None
        return pending if isinstance(pending, dict) else None

    @staticmethod
    def _room_url(room_id: int) -> str:
        return f"https://live.bilibili.com/{room_id}"

    def _now_int(self) -> int:
        return int(self.now())

    def _record_error(self, exc: Exception, where: str) -> None:
        self.error_count += 1
        entry = self.status.get(self.subscription.id)
        if entry is None:
            entry = SimpleNamespace(last_push_at=None, last_error=None)
            self.status[self.subscription.id] = entry
        entry.last_error = f"{where}: {exc}"
