"""轮询订阅，首轮静默初始化，后续按条目去重并持久化待投递消息。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

from .delivery import deliver

try:
    from . import dynamic_parser
except ImportError:  # pragma: no cover - 离线裸模块导入（自检脚本）
    from poller import dynamic_parser  # type: ignore[import-not-found]

try:
    from .. import util
    from ..config import Subscription
    from ..db import Database
    from ..repository import BiliError, BiliRepository
except ImportError:  # pragma: no cover - 离线裸模块导入（自检脚本）
    import util  # type: ignore[import-not-found]
    from config import Subscription  # type: ignore[import-not-found]
    from db import Database  # type: ignore[import-not-found]
    from repository import BiliError, BiliRepository  # type: ignore[import-not-found]

#: 单轮扫描的页数上限（超出即停止翻页并告警）。
_MAX_PAGES: int = 10
#: seed 标志所在持久化表（v2 代标记：解析缺陷修复后强制重 seed，避免洪水推送）。
_SEED_TABLE: str = "dynamic_state_v2"

#: 兼容旧导入路径（tests 与自查脚本从 poller.dynamic 导入常量）。
TYPE_ACTION: dict[int, str] = dynamic_parser.TYPE_ACTION
FORWARD_ACTION: dict[int, str] = dynamic_parser.FORWARD_ACTION


class DynamicPoller:
    """动态订阅轮询器：检测并推送 UP 主新动态。

    Args:
        subscription: 规范化后的 dynamic 订阅（uid 非空）。
        repo: :class:`BiliRepository` 实现（或测试 fake）。
        db: 数据层 :class:`Database`（已 init）。
        build_chain: ``push.build_chain``（event_type, payload -> str|MessageChain）。
        send: ``push.send``（subscription, chain, context, status -> dict[str, bool]）。
        context: AstrBot Context（或暴露 ``async send_message(session, chain) -> bool``
            的 fake）。
        status: main.py 持有的 runtime status dict（按 sub_id，可变对象）。
        retry_counts: main.py 持有的重试计数 dict（``{sub_id: {dynamic_id: n}}``），
            仅供运行时查看，重试状态以数据库为准。
        logger: 显式 logger；缺省用插件统一 logger。
        acquire: 每轮轮询开始前调用的异步取牌函数（调度器注入令牌桶，
            per-poll 限速）；缺省为无操作，行为不变。
        push_cover: 是否在推送中携带图片（``poll.push_dynamic_cover``）；
            部分平台（如飞书）图文混合消息存在兼容问题时关闭以仅推送文字。
        push_live_share: 是否推送「直播分享」类动态（``poll.push_dynamic_live_share``，
            类型码 4308）。B 站会在直播结束后自动生成该类动态（非 UP 主动发送），
            缺省不推送以避免与开播/下播通知重复。
    """

    def __init__(
        self,
        subscription: Subscription,
        repo: BiliRepository,
        db: Database,
        build_chain: Callable[[str, dict[str, Any]], Any],
        send: Callable[
            [Subscription, Any, Any, dict[str, Any]], Awaitable[dict[str, bool]]
        ],
        context: Any,
        status: dict[str, Any],
        retry_counts: dict[str, dict[str, int]],
        logger: Any | None = None,
        acquire: Callable[[], Awaitable[None]] | None = None,
        push_cover: bool = True,
        push_live_share: bool = False,
    ) -> None:
        self.subscription = subscription
        self.repo = repo
        self.db = db
        self.build_chain = build_chain
        self.send = send
        self.context = context
        self.status = status
        self.retry_counts = retry_counts
        self._acquire: Callable[[], Awaitable[None]] = (
            acquire if acquire is not None else util.noop_acquire
        )
        self._logger = logger if logger is not None else util.get_logger(__name__)
        self.push_cover = push_cover
        self.push_live_share = push_live_share
        self.error_count = 0
        self._round = 0

    async def poll(self) -> None:
        """执行一轮动态扫描；仓库/未知异常记录错误状态后吞掉，不向上抛出。

        轮询开始前取一枚令牌（per-poll 限速：每轮只取一枚，SDK 调用另有限速）。
        失败会写 ``status.last_error`` 并递增 ``error_count``（调度器据此退避
        与自动禁用）。``asyncio.CancelledError`` 透传（任务取消属正常 shutdown）。
        """
        try:
            await self._acquire()
            try:
                await self._poll_once()
            except BiliError:
                # 已持久化的消息不依赖本轮接口成功。
                await deliver(self)
                raise
            await deliver(self)
        except asyncio.CancelledError:
            raise
        except BiliError as exc:
            self._record_error(exc, "动态轮询")
            self._logger.warning(
                "动态轮询失败（sub=%s）: %s", self.subscription.name, exc
            )
        except Exception as exc:  # noqa: BLE001 - 轮询任务不允许未捕获异常
            self._record_error(exc, "动态轮询")
            self._logger.error(
                "动态轮询异常（sub=%s）: %s",
                self.subscription.name,
                exc,
                exc_info=True,
            )

    def _record_error(self, exc: Exception, where: str) -> None:
        """记录轮询错误：写 ``status[sub_id].last_error`` 并递增 ``error_count``。

        与 LivePoller 同款信号：调度器据此累计连续失败、指数退避并自动禁用；
        缺失修复前动态/合集错误对调度器完全不可见。
        """
        self.error_count += 1
        entry = self.status.get(self.subscription.id)
        if entry is None:
            entry = SimpleNamespace(last_push_at=None, last_error=None)
            self.status[self.subscription.id] = entry
        entry.last_error = f"{where}: {exc}"

    async def _poll_once(self) -> None:
        sub = self.subscription
        if sub.uid is None:
            self._logger.warning("动态订阅缺少 uid，跳过: %s", sub.name)
            return
        seed = not await self.db.get_seeded(_SEED_TABLE, sub.id)
        known = await self.db.known_ids(sub.id, sub.type)
        full = seed or self._round % 10 == 0
        items, complete = await self._fetch_feed(sub.uid, None if full else known)
        if seed and not complete:
            raise BiliError("动态初始化分页未完成，等待下轮重新初始化")
        records = {}
        visible = set()
        for item in items:
            key = self._dynamic_id(item)
            if not key or key in visible:
                continue
            visible.add(key)
            if key in known:
                continue
            code = self._dynamic_type(item)
            if not seed and code == 4308 and not self.push_live_share:
                continue
            records[key] = (code, None if seed else self._payload(sub, item, key, code))
        await self.db.stage_feed(
            sub, records, seed, visible if complete and full else None
        )
        self._round += 1

    async def _fetch_feed(
        self, uid: int, known: set[str] | None
    ) -> tuple[list[dict], bool]:
        """Stop at a known page between full scans. Never loop on a stale cursor."""
        collected = []
        offset = 0
        cursors = {"0", ""}
        for _ in range(_MAX_PAGES):
            resp = await self.repo.get_dynamics(uid, offset=offset)
            items = resp.get("items") or []
            collected.extend(items)
            if not resp.get("has_more"):
                return collected, True
            if (
                known is not None
                and items
                and all(self._dynamic_id(item) in known for item in items)
            ):
                return collected, False
            offset = resp.get("offset")
            if offset is None or str(offset) in cursors:
                self._logger.warning(
                    "动态分页游标未推进，停止翻页: sub=%s", self.subscription.name
                )
                return collected, False
            cursors.add(str(offset))
        self._logger.warning(
            "动态扫描已达 %d 页上限: sub=%s", _MAX_PAGES, self.subscription.name
        )
        return collected, True

    @staticmethod
    def _dynamic_id(item: dict[str, Any]) -> str:
        """提取动态 ID（新 polymer ``id_str`` 优先，旧 API 兜底）。"""
        return dynamic_parser.extract_id(item)

    @staticmethod
    def _dynamic_type(item: dict[str, Any]) -> int:
        """解析内部类型码（含 ``DYNAMIC_TYPE_DRAW`` + ``MAJOR_TYPE_OPUS`` 裁决）。"""
        return dynamic_parser.extract_type(item)

    def _payload(
        self, sub: Subscription, item: dict[str, Any], dyn_id: str, type_: int
    ) -> dict[str, Any]:
        """构造 dynamic 推送载荷（DDBOT ``news.tmpl`` 同款，见 dynamic_parser）。"""
        return dynamic_parser.build_payload(
            sub,
            item,
            dyn_id,
            type_,
            push_cover=self.push_cover,
        )
