"""轮询订阅，首轮静默初始化，后续按条目去重并持久化待投递消息。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any

from .delivery import deliver

try:
    from .. import util
    from ..config import Subscription
    from ..db import Database
    from ..push import format_event_time
    from ..repository import BiliError, BiliRepository
except ImportError:  # pragma: no cover - 离线裸模块导入（自检脚本）
    import util  # type: ignore[import-not-found]
    from config import Subscription  # type: ignore[import-not-found]
    from db import Database  # type: ignore[import-not-found]
    from push import format_event_time  # type: ignore[import-not-found]
    from repository import BiliError, BiliRepository  # type: ignore[import-not-found]

#: 每页拉取条数（计划规定 ps=20）。
_PAGE_SIZE: int = 20
#: 单轮扫描的页数上限（防失控：ps=20 × 50 页 = 1000 条，远超实际合集规模；
#: 触上限记告警停止翻页，避免超大/异常合集每轮全量翻页造成请求风暴触发风控）。
_MAX_PAGES: int = 50
#: seed 标志所在持久化表（v2 代标记：解析缺陷修复后强制重 seed，避免洪水推送）。
_SEED_TABLE: str = "collection_state_v2"


class CollectionPoller:
    """合集订阅轮询器：检测并推送合集新增视频。

    Args:
        subscription: 规范化后的 collection 订阅（uid/list_id/series_type 非空）。
        repo: :class:`BiliRepository` 实现（或测试 fake）。
        db: 数据层 :class:`Database`（已 init）。
        build_chain: ``push.build_chain``（event_type, payload -> str|MessageChain）。
        send: ``push.send``（subscription, chain, context, status -> dict[str, bool]）。
        context: AstrBot Context（或暴露 ``async send_message(session, chain) -> bool``
            的 fake）。
        status: main.py 持有的 runtime status dict（按 sub_id，可变对象）。
        retry_counts: main.py 持有的重试计数 dict（``{sub_id: {bvid: n}}``），
            仅供运行时查看，重试状态以数据库为准。
        logger: 显式 logger；缺省用插件统一 logger。
        acquire: 每轮轮询开始前调用的异步取牌函数（调度器注入令牌桶，
            per-poll 限速）；缺省为无操作，行为不变。
        push_cover: 是否在推送中携带封面图片（``poll.push_collection_cover``）；
            部分平台（如飞书）图文混合消息存在兼容问题时关闭以仅推送文字。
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
        self.push_cover = push_cover
        self._logger = logger if logger is not None else util.get_logger(__name__)
        self.error_count = 0

    async def poll(self) -> None:
        """执行一轮合集扫描；仓库/未知异常记录错误状态后吞掉，不向上抛出。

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
            self._record_error(exc, "合集轮询")
            self._logger.warning(
                "合集轮询失败（sub=%s, list_id=%s）: %s",
                self.subscription.name,
                self.subscription.list_id,
                exc,
            )
        except Exception as exc:  # noqa: BLE001 - 轮询任务不允许未捕获异常
            self._record_error(exc, "合集轮询")
            self._logger.error(
                "合集轮询异常（sub=%s）: %s",
                self.subscription.name,
                exc,
                exc_info=True,
            )

    def _record_error(self, exc: Exception, where: str) -> None:
        """记录轮询错误：写 ``status[sub_id].last_error`` 并递增 ``error_count``。

        与 LivePoller 同款信号：调度器据此累计连续失败、指数退避并自动禁用；
        缺失修复前合集错误对调度器完全不可见。
        """
        self.error_count += 1
        entry = self.status.get(self.subscription.id)
        if entry is None:
            entry = SimpleNamespace(last_push_at=None, last_error=None)
            self.status[self.subscription.id] = entry
        entry.last_error = f"{where}: {exc}"

    async def _poll_once(self) -> None:
        sub = self.subscription
        if sub.uid is None or sub.list_id is None or sub.series_type is None:
            self._logger.warning(
                "合集订阅缺少 uid/list_id/series_type，跳过: %s", sub.name
            )
            return
        pages = await self._fetch_all_pages(sub)
        seed = not await self.db.get_seeded(_SEED_TABLE, sub.id)
        known = await self.db.known_ids(sub.id, sub.type)
        records = {}
        for list_name, items in pages:
            for item in items:
                key = str(item.get("bvid") or "")
                if key and key not in known and key not in records:
                    records[key] = (
                        None,
                        None if seed else self._payload(sub, list_name, item),
                    )
        await self.db.stage_feed(sub, records, seed, None)

    async def _fetch_all_pages(
        self, sub: Subscription
    ) -> list[tuple[str, list[dict[str, Any]]]]:
        """从 pn=1 全量翻页拉取（ps=20），返回 ``(list_name, items)`` 列表。

        合集有限：``len(items) < ps``、空页或响应缺 ``archives`` 即停止；另设
        :data:`_MAX_PAGES` 页数上限防失控（超大/异常合集每轮全量翻页会引发
        请求风暴触发风控 -412），触上限记告警并停止。
        """
        pages: list[tuple[str, list[dict[str, Any]]]] = []
        pn = 1
        while True:
            resp = await self.repo.get_videos(
                sub.uid, sub.list_id, sub.series_type, pn, _PAGE_SIZE
            )
            list_name = self._resolve_list_name(resp, sub)
            archives = resp.get("archives")
            if not isinstance(archives, list):
                pages.append((list_name, []))
                break
            pages.append((list_name, archives))
            if len(archives) < _PAGE_SIZE:
                break
            if pn >= _MAX_PAGES:
                self._logger.warning(
                    "合集扫描已达 %d 页上限，停止翻页（可能为超大合集，"
                    "超出部分的新视频本轮不检测）: sub=%s list_id=%s",
                    _MAX_PAGES,
                    sub.name,
                    sub.list_id,
                )
                break
            pn += 1
        return pages

    @staticmethod
    def _resolve_list_name(resp: dict[str, Any], sub: Subscription) -> str:
        """从响应 ``meta.name`` 解析合集名；缺失时回退订阅名。"""
        meta = resp.get("meta")
        name = meta.get("name") if isinstance(meta, dict) else None
        return str(name) if name else sub.name

    def _payload(
        self, sub: Subscription, list_name: str, item: dict[str, Any]
    ) -> dict[str, Any]:
        """构造 collection 推送载荷（缺失键防御；封面按 push_cover 开关携带）。

        封面位于载荷的 ``cover`` 字段，由 ``push.build_chain`` 追加到消息链
        **尾部**（文字在前），规避部分平台图文顺序兼容问题。
        """
        bvid = item.get("bvid", "")
        cover = item.get("pic")
        payload: dict[str, Any] = {
            "name": sub.name,
            "video_title": str(item.get("title") or ""),
            "list_name": list_name,
            "publish_time": format_event_time(
                item.get("pubdate", item.get("pub_time"))
            ),
            "url": f"https://www.bilibili.com/video/{bvid}",
        }
        if self.push_cover and cover:
            payload["cover"] = str(cover)
        return payload
