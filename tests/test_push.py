"""推送模板 / 时间格式化单元测试。

离线测试（无 AstrBot 运行时）验证三类推送模板均携带详细事件时间，
``format_event_time`` 对 epoch 时间戳的格式化与非法值兜底，以及
``push.send`` 逐会话记录推送结果日志。
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from config import Subscription
from push import format_duration, format_event_time, send, text_for

#: 与 push._EVENT_TZ 保持一致的测试时区（UTC+8）。
_TZ = timezone(timedelta(hours=8))


def test_format_event_time_formats_epoch_to_cst_seconds() -> None:
    """epoch 秒 → ``YYYY-MM-DD HH:MM:SS``（UTC+8）。"""
    ts = 1_700_000_000
    expected = datetime.fromtimestamp(ts, tz=_TZ).strftime("%Y-%m-%d %H:%M:%S")
    assert format_event_time(ts) == expected
    assert format_event_time(str(ts)) == expected  # 数字字符串同样可解析


def test_format_event_time_invalid_returns_empty() -> None:
    """非法 / 非正值时间戳返回空串。"""
    assert format_event_time(None) == ""
    assert format_event_time("abc") == ""
    assert format_event_time(0) == ""
    assert format_event_time(-1) == ""


def test_format_duration_readable() -> None:
    """秒数 → 可读时长（零值单位省略），非法/非正值返回空串。"""
    assert format_duration(10946) == "3小时2分26秒"
    assert format_duration(3600) == "1小时"
    assert format_duration(1800) == "30分"
    assert format_duration(45) == "45秒"
    assert format_duration("3661") == "1小时1分1秒"
    assert format_duration(0) == ""
    assert format_duration(-5) == ""
    assert format_duration(None) == ""
    assert format_duration("abc") == ""


def test_live_on_template_renders_start_time() -> None:
    text = text_for(
        "live_on",
        {
            "name": "主播",
            "title": "标题",
            "area_name": "分区",
            "live_start_time": "2023-11-14 22:13:20",
            "url": "https://live.bilibili.com/1",
        },
    )
    assert "【B站开播】" in text
    assert "开播时间：2023-11-14 22:13:20" in text


def test_live_off_template_renders_event_time() -> None:
    text = text_for(
        "live_off",
        {
            "name": "主播",
            "duration": format_duration(10946),
            "event_time": "2023-11-14 22:13:20",
            "url": "https://live.bilibili.com/1",
        },
    )
    assert "【B站下播】" in text
    assert "时长：3小时2分26秒" in text
    assert "下播时间：2023-11-14 22:13:20" in text


def test_dynamic_template_renders_event_time() -> None:
    text = text_for(
        "dynamic",
        {
            "name": "UP",
            "action": "发布了新动态：",
            "body": "内容",
            "event_time": "2023-11-14 22:13:20",
            "url": "https://t.bilibili.com/1",
        },
    )
    assert "【B站动态】" in text
    assert "UP发布了新动态：" in text
    assert "内容" in text
    assert "时间：2023-11-14 22:13:20" in text


def test_collection_template_renders_publish_time() -> None:
    text = text_for(
        "collection",
        {
            "name": "合集订阅",
            "video_title": "视频",
            "list_name": "列表",
            "publish_time": "2023-11-14 22:13:20",
            "url": "https://www.bilibili.com/video/BV1",
        },
    )
    assert "【B站合集更新】" in text
    assert "发布时间：2023-11-14 22:13:20" in text


def test_truncation_keeps_url_at_end() -> None:
    """超长正文截断后，链接仍完整保留在消息末尾（不再被截掉）。"""

    text = text_for(
        "dynamic",
        {
            "name": "UP",
            "action": "发布了新动态：",
            "body": "很" * 1000,
            "event_time": "2023-11-14 22:13:20",
            "url": "https://t.bilibili.com/1",
        },
    )
    assert text.endswith("链接：https://t.bilibili.com/1")
    assert text.count("链接：") == 1  # 链接行不重复
    body = text.rsplit("\n链接：", 1)[0]
    assert len(body) <= 500  # 正文截断到上限，链接不计入


def test_truncation_keeps_url_for_live_on() -> None:
    """开播推送（live_on）超长标题同样保留链接。"""

    text = text_for(
        "live_on",
        {
            "name": "主播",
            "title": "标" * 1000,
            "area_name": "分区",
            "live_start_time": "2023-11-14 22:13:20",
            "url": "https://live.bilibili.com/1",
        },
    )
    assert text.endswith("链接：https://live.bilibili.com/1")
    body = text.rsplit("\n链接：", 1)[0]
    assert len(body) <= 500


def test_short_text_unaffected_by_url_reappend() -> None:
    """短文本：链接行仅出现一次、内容不变形。"""

    text = text_for(
        "dynamic",
        {
            "name": "UP",
            "action": "发布了新动态：",
            "body": "短内容",
            "event_time": "2023-11-14 22:13:20",
            "url": "https://t.bilibili.com/1",
        },
    )
    assert text.endswith("链接：https://t.bilibili.com/1")
    assert text.count("链接：") == 1
    assert "短内容" in text


def test_build_chain_empty_images_falls_back_to_cover(monkeypatch) -> None:
    """``images`` 为空列表时回退单封面 ``cover``（不丢图）。"""

    import push as push_mod

    captured: list[str] = []

    class _FakeChain:
        def __init__(self) -> None:
            self.chain = captured

        def message(self, text: str) -> "_FakeChain":
            captured.append(f"TEXT:{text}")
            return self

    async def _fake_image_from_url(url: str) -> str:
        return f"IMG:{url}"

    monkeypatch.setattr(push_mod, "_ASTRBOT_AVAILABLE", True)
    monkeypatch.setattr(push_mod, "MessageChain", _FakeChain)
    monkeypatch.setattr(push_mod, "Comp", object)  # 非 None 占位
    monkeypatch.setattr(push_mod, "_image_from_url", _fake_image_from_url)

    async def scenario() -> None:
        await push_mod.build_chain(
            "live_on",
            {
                "name": "主播",
                "title": "标题",
                "area_name": "分区",
                "live_start_time": "2023-11-14 22:13:20",
                "url": "https://live.bilibili.com/1",
                "images": [],
                "cover": "https://example.com/c.jpg",
            },
        )
        assert "IMG:https://example.com/c.jpg" in captured

    asyncio.run(scenario())


def test_build_chain_cover_missing_no_image(monkeypatch) -> None:
    """无 images 且无 cover → 纯文本链，不附加图片。"""

    import push as push_mod

    captured: list[str] = []

    class _FakeChain:
        def __init__(self) -> None:
            self.chain = captured

        def message(self, text: str) -> "_FakeChain":
            captured.append(f"TEXT:{text}")
            return self

    async def _fake_image_from_url(url: str) -> str:
        return f"IMG:{url}"

    monkeypatch.setattr(push_mod, "_ASTRBOT_AVAILABLE", True)
    monkeypatch.setattr(push_mod, "MessageChain", _FakeChain)
    monkeypatch.setattr(push_mod, "Comp", object)  # 非 None 占位
    monkeypatch.setattr(push_mod, "_image_from_url", _fake_image_from_url)

    async def scenario() -> None:
        await push_mod.build_chain(
            "live_on",
            {
                "name": "主播",
                "title": "标题",
                "area_name": "分区",
                "live_start_time": "2023-11-14 22:13:20",
                "url": "https://live.bilibili.com/1",
            },
        )
        assert all(not item.startswith("IMG:") for item in captured)

    asyncio.run(scenario())


def test_build_chain_multi_images_keeps_first_and_url(monkeypatch) -> None:
    """多图载荷只构造首图（防消息长度爆炸），且文本恒携带完整网页链接。"""

    import push as push_mod

    captured: list[str] = []

    class _FakeChain:
        def __init__(self) -> None:
            self.chain = captured

        def message(self, text: str) -> "_FakeChain":
            captured.append(f"TEXT:{text}")
            return self

    async def _fake_image_from_url(url: str) -> str:
        return f"IMG:{url}"

    monkeypatch.setattr(push_mod, "_ASTRBOT_AVAILABLE", True)
    monkeypatch.setattr(push_mod, "MessageChain", _FakeChain)
    monkeypatch.setattr(push_mod, "Comp", object)  # 非 None 占位
    monkeypatch.setattr(push_mod, "_image_from_url", _fake_image_from_url)

    async def scenario() -> None:
        await push_mod.build_chain(
            "dynamic",
            {
                "name": "UP",
                "action": "发布了新动态：",
                "body": "正文",
                "event_time": "2026-08-25 12:00:00",
                "url": "https://t.bilibili.com/9",
                "images": [
                    "https://x/1.jpg",
                    "https://x/2.jpg",
                    "https://x/3.jpg",
                ],
            },
        )
        imgs = [item for item in captured if item.startswith("IMG:")]
        assert imgs == ["IMG:https://x/1.jpg"]  # 仅首图，其余丢弃
        texts = [item for item in captured if item.startswith("TEXT:")]
        assert len(texts) == 1
        assert texts[0].endswith("链接：https://t.bilibili.com/9")  # 链接完整

    asyncio.run(scenario())


def test_image_headers_bilibili_referer() -> None:
    """B 站图片 CDN 附加防盗链 Referer；其余域名仅 UA。"""

    import push as push_mod

    for url in (
        "https://i0.hdslb.com/bfs/archive/abc.jpg",
        "https://i1.hdslb.com/bfs/live/abc.jpg",
        "https://example.biliimg.com/x.jpg",
    ):
        assert push_mod._image_headers(url)["Referer"] == "https://www.bilibili.com/"
    assert "Referer" not in push_mod._image_headers("https://example.com/c.jpg")
    assert "User-Agent" in push_mod._image_headers("https://example.com/c.jpg")


# --------------------------------------------------------------------------
# 飞书(Lark)拆分发送:文字与图片分两条消息,仅保留首图
# --------------------------------------------------------------------------


def test_is_lark_session() -> None:
    """platform 段以 ``lark`` 开头判定为飞书会话。"""

    import push as push_mod

    assert push_mod._is_lark_session("lark-安心院:GroupMessage:oc_1") is True
    assert push_mod._is_lark_session("lark:GroupMessage:1") is True
    assert push_mod._is_lark_session("aiocqhttp:GroupMessage:123") is False
    assert push_mod._is_lark_session("telegram:GroupMessage:1") is False


def test_split_lark_chain_text_and_first_image_only(monkeypatch) -> None:
    """拆分为 (纯文本链, 首图链):其余图片丢弃;无图片/纯文本原样返回。"""

    import push as push_mod

    class _Plain:
        def __init__(self, text: str) -> None:
            self.text = text

    class _Image:
        def __init__(self, url: str) -> None:
            self.url = url

    class _Comp:
        Plain = _Plain
        Image = _Image

    class _Chain:
        def __init__(self) -> None:
            self.chain: list = []

        def message(self, text: str) -> "_Chain":
            self.chain.append(_Plain(text))
            return self

    monkeypatch.setattr(push_mod, "MessageChain", _Chain)
    monkeypatch.setattr(push_mod, "Comp", _Comp)

    chain = _Chain()
    chain.chain = [_Plain("文字"), _Image("https://x/1.jpg"), _Image("https://x/2.jpg")]
    text_chain, image_chain = push_mod._split_lark_chain(chain)
    assert [c.text for c in text_chain.chain] == ["文字"]
    assert [c.url for c in image_chain.chain] == ["https://x/1.jpg"]  # 仅首图

    no_image = _Chain()
    no_image.chain = [_Plain("纯文本")]
    assert push_mod._split_lark_chain(no_image) == (no_image, None)

    assert push_mod._split_lark_chain("离线文本") == ("离线文本", None)


def test_send_lark_splits_two_messages() -> None:
    """飞书会话拆两条消息(先文本、后首图);其他平台保持单条原链。"""

    async def scenario() -> None:
        import push as push_mod

        class _Plain:
            def __init__(self, text: str) -> None:
                self.text = text

        class _Image:
            def __init__(self, url: str) -> None:
                self.url = url

        class _Comp:
            Plain = _Plain
            Image = _Image

        class _Chain:
            def __init__(self) -> None:
                self.chain: list = []

            def message(self, text: str) -> "_Chain":
                self.chain.append(_Plain(text))
                return self

        orig_mc, orig_comp = push_mod.MessageChain, push_mod.Comp
        push_mod.MessageChain, push_mod.Comp = _Chain, _Comp
        try:
            sent: list[tuple[str, Any]] = []

            class _Ctx:
                async def send_message(self, session: str, chain: Any) -> bool:
                    sent.append((session, chain))
                    return True

            chain = _Chain()
            chain.chain = [
                _Plain("文字"),
                _Image("https://x/1.jpg"),
                _Image("https://x/2.jpg"),
            ]
            sub = Subscription(
                id="s",
                type="dynamic",
                name="n",
                uid=1,
                push_session_ids=[
                    "lark-安心院:GroupMessage:oc_1",
                    "aiocqhttp:GroupMessage:1",
                ],
            )
            results = await push_mod.send(sub, chain, _Ctx(), {})
            assert results["lark-安心院:GroupMessage:oc_1"] is True
            assert results["aiocqhttp:GroupMessage:1"] is True
            lark_sends = [c for s, c in sent if s.startswith("lark")]
            other_sends = [c for s, c in sent if not s.startswith("lark")]
            assert len(lark_sends) == 2  # 文本 + 首图,两条独立消息
            assert [x.text for x in lark_sends[0].chain] == ["文字"]
            assert [x.url for x in lark_sends[1].chain] == ["https://x/1.jpg"]
            assert len(other_sends) == 1  # 其他平台保持原链单条
        finally:
            push_mod.MessageChain, push_mod.Comp = orig_mc, orig_comp

    asyncio.run(scenario())


def test_send_logs_per_session_results() -> None:
    """``push.send`` 逐会话记录推送结果日志（成功 info / 失败 warning）。"""

    class _RecordHandler(logging.Handler):
        def __init__(self) -> None:
            super().__init__()
            self.records: list[logging.LogRecord] = []

        def emit(self, record: logging.LogRecord) -> None:
            self.records.append(record)

    class _Ctx:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def send_message(self, session: str, chain: Any) -> bool:
            del chain
            self.sent.append(session)
            return session.endswith(":ok")

    async def scenario() -> None:
        handler = _RecordHandler()
        logger = logging.getLogger("push")
        logger.handlers.clear()
        logger.setLevel(logging.INFO)
        logger.addHandler(handler)
        try:
            sub = Subscription(
                id="s1",
                type="live",
                name="测试订阅",
                uid=1,
                push_session_ids=[
                    "aiocqhttp:GroupMessage:ok",
                    "aiocqhttp:GroupMessage:fail",
                ],
            )
            ctx = _Ctx()
            results = await send(sub, "测试链", ctx, {})
            assert results == {
                "aiocqhttp:GroupMessage:ok": True,
                "aiocqhttp:GroupMessage:fail": False,
            }
            assert ctx.sent == [
                "aiocqhttp:GroupMessage:ok",
                "aiocqhttp:GroupMessage:fail",
            ]
            infos = [
                r.getMessage() for r in handler.records if r.levelno == logging.INFO
            ]
            warns = [
                r.getMessage() for r in handler.records if r.levelno == logging.WARNING
            ]
            assert any(
                "推送成功" in m and "aiocqhttp:GroupMessage:ok" in m for m in infos
            )
            assert any(
                "推送失败" in m and "aiocqhttp:GroupMessage:fail" in m for m in warns
            )
        finally:
            logger.removeHandler(handler)

    asyncio.run(scenario())
