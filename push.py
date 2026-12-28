"""Push module: message templates, optional cover image, and per-session delivery.

build_chain renders text and optional images. For Lark targets it defers
downloads until send has delivered the text. Offline callers receive a str.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from string import Formatter
from types import SimpleNamespace
from typing import Any

try:
    from . import util
    from .config import Subscription, validate_session
except ImportError:  # pragma: no cover - 离线裸模块导入（自检脚本）
    import util  # type: ignore[import-not-found]
    from config import Subscription, validate_session  # type: ignore[import-not-found]

try:
    from astrbot.api.message import MessageChain, Comp  # type: ignore[import-not-found]

    _ASTRBOT_AVAILABLE = True
except ImportError:
    try:
        from astrbot.api.event import MessageChain  # type: ignore[import-not-found]
        import astrbot.api.message_components as Comp  # type: ignore[import-not-found]

        _ASTRBOT_AVAILABLE = True
    except ImportError:
        MessageChain = None  # type: ignore[assignment]
        Comp = None  # type: ignore[assignment]
        _ASTRBOT_AVAILABLE = False

#: 事件时间展示时区（固定 UTC+8，中国标准时间，无夏令时）。
_EVENT_TZ = timezone(timedelta(hours=8))

_MAX_TEXT_LEN = 500
"""推送文本的最大长度（字符），超出部分以省略号截断。"""

# 模板占位符即载荷键（``live_on`` 的 ``area_name``/``live_start_time`` 直接
# 作为占位符，渲染结果与任务模板 ``分区：{area}``/``开始：{time}`` 一致）。
# 载荷键与占位符一一对应，缺失键渲染为空字符串，不会抛 ``KeyError``。
_TEMPLATES: dict[str, str] = {
    "live_on": "【B站开播】{name}\n标题：{title}\n分区：{area_name}\n开播时间：{live_start_time}\n链接：{url}",
    "live_off": "【B站下播】{name}\n时长：{duration}\n下播时间：{event_time}\n链接：{url}",
    "live_title": "【B站改标题】{name}\n旧标题：{old_title}\n新标题：{new_title}\n时间：{event_time}\n链接：{url}",
    "dynamic": "【B站动态】{name}{action}\n时间：{event_time}\n{body}\n链接：{url}",
    "collection": "【B站合集更新】{name}\n视频：{video_title}\n合集：{list_name}\n发布时间：{publish_time}\n链接：{url}",
    "alert": "【B站监控告警】{content}",
}


def _coerce(value: Any) -> str:
    """Convert a payload value to text, ``None`` becoming ``""``."""
    return "" if value is None else str(value)


def _template_fields(template: str) -> list[str]:
    """Extract ``format`` placeholder names from a template string."""
    return [name for _, name, _, _ in Formatter().parse(template) if name]


def _truncate(text: str, max_len: int = _MAX_TEXT_LEN) -> str:
    """Truncate ``text`` to ``max_len`` characters, appending an ellipsis."""
    if len(text) <= max_len:
        return text
    return text[: max_len - 1] + "…"


def _fallback_text(event_type: str, payload: dict) -> str:
    """Build the generic text used for unknown event types."""
    name = payload.get("name", event_type)
    parts = [f"【B站更新】{_coerce(name)}"]
    if payload.get("url"):
        parts.append(f"链接：{payload['url']}")
    return "\n".join(parts)


def text_for(event_type: str, payload: dict) -> str:
    """Render the push text for an event type and its payload.

    Args:
        event_type: Event type, one of ``live_on`` / ``live_off`` /
            ``live_title`` / ``dynamic`` / ``collection``, or anything else
            for the generic fallback text.
        payload: Event payload. Required keys per event type (placeholders
            match template placeholders, missing keys render as ``""``):
            - ``live_on``: name, title, area_name, live_start_time, url.
            - ``live_off``: name, duration, event_time, url. ``duration`` 为
              :func:`format_duration` 预格式化的可读时长（``3小时2分26秒``）。
            - ``live_title``: name, old_title, new_title, url.
            - ``dynamic``: name, action, body, event_time, url. ``action`` 为
              动作短语（含尾部冒号，如 ``发布了新动态：``），``body`` 为
              正文 + 类型专属行（由 poller 按 DDBOT news.tmpl 逻辑组装）。
            - ``collection``: name, video_title, list_name, publish_time, url.
            ``images`` (list of URLs, optional) and ``cover`` (single URL,
            optional fallback) are only consumed by :func:`build_chain`.

    Returns:
        The rendered push text. 正文截断到 :data:`_MAX_TEXT_LEN` 字符；若载荷
        携带 ``url`` 且模板含链接行，则**链接永远保留**：正文先截断，链接行
        在末尾补回（截断不再切掉用户最可操作的链接）。
    """
    template = _TEMPLATES.get(event_type)
    if template is None:
        return _truncate(_fallback_text(event_type, payload))
    values = {
        field: _coerce(payload.get(field)) for field in _template_fields(template)
    }
    url = values.get("url") or ""
    body_template = template
    if url and "{url}" in template:
        # 摘除模板自带的链接行：正文截断后再统一补回，保证链接不被截掉
        body_template = template.replace("\n链接：{url}", "")
    truncated = _truncate(body_template.format(**values))
    if url and "{url}" in template:
        return f"{truncated}\n链接：{url}"
    return truncated


def _image_headers(url: str) -> dict[str, str]:
    """构造图片下载请求头:统一 UA + B 站防盗链 Referer。

    B 站图片 CDN(i0.hdslb.com 等)无 ``Referer: https://www.bilibili.com/``
    时通常返回 403;飞书适配器上传图片需要本地文件,下载失败会让封面**静默
    丢失**(仅文字到达)。这里按域名附加 Referer 从源头解决。
    """
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
        )
    }
    if "hdslb.com" in url or "biliimg.com" in url:
        headers["Referer"] = "https://www.bilibili.com/"
    return headers


_MAX_IMAGE_BYTES = 10 * 1024 * 1024
_SEND_TIMEOUT = 30


@dataclass
class _DeferredImages:
    text: str
    urls: list[str]


async def _image_from_url(url: str, session: Any) -> Any:
    if not url.startswith(("http://", "https://")):
        raise ValueError("图片地址不是 HTTP(S)")
    async with session.get(url, headers=_image_headers(url)) as resp:
        if resp.status != 200:
            raise ValueError(f"HTTP {resp.status}")
        data = bytearray()
        async for chunk in resp.content.iter_chunked(65536):
            if len(data) + len(chunk) > _MAX_IMAGE_BYTES:
                raise ValueError("图片超过 10 MiB")
            data.extend(chunk)
    if not data:
        raise ValueError("图片为空")
    return Comp.Image.fromBytes(bytes(data))


async def _images(urls: list[str], first_only: bool) -> list:
    if not urls:
        return []
    import aiohttp

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20)
    ) as session:

        async def load(url):
            try:
                return await _image_from_url(url, session)
            except Exception as exc:
                util.get_logger(__name__).warning("跳过图片 %s: %s", url, exc)
                return None

        images = []
        width = 1 if first_only else 3
        for i in range(0, len(urls), width):
            batch = await asyncio.gather(*(load(url) for url in urls[i : i + width]))
            images.extend(x for x in batch if x is not None)
            if images and first_only:
                break
        return images


async def build_chain(event_type: str, payload: dict) -> Any:
    """Build a message or defer images for text-first Lark delivery via send."""
    text = text_for(event_type, payload)
    if not _ASTRBOT_AVAILABLE or MessageChain is None or Comp is None:
        return text
    urls = payload.get("images")
    if not isinstance(urls, (list, tuple)) or not urls:
        urls = [payload.get("cover")]
    urls = list(dict.fromkeys(str(u) for u in urls if u))
    if urls and any(_is_lark_session(s) for s in payload.get("_targets", ())):
        return _DeferredImages(text, urls)
    chain = MessageChain().message(text)
    chain.chain.extend(await _images(urls, False))
    return chain


def _ensure_status(status: dict[str, Any], sub_id: str) -> Any:
    """Return the mutable status entry for ``sub_id``, creating a minimal one.

    The status dict is owned by the caller (main.py scheduler, T10) and maps
    ``sub_id`` to a mutable object exposing ``last_push_at`` / ``last_error``
    attributes. When the entry does not exist yet, a :class:`SimpleNamespace`
    with both attributes set to ``None`` is inserted.
    """
    entry = status.get(sub_id)
    if entry is None:
        entry = SimpleNamespace(last_push_at=None, last_error=None)
        status[sub_id] = entry
    return entry


def format_event_time(timestamp: Any) -> str:
    """把 epoch 时间戳格式化为可读的 UTC+8（中国标准时间）；非法/非正值返回空串。

    Args:
        timestamp: epoch 秒（int/float/数字字符串均可）。

    Returns:
        ``YYYY-MM-DD HH:MM:SS``（UTC+8）字符串；无法解析时返回空串。
    """
    try:
        ts = int(timestamp)
    except (TypeError, ValueError):
        return ""
    if ts <= 0:
        return ""
    try:
        return datetime.fromtimestamp(ts, tz=_EVENT_TZ).strftime("%Y-%m-%d %H:%M:%S")
    except (OSError, OverflowError, ValueError):
        return ""


def format_duration(seconds: Any) -> str:
    """把秒数格式化为可读时长 ``X小时Y分Z秒``（零值单位省略）。

    下播推送的「时长」用本函数预格式化（模板为纯 ``str.format``，无法在
    模板内换算），避免用户收到 ``时长：10946`` 这种原始秒数。

    Args:
        seconds: 秒数（int/float/数字字符串均可）。

    Returns:
        ``X小时Y分Z秒`` 形式的可读时长；非法/非正值返回空串。
    """
    try:
        total = int(seconds)
    except (TypeError, ValueError):
        return ""
    if total <= 0:
        return ""
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    parts: list[str] = []
    if hours:
        parts.append(f"{hours}小时")
    if minutes:
        parts.append(f"{minutes}分")
    if secs or not parts:
        parts.append(f"{secs}秒")
    return "".join(parts)


#: 飞书(Lark)平台会话前缀:适配器平台 id 形如 ``lark`` / ``lark-xxx``。
_LARK_PLATFORM_PREFIX: str = "lark"


def _is_lark_session(session: str) -> bool:
    """判断会话是否属于飞书平台(platform 段以 ``lark`` 开头)。"""
    return session.split(":", 1)[0].startswith(_LARK_PLATFORM_PREFIX)


def _split_lark_chain(chain: Any) -> tuple[Any, Any | None]:
    """把消息链拆成 ``(纯文本链, 首图链)``;无图片时返回 ``(chain, None)``。

    飞书对「文字+图片」混合 post 消息存在兼容问题(线上曾出现文字被吞、
    只剩图片);拆分后文字与图片**分两条消息**发送,且仅保留**第一张**图片,
    其余图片丢弃(多图动态在飞书只显示首图)。非 MessageChain(离线纯文本)
    或无图片的链原样返回,不拆分。
    """
    chain_list = getattr(chain, "chain", None)
    if not isinstance(chain_list, list) or Comp is None or MessageChain is None:
        return chain, None
    texts: list[str] = []
    first_image: Any | None = None
    for comp in chain_list:
        if isinstance(comp, Comp.Plain):
            texts.append(str(comp.text))
        elif isinstance(comp, Comp.Image) and first_image is None:
            first_image = comp
    if first_image is None:
        return chain, None
    text_chain = MessageChain().message("".join(texts))
    image_chain = MessageChain()
    image_chain.chain.append(first_image)
    return text_chain, image_chain


async def _send_lark_split(context: Any, session: str, chain: Any) -> bool:
    """飞书会话的拆分发送:先推纯文本,再把首图作为第二条消息推送。

    两条都成功才算成功(任一失败返回 False,由调用方走重试;重试会重复
    文本消息,属可接受的轻微重复)。
    """
    text_chain, image_chain = _split_lark_chain(chain)
    ok_text = bool(await context.send_message(session, text_chain))
    if image_chain is None:
        return ok_text
    ok_image = bool(await context.send_message(session, image_chain))
    return ok_text and ok_image


async def send(
    subscription: Subscription,
    chain: Any,
    context: Any,
    status: dict[str, Any],
) -> dict[str, bool]:
    """Deliver ``chain`` to every push session of ``subscription``.

    Each session is validated with :func:`validate_session` first; invalid
    sessions are skipped, logged, and recorded as ``False`` without raising.
    Every per-session outcome is logged (info on success, warning on failure),
    and failures (send exception, platform not found) never propagate out of
    this function — they are logged and reflected in the result map.

    Status bookkeeping (``status`` maps ``sub_id`` to a mutable object):
    - Any session success sets ``last_push_at`` to the current UTC ISO-8601
      time and clears ``last_error``.
    - All sessions failing records a ``last_error`` string.
    - A missing entry is created on demand (see :func:`_ensure_status`).

    Args:
        subscription: The subscription whose ``push_session_ids`` to target.
        chain: A MessageChain, offline string, or deferred Lark message.
        context: The AstrBot ``Context`` (or a fake exposing
            ``async send_message(session, chain) -> bool``).
        status: Runtime status dict keyed by ``sub_id``, holding mutable
            status objects.

    Returns:
        Mapping of ``session -> success``. Invalid sessions are ``False``.
    """
    targets = list(dict.fromkeys(subscription.push_session_ids))
    limit = asyncio.Semaphore(4)

    async def submit(session, body):
        try:
            validate_session(session)
            async with limit:
                if _is_lark_session(session) and not isinstance(chain, _DeferredImages):
                    send_one = _send_lark_split(context, session, body)
                else:
                    send_one = context.send_message(session, body)
                return bool(await asyncio.wait_for(send_one, timeout=_SEND_TIMEOUT))
        except Exception as exc:
            util.get_logger(__name__).warning("会话 %s 发送异常: %s", session, exc)
            return False

    async def batch(sessions, body):
        return dict(
            zip(sessions, await asyncio.gather(*(submit(s, body) for s in sessions)))
        )

    if isinstance(chain, _DeferredImages):
        lark = [s for s in targets if _is_lark_session(s)]
        others = [s for s in targets if not _is_lark_session(s)]
        results = await batch(lark, MessageChain().message(chain.text))
        images = await _images(chain.urls, not others)
        if images:
            image_chain = MessageChain()
            image_chain.chain.append(images[0])
            results.update(await batch([s for s in lark if results[s]], image_chain))
        if others:
            mixed = MessageChain().message(chain.text)
            mixed.chain.extend(images)
            results.update(await batch(others, mixed))
    else:
        results = await batch(targets, chain)
    logger = util.get_logger(__name__)
    for session, ok in results.items():
        if ok:
            logger.info("推送成功 → 会话 %s（订阅：%s）", session, subscription.name)
        else:
            logger.warning("推送失败 → 会话 %s（订阅：%s）", session, subscription.name)
    entry = _ensure_status(status, subscription.id)
    if any(results.values()):
        entry.last_push_at = util.now_iso()
        entry.last_error = None
    elif results:
        entry.last_error = "会话发送失败: " + ", ".join(results)
    return results
