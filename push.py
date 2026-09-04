"""Push module: message templates, optional cover image, and per-session delivery.

Consumed by the pollers (todo 6/7/8). Two public entry points:

- :func:`build_chain` turns an event payload into the push content. When the
  AstrBot runtime is available it returns a ``MessageChain`` (text followed by
  at most **one** image: the first of ``payload["images"]``, falling back to
  the single ``payload["cover"]`` URL; extra images are intentionally dropped
  to keep the push short); when it is not (offline tests / T17 smoke) it
  returns a plain ``str``. Callers pass the result straight to
  ``context.send_message(session, chain)`` without caring which type it is.
  Images are downloaded here (Bilibili referer header included) so adapters
  that need local files — Lark uploads images from disk — receive bytes
  (``Comp.Image.fromBytes``) instead of hotlink URLs that the Bilibili CDN
  rejects with 403.
- :func:`send` delivers a prebuilt chain to every ``push_session_ids`` target
  of a subscription, returning a per-session success map and recording
  ``last_push_at`` / ``last_error`` into the runtime ``status`` dict.

Offline strategy: the ``astrbot.api`` imports are guarded so this module stays
importable without AstrBot (``ModuleNotFoundError``/``ImportError`` are caught
and the API symbols become ``None``). :func:`build_chain` then degrades to
plain text. Cover-image construction is additionally wrapped so a failing
download / ``Comp.Image.fromBytes`` (bad URL / network) degrades to text-only
and never aborts a push.
"""

from __future__ import annotations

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


async def _image_from_url(url: str) -> Any:
    """下载远程图片并构造 ``Comp.Image`` 字节组件;失败抛异常(调用方降级)。

    飞书(以及多数)适配器上传图片需要本地文件:改用 ``fromBytes``(base64://)
    后,各平台的 MediaResolver 原生解码,不再依赖「无 Referer 的 URL 直下」,
    根治 B 站防盗链导致的封面丢失。非 http(s) 地址保持原样交给 ``fromURL``。
    """
    if not url.startswith(("http://", "https://")):
        return Comp.Image.fromURL(url)
    try:
        import aiohttp  # 惰性导入:离线自检环境无 aiohttp 也不影响文本推送
    except ImportError as exc:
        raise RuntimeError("aiohttp 未安装，无法下载推送图片") from exc
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url, headers=_image_headers(url)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"图片下载失败（HTTP {resp.status}）: {url}")
            data = await resp.read()
    if not data:
        raise RuntimeError(f"图片下载为空: {url}")
    return Comp.Image.fromBytes(data)


async def build_chain(event_type: str, payload: dict) -> Any:
    """Build the push content for an event type and its payload.

    Returns a ``MessageChain`` when the AstrBot API is importable, otherwise a
    plain ``str`` with the same text (offline tests / T17 smoke rely on this).
    A ``MessageChain`` carries the text plus the optional cover image(s);
    image construction is wrapped in ``try/except`` so any failure (download
    blocked, bad URL, network) degrades to text-only and logs a warning
    instead of aborting the push.

    Args:
        event_type: Event type, forwarded to :func:`text_for`.
        payload: Event payload, as documented in :func:`text_for`. ``images``
            is an optional list of image URLs but **only the first** is ever
            attached to the message chain — extra images are dropped to avoid
            message-length explosion (multi-image dynamics push the first
            image only); ``cover`` (single URL) is accepted as the fallback
            for callers that predate multi-image dynamic pushes. Images are
            downloaded here (with the Bilibili referer header) so platform
            adapters that require local files (Lark) receive bytes instead of
            hotlink URLs. The rendered text always carries the full ``url``
            as the trailing ``链接：`` line (re-appended after truncation),
            so the push keeps the webpage link regardless of image outcome.

    Returns:
        ``MessageChain`` when available, else ``str``. Callers pass this
        straight to ``context.send_message(session, chain)``.
    """
    text = text_for(event_type, payload)
    if not _ASTRBOT_AVAILABLE or MessageChain is None or Comp is None:
        return text
    chain = MessageChain().message(text)
    image_urls = payload.get("images")
    if not isinstance(image_urls, (list, tuple)) or not image_urls:
        # 空列表/缺省统一回退单封面：images 为空时不应丢弃 cover。
        cover = payload.get("cover")
        image_urls = (str(cover),) if cover else ()
    elif len(image_urls) > 1:
        # 消息构造只保留首图：多图动态其余图片丢弃，防止消息长度爆炸
        # （文字完整性不受影响，链接行恒在文本末尾）。
        image_urls = image_urls[:1]
    for raw_url in image_urls:
        if not raw_url:
            continue
        try:
            # 图片固定追加在消息链**尾部**（文字在前）：部分平台（如飞书）对
            # 「文字+图片」混合消息链存在顺序兼容问题，尾部顺序可最大限度
            # 保证文字与图片同时送达；仍不兼容时可经 poll.push_*_cover 关闭。
            image = await _image_from_url(str(raw_url))
            chain.chain.append(image)
        except Exception as exc:  # noqa: BLE001 - 图片失败必须降级而非中断推送
            util.get_logger(__name__).warning(
                "图片下载/构造失败（event=%s, url=%s），跳过该图片: %s",
                event_type,
                raw_url,
                exc,
            )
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
        chain: Anything returned by :func:`build_chain` (``MessageChain`` or
            ``str``) — passed verbatim to ``context.send_message``. Lark
            sessions are handled specially: the chain is split so the text is
            sent first and only the **first image** follows as a second,
            image-only message (see :func:`_send_lark_split`) — this avoids
            the Lark post-message bug that drops the text and leaves images.
        context: The AstrBot ``Context`` (or a fake exposing
            ``async send_message(session, chain) -> bool``).
        status: Runtime status dict keyed by ``sub_id``, holding mutable
            status objects.

    Returns:
        Mapping of ``session -> success``. Invalid sessions are ``False``.
    """
    results: dict[str, bool] = {}
    any_success = False
    last_error: str | None = None
    for session in subscription.push_session_ids:
        try:
            validate_session(session)
        except ValueError as exc:
            util.get_logger(__name__).warning("跳过非法推送会话 %s: %s", session, exc)
            results[session] = False
            if last_error is None:
                last_error = f"非法会话 {session}: {exc}"
            continue
        send_error: Exception | None = None
        try:
            if (
                _is_lark_session(session)
                and MessageChain is not None
                and Comp is not None
            ):
                # 飞书:文字与图片拆成两条消息(先文本、后首图),规避飞书
                # 「文字+图片」混合 post 消息吞文字的问题。
                ok = await _send_lark_split(context, session, chain)
            else:
                ok = bool(await context.send_message(session, chain))
        except Exception as exc:  # noqa: BLE001 - 单会话失败不中断其余会话
            ok = False
            send_error = exc
        results[session] = ok
        if ok:
            util.get_logger(__name__).info(
                "推送成功 → 会话 %s（订阅：%s）", session, subscription.name
            )
            any_success = True
        else:
            reason = (
                f"异常: {send_error}"
                if send_error is not None
                else "平台未找到或目标不可达"
            )
            util.get_logger(__name__).warning(
                "推送失败 → 会话 %s（订阅：%s）: %s",
                session,
                subscription.name,
                reason,
            )
            if last_error is None:
                last_error = f"会话 {session} 发送失败: {reason}"
    if any_success:
        entry = _ensure_status(status, subscription.id)
        entry.last_push_at = util.now_iso()
        entry.last_error = None
    elif last_error is not None:
        entry = _ensure_status(status, subscription.id)
        entry.last_error = last_error
    return results
