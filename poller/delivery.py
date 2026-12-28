"""Durable per-session retries for dynamic and collection notifications."""

from dataclasses import replace
from typing import Any

MAX_ROUNDS = 3


async def deliver(poller: Any) -> None:
    sub = poller.subscription
    counts = poller.retry_counts.setdefault(sub.id, {})
    for key, payload, sessions, tries in await poller.db.pending(sub.id):
        targets = [s for s in sessions if s in sub.push_session_ids]
        if targets:
            try:
                chain = await poller.build_chain(
                    sub.type, dict(payload, _targets=targets)
                )
                results = await poller.send(
                    replace(sub, push_session_ids=targets),
                    chain,
                    poller.context,
                    poller.status,
                )
                targets = [s for s in targets if not results.get(s)]
            except Exception as exc:
                poller._record_error(exc, "投递失败")
                poller._logger.exception("投递异常 sub=%s item=%s", sub.id, key)
            tries += 1
        if targets and tries >= MAX_ROUNDS:
            poller._logger.warning(
                "推送连续 %d 轮失败，已标记为已见不再重试: sub=%s item=%s sessions=%s",
                tries,
                sub.id,
                key,
                targets,
            )
            targets = []
        await poller.db.finish_delivery(sub.id, key, targets, tries)
        if targets:
            counts[key] = tries
        else:
            counts.pop(key, None)
