"""Subscription rules shared by the three traffic tools."""

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from urllib.parse import urlparse

from sqlalchemy import or_, select

from config import CFG
from db import Offer, Setting, Worker, WorkerOfferLink, begin_sqlite_immediate, session, set_setting
from transition_posts import _text_entity_range, iter_snapshot_urls, normalize_url, utf16_length


SNAPSHOT_KEY = "traffic_link_subscriptions"
GRACE_SECONDS = 3600
SNAPSHOT_MAX_AGE = 180
RESTRICTED = (
    "Без активной подписки TikTok Soft доступны только ваши ссылки из Proxima Hub. "
    "Уберите сторонние ссылки и @имена или продлите подписку."
)
_REFERENCES = re.compile(
    r"(?i)(?<![\w@])(?:"
    r"(?:[a-z][a-z0-9+.-]*://|mailto:)[^\s<>\[\](){}\"']+"
    r"|[\w.+-]+@[\w-]+(?:\.[\w-]+)+"
    r"|(?:(?:[\w-]+\.)+[^\W\d_]{2,63}|(?:[0-9]{1,3}\.){3}[0-9]{1,3})(?::[0-9]+)?"
    r"(?:[/#?][^\s<>\[\](){}\"']*)?"
    r"|@[a-z0-9_]+)"
)


@dataclass(frozen=True)
class LinkAccess:
    active: bool
    grace: bool
    confirmed: bool

    @property
    def existing_allowed(self):
        return self.active or self.grace


def store_subscriptions(subscriptions, *, checked_at=None):
    set_setting(SNAPSHOT_KEY, json.dumps({
        "checked_at": int(time.time()) if checked_at is None else checked_at,
        "subscriptions": subscriptions,
    }, separators=(",", ":")))


def access(s, tg_id, *, timestamp=None):
    if tg_id in CFG.ADMIN_IDS:
        return LinkAccess(True, False, True)
    current = time.time() if timestamp is None else timestamp
    raw = s.scalar(select(Setting.value).where(Setting.key == SNAPSHOT_KEY))
    if not raw:
        return LinkAccess(False, False, False)
    data = json.loads(raw)
    confirmed = 0 <= current - data["checked_at"] <= SNAPSHOT_MAX_AGE
    if not confirmed:
        return LinkAccess(False, False, False)
    expiry = data["subscriptions"].get(str(tg_id), 0)
    return LinkAccess(current < expiry, bool(expiry and expiry <= current < expiry + GRACE_SECONDS), True)


def reference_spans(text):
    for match in _REFERENCES.finditer(text or ""):
        value = match.group().rstrip(".,;:!?…")
        if value:
            yield match.start(), match.start() + len(value), value


def reference_key(value):
    value = str(value or "").strip()
    if value.startswith("@"):
        return value.casefold()
    if "://" not in value and not value.startswith("mailto:"):
        value = "https://" + value
    return normalize_url(value)


def manual_url(raw):
    value = raw.strip()
    if not value or len(value) > 2048 or any(c.isspace() or ord(c) < 32 for c in value):
        return None
    if "://" not in value:
        value = "https://" + value
    try:
        parts = urlparse(value)
        host, port = parts.hostname, parts.port
    except ValueError:
        return None
    if (len(value) > 2048 or parts.scheme not in {"http", "https"} or not host
            or parts.username is not None or parts.password is not None
            or port == 0 or parts.netloc.endswith(":")):
        return None
    return value


def message_link_targets(message):
    for entity in getattr(message, "entities", None) or ():
        if entity.type == "text_link" and entity.url:
            yield entity.url
        elif entity.type == "text_mention" and entity.user:
            yield f"tg://user?id={entity.user.id}"


def known_urls(s, worker_id, *, offers_only=False):
    from offer_tool_links import valid_link
    from platform_access import policy

    rows = s.execute(select(WorkerOfferLink, Offer).join(Offer, Offer.id == WorkerOfferLink.offer_id).where(
        policy(s, worker_id).condition(Offer.id),
        WorkerOfferLink.worker_id == worker_id,
        WorkerOfferLink.is_active.is_(True),
        WorkerOfferLink.revoked_at.is_(None),
    ))
    known = {reference_key(link.invite_link) for link, offer in rows if valid_link(link, worker_id, offer)}
    if offers_only:
        return known
    from funnel_models import FunnelBot, worker_funnels
    for funnel in worker_funnels(s, worker_id):
        bot = s.get(FunnelBot, funnel.bot_id) if funnel.bot_id else None
        if bot and funnel.enabled and bot.status in {"starting", "online", "network"}:
            known.add(reference_key(f"https://t.me/{bot.username.casefold()}"))
    return known


def reply_links_current(s, worker_id, settings, *, include_text):
    from offer_tool_links import known_offer_link, valid_link
    from platform_access import policy

    # For split replies, check the upcoming URL before sending the first text.
    references = {settings["button_url"]}
    if include_text:
        fields = [settings["reply_text"]]
        if settings["use_button"]:
            fields.append(settings["button_text"])
        references.update(value for text in fields for _, _, value in reference_spans(text))
    for value in references:
        known, link, _ = known_offer_link(s, worker_id, value)
        if known and not (link and policy(s, worker_id).accepts(link.offer_id)
                          and valid_link(link, worker_id, s.get(Offer, link.offer_id))):
            return False
    return True


def is_allowed(value, known):
    key = reference_key(value)
    if key in known:
        return True
    if key.startswith("https://t.me/") and "/" not in key[len("https://t.me/"):]:
        name = key.split("/")[-1]
        if re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]*bot", name, flags=re.I):
            return key.casefold() in known
    return False


def allows_input(s, worker, texts=(), urls=(), *, previous_texts=(), previous_urls=()):
    refs = [*urls, *(value for text in texts for _, _, value in reference_spans(text))]
    if not refs:
        return True
    permission = access(s, worker.tg_id)
    if permission.active:
        return True
    known = known_urls(s, worker.id)
    if permission.grace:
        known.update(reference_key(value) for value in previous_urls)
        known.update(reference_key(value) for text in previous_texts for _, _, value in reference_spans(text))
    return all(is_allowed(value, known) for value in refs)


def funnel_permission(s, worker):
    from platform_access import policy

    mode = policy(s, worker.id, tg_id=worker.tg_id).mode
    if not mode.funnels or mode.offer_only:
        return LinkAccess(False, False, True)
    if mode.own:
        return LinkAccess(True, False, True)
    # Installs with no configured link rule keep their previous behaviour.
    return access(s, worker.tg_id)


def funnel_known(s, worker_id):
    from platform_access import policy

    return known_urls(s, worker_id, offers_only=policy(s, worker_id).mode.offer_only)


def funnel_allows(s, worker, texts=(), urls=(), **previous):
    from platform_access import policy

    mode = policy(s, worker.id, tg_id=worker.tg_id).mode
    if not mode.funnels:
        return False
    if mode.own:
        return True
    if not mode.offer_only:
        return allows_input(s, worker, texts, urls, **previous)
    known = funnel_known(s, worker.id)
    refs = [*urls, *(value for text in texts for _, _, value in reference_spans(text))]
    return all(is_allowed(value, known) for value in refs)


def clean_text(text, known):
    spans = [(start, end) for start, end, value in reference_spans(text) if not is_allowed(value, known)]
    if not spans:
        return text
    parts = []
    cursor = 0
    for start, end in spans:
        parts.append(text[cursor:start])
        cursor = end
    parts.append(text[cursor:])
    return "".join(parts).strip()


def clean_funnel_config(config, known):
    from funnel_service import default_config

    defaults = default_config()
    result = dict(config)
    for field in ("intro", "intro_button", "offer_button", "verify_button", "final", "reminder", "success",
                  "start_reminder", "screenshots_reminder", "broadcast"):
        if field in config:
            text = clean_text(config[field], known)
            result[field] = text or (defaults[field] if text != config[field] else text)
    if config.get("custom_url") and not is_allowed(config["custom_url"], known):
        result["custom_url"] = ""
    if "stages" in config:
        result["stages"] = []
        for stage in config["stages"]:
            phrases = [clean_text(phrase, known) for phrase in stage["phrases"]]
            result["stages"].append({
                **stage,
                "text": clean_text(stage["text"], known) or "Выполните этап.",
                "phrases": [phrase for phrase in phrases if phrase],
            })
    return result


def clean_reply_settings(s, worker_id, settings):
    from offer_tool_links import REPLY, known_offer_link

    known = known_urls(s, worker_id)
    button = settings["button_url"]
    url = button
    if button and not is_allowed(button, known) and not known_offer_link(s, worker_id, button)[0]:
        previous = s.scalar(select(Setting.value).where(Setting.key == f"traffic_reply_offer:{worker_id}"))
        url = fallback_offer_url(s, worker_id, REPLY, previous or "")
    text = clean_text(settings["reply_text"], known)
    label = clean_text(settings["button_text"], known)
    empty_reply = "Ссылка на текущий оффер ниже." if url else "Ссылка на оффер пока недоступна."
    return {
        **settings,
        "reply_text": text or (empty_reply if text != settings["reply_text"] else text),
        "button_text": label or ("Открыть ссылку" if label != settings["button_text"] else label),
        "button_url": url,
    }


def remember_reply_offer_url(s, worker_id, current_url):
    if not current_url:
        return
    keys = {reference_key(url) for url in s.scalars(select(WorkerOfferLink.invite_link).where(
        WorkerOfferLink.worker_id == worker_id, WorkerOfferLink.is_active.is_(True),
        WorkerOfferLink.revoked_at.is_(None),
    ))}
    if reference_key(current_url) not in keys:
        return
    key = f"traffic_reply_offer:{worker_id}"
    row = s.scalar(select(Setting).where(Setting.key == key))
    if row is None:
        s.add(Setting(key=key, value=current_url))
    else:
        row.value = current_url


def fallback_offer_url(s, worker_id, slot, preferred="", *, transition_id=None):
    from offer_tool_links import REPLY, assigned_link, valid_link
    from platform_access import policy

    rights = policy(s, worker_id)
    if not (rights.mode.replies if slot == REPLY else rights.mode.transitions):
        return ""
    rows = s.execute(select(WorkerOfferLink, Offer).join(Offer, Offer.id == WorkerOfferLink.offer_id).where(
        WorkerOfferLink.worker_id == worker_id, Offer.is_open.is_(True), rights.condition(Offer.id)
    ).order_by(WorkerOfferLink.id)).all()
    usable = [(link, offer) for link, offer in rows if valid_link(link, worker_id, offer)]
    for link, _ in usable:
        if reference_key(link.invite_link) == reference_key(preferred):
            return link.invite_link
    offer_ids = {offer.id for _, offer in usable}
    if len(offer_ids) == 1:
        link, offer = usable[0]
        assigned = assigned_link(s, worker_id, offer, slot, transition_id=transition_id)
        return (assigned or link).invite_link
    return ""


def _user_reference(entity):
    user_id = (entity.get("user") or {}).get("id") or entity.get("user_id")
    return f"tg://user?id={user_id}" if user_id else "@mention"


def snapshot_references(snapshot):
    yield from iter_snapshot_urls(snapshot, include_mentions=False)
    text = snapshot.get("text") or ""
    yield from (value for _, _, value in reference_spans(text))
    for entity in snapshot.get("entities") or ():
        if entity.get("type") == "text_mention":
            yield _user_reference(entity)
        elif entity.get("type") in {"mention", "email", "phone_number"}:
            span = _text_entity_range(text, entity)
            if span:
                yield text[span[0]:span[1]]

    def rich_references(value):
        if isinstance(value, dict):
            if value.get("type") in {"mention", "text_mention"}:
                yield _user_reference(value)
            for key, child in value.items():
                if key not in {"url", "file_id", "file_unique_id"}:
                    yield from rich_references(child)
        elif isinstance(value, list):
            for child in value:
                yield from rich_references(child)
        elif isinstance(value, str):
            yield from (reference for _, _, reference in reference_spans(value))

    yield from rich_references(snapshot.get("rich_message"))


def clean_snapshot(snapshot, known, offer_url=""):
    text = snapshot.get("text") or ""
    removed = []
    kept_entities = []
    for entity in snapshot.get("entities") or ():
        span = _text_entity_range(text, entity)
        if not span:
            continue
        start, end = span
        kind = entity.get("type")
        if kind in {"url", "mention", "email", "phone_number"} and not is_allowed(text[start:end], known):
            removed.append((start, end))
        else:
            if kind == "text_link" and not is_allowed(entity.get("url"), known):
                continue
            if kind == "text_mention" and not is_allowed(_user_reference(entity), known):
                continue
            kept_entities.append((entity, start, end))
    removed.extend((start, end) for start, end, value in reference_spans(text) if not is_allowed(value, known))
    ranges = []
    for start, end in sorted(removed):
        if ranges and start <= ranges[-1][1]:
            ranges[-1] = (ranges[-1][0], max(end, ranges[-1][1]))
        else:
            ranges.append((start, end))

    def offset(index):
        removed_width = sum(utf16_length(text[start:min(index, end)]) for start, end in ranges if start < index)
        return utf16_length(text[:index]) - removed_width

    parts = []
    start = 0
    for left, right in ranges:
        parts.append(text[start:left])
        start = right
    parts.append(text[start:])
    cleaned = {**snapshot, "text": "".join(parts), "entities": [
        {**entity, "offset": offset(left), "length": offset(right) - offset(left)}
        for entity, left, right in kept_entities if offset(right) > offset(left)
    ]}
    preview_url = (snapshot.get("link_preview_options") or {}).get("url")
    if preview_url and not is_allowed(preview_url, known):
        cleaned["link_preview_options"] = {"is_disabled": True}

    from transition_posts import _iter_nested_urls

    def clean_rich(value, *, human_text=False):
        if isinstance(value, dict):
            kind = value.get("type")
            blocked_mention = kind in {"mention", "text_mention"} and not is_allowed(_user_reference(value), known)
            if blocked_mention or (value.get("url") and not is_allowed(value["url"], known)):
                label = clean_rich(value.get("text", ""), human_text=True)
                return label if kind in {"url", "mention", "text_mention"} else None
            result = {}
            for key, child in value.items():
                cleaned_child = clean_rich(child, human_text=key in {"text", "caption", "title", "label", "credit"})
                if cleaned_child is not None:
                    result[key] = cleaned_child
            return result
        if isinstance(value, list):
            return [item for child in value if (item := clean_rich(child, human_text=human_text)) is not None]
        return clean_text(value, known) if human_text and isinstance(value, str) else value

    if snapshot.get("rich_message"):
        cleaned["rich_message"] = clean_rich(snapshot["rich_message"]) or {}
        if not cleaned["rich_message"].get("blocks"):
            cleaned["rich_message"]["blocks"] = [{"type": "paragraph", "text": "Ссылка на оффер"}]
    markup = snapshot.get("reply_markup") or {}
    rows = [
        [button for button in row if all(is_allowed(url, known) for url in _iter_nested_urls(button))]
        for row in markup.get("inline_keyboard", ())
    ]
    rows = [row for row in rows if row]
    cleaned["reply_markup"] = {"inline_keyboard": rows} if rows else None
    if offer_url and reference_key(offer_url) not in {reference_key(url) for url in iter_snapshot_urls(cleaned)}:
        rows.append([{"text": "Открыть оффер", "url": offer_url}])
        cleaned["reply_markup"] = {"inline_keyboard": rows}
    if cleaned.get("kind") == "text" and not cleaned["text"].strip():
        cleaned["text"] = "Ссылка на оффер" if offer_url else "Ссылка временно недоступна."
    return cleaned


def clean_saved_settings(after_id=0, limit=50):
    from autoresponder_models import ReplyJob, ReplyProfile
    from funnel_models import Funnel, FunnelBroadcast, FunnelTemplate

    with session() as s:
        workers = s.execute(select(Worker.id, Worker.tg_id).where(
            Worker.id > after_id,
            or_(select(Funnel.worker_id).where(Funnel.worker_id == Worker.id).exists(),
                select(ReplyProfile.worker_id).where(ReplyProfile.worker_id == Worker.id).exists()),
        ).order_by(Worker.id).limit(limit)).all()
    for worker_id, tg_id in workers:
        with session() as s, s.begin():
            # Read permission again in the write transaction so renewal can
            # stop cleanup even after the batch has already been selected.
            begin_sqlite_immediate(s)
            permission = access(s, tg_id)
            if not permission.confirmed or permission.existing_allowed:
                continue
            worker = s.get(Worker, worker_id, with_for_update=True)
            if worker is None:
                continue
            from funnel_models import worker_funnels
            from platform_access import policy
            mode = policy(s, worker_id, tg_id=tg_id).mode
            # The subscription cleaner must never rewrite builder-owned templates.
            funnels = [] if not mode.funnels or mode.own or mode.offer_only else worker_funnels(s, worker_id, lock=True)
            template = s.get(FunnelTemplate, worker_id, with_for_update=True)
            known = known_urls(s, worker_id)
            for funnel in funnels:
                cleaned = clean_funnel_config(funnel.config or {}, known)
                if cleaned != funnel.config:
                    cleaned["_external_links_removed_at"] = time.time()
                    funnel.config = cleaned
                    funnel.config_version += 1
                if template:
                    cleaned = clean_funnel_config(template.config or {}, known)
                    if cleaned != template.config:
                        template.config = cleaned
                if funnel.bot_id:
                    broadcast = s.get(FunnelBroadcast, funnel.bot_id, with_for_update=True)
                    if broadcast and broadcast.status == "queued":
                        broadcast.text = clean_text(broadcast.text, known)
            reply = s.get(ReplyProfile, worker_id, with_for_update=True)
            if reply:
                fields = ("reply_text", "button_url", "button_text")
                original = {field: getattr(reply, field) for field in fields}
                cleaned = clean_reply_settings(s, worker_id, original)
                if cleaned != original:
                    for field in fields:
                        setattr(reply, field, cleaned[field])
                    for job in s.scalars(select(ReplyJob).where(
                        ReplyJob.worker_id == worker_id, ReplyJob.status.in_(("queued", "processing")),
                    ).with_for_update(skip_locked=True)):
                        settings = json.loads(job.settings)
                        cleaned_job = clean_reply_settings(s, worker_id, settings)
                        if settings != cleaned_job:
                            job.settings = json.dumps(cleaned_job, ensure_ascii=False)
    return workers[-1][0] if len(workers) == limit else 0


async def maintain_links(bot):
    from hub_bridge import fetch_traffic_link_subscriptions
    from transition_runtime import clean_transition_links

    settings_cursor = transition_cursor = 0
    while True:
        try:
            subscriptions = await fetch_traffic_link_subscriptions() if CFG.HUB_SOFT_URL else {}
            if subscriptions is not None:
                await asyncio.to_thread(store_subscriptions, subscriptions)
                settings_cursor = await asyncio.to_thread(clean_saved_settings, settings_cursor)
                transition_cursor = await clean_transition_links(bot, transition_cursor)
        except Exception:
            logging.exception("Could not synchronize traffic link subscriptions")
        await asyncio.sleep(15)
