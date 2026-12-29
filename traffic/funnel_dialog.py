"""Private Telegram dialogue for viewers and the connected funnel's owner."""

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html import escape
import json
import re
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest, TelegramNotFound
from aiogram.types import CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import func, select, update

from db import Offer, Worker, WorkerOfferLink, begin_sqlite_immediate, session
from funnel_editor import (
    comment_issue, comment_issues, content_warning, default_comment, default_words, replace_words, style_post, word_block,
)
from funnel_models import bot_funnel, FunnelEvent
from funnel_metrics import activity, period_rows, record_action, reachable
from funnel_models import FunnelBot, FunnelBroadcast, FunnelExposure, FunnelMedia, FunnelOutbox, FunnelTemplate, FunnelViewer
from funnel_service import (
    apply_template, load_template, save_template, template_payload,
    MAX_PHRASE_LENGTH, MAX_STAGE_PHRASES, STAGE_VARIANTS, available, default_config, offer_action_done,
    destination, parse_phrases, present, route, settings, stage_variants, utcnow, viewer_offer_id,
)
from platform_access import DESTINATION, policy
from traffic_link_policy import (
    funnel_permission, funnel_allows as allows_input, clean_funnel_config, funnel_known as known_urls, manual_url, reference_key,
    reference_spans,
)


RESTRICTED = "Пока недоступно. Используйте разрешённую ссылку из карточки бота."


def keyboard(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label, style=style[0] if style else None,
                              **({"url": data} if data.startswith(("https://", "http://")) else {"callback_data": data}))
         for label, data, *style in row]
        for row in rows if row
    ])


def render(template, **values):
    return re.sub(r"\{(offer_link|offer_action|transit|transit_handle|transit_line|comment|tasks_hint|tasks_button)\}",
                  lambda m: values.get(m[1], ""), template).strip()


_CODE_LINE = re.compile(r"((?:[1-9]|10)\. )?<code>(.+)</code>")
_COMMENT_SLOT = re.compile(r'«\{comment\}»|"\{comment\}"|\*\*\{comment\}\*\*|\{comment\}')


def display_text(value):
    # Only entire generated lines become code. Never pass through user HTML,
    # and keep emphasis markers inside a copyable phrase literal.
    rendered = []
    for line in value.split("\n"):
        match = _CODE_LINE.fullmatch(line)
        if match:
            rendered.append(f"{match[1] or ''}<code>{escape(match[2], quote=False)}</code>")
        else:
            rendered.append(re.sub(r"\*\*([^*\n]+)\*\*", r"<b>\1</b>", escape(line, quote=False)))
    return "\n".join(rendered)


def render_offer(template, offer, link, transit, *, tasks=False, tasks_button="К заданиям"):
    action = "Подпишитесь на канал" if offer.billing_basis == "subscriber" else "Подайте заявку в канал"
    if offer.billing_basis == "external":
        action = "Перейдите" if "{offer_action} по ссылке" in template else "Откройте ссылку"
    return render(template, offer_link=link.invite_link, transit=transit, offer_action=action,
                  transit_line="",
                  tasks_button=tasks_button or "К заданиям",
                  tasks_hint="\n\n2️⃣ Задания доступны по кнопке ниже." if tasks else "")


def transition_url(cfg):
    return ""


def _stage_values(transit):
    handle = "@" + transit.rsplit("/", 1)[-1] if transit and "/+" not in transit else transit
    return {"transit": transit, "transit_handle": handle}


def _stage_phrases(viewer, index, stage, values):
    lines = (render(p, **values) for p in stage["phrases"])
    return stage_variants(viewer.bot_id, viewer.user_id, index, lines)


def stage_text(viewer, cfg, transit):
    stage = cfg["stages"][viewer.stage]
    values = _stage_values(transit)
    template = stage["text"]
    slot = _COMMENT_SLOT.search(template)
    if slot:
        options = _stage_phrases(viewer, viewer.stage, stage, values)
        # Separate lines survive outbox retries, long messages and caption splitting.
        lines = [f"{i}. <code>{p}</code>" if len(options) > 1 else f"<code>{p}</code>"
                 for i, p in enumerate(options, 1)]
        before = render(template[:slot.start()], **values)
        after = render(_COMMENT_SLOT.sub("", template[slot.end():]), **values)
        body = "\n".join(filter(None, (before, *lines)))
        text = "\n\n".join(filter(None, (body, after)))
    else:
        text = render(template, **values)
    collected = sum(number == viewer.stage for number in viewer.photos.values())
    if stage["photos"]:
        return f"📌 **Этап {viewer.stage + 1} из {len(cfg['stages'])}**\n\n{text}\n\nСкриншоты · {collected}/{stage['photos']}", None
    return f"Шаг {viewer.stage + 1} из {len(cfg['stages'])}\n\n{text}", keyboard(
        (("✓ Готово", f"fv:done:{viewer.stage}:{viewer.last_update}"),),
    )


@dataclass
class Screen:
    text: str
    markup: InlineKeyboardMarkup | None = None
    alert: bool = False
    invitation: tuple[int, datetime] | None = None
    delay: float = 0
    duplicate: bool = False
    retry_input: bool = False
    media_id: str | None = None
    outbox_id: int | None = None
    screen_kind: str = ""
    next_prompt: tuple[list[str], int] | None = None
    copy_source: bool = False


def duplicate_notice(count):
    if count == 1:
        return "⚠️ 1 скриншот не принят — повтор."
    return f"⚠️ {count} скриншот(ов) не принято — повтор."


def record_exposure(bot_id, user_id, link_id, shown_at):
    with session() as s, s.begin():
        identity = s.get(FunnelBot, bot_id)
        link = s.get(WorkerOfferLink, link_id)
        if (identity and link and identity.worker_id == link.worker_id
                and not s.get(FunnelExposure, (bot_id, user_id, link_id))):
            s.add(FunnelExposure(bot_id=bot_id, user_id=user_id, link_id=link_id,
                                 shown_at=shown_at.replace(microsecond=0)))
        if identity and link:
            funnel = bot_funnel(s, identity, lock=True)
            if funnel and funnel.auto and funnel.bot_id == bot_id:
                _, current = route(s, funnel)
                if current and current.id == link_id:
                    funnel.auto_link_id = link_id


def offer_button_labels(offer, cfg):
    if offer and offer.billing_basis == "external":
        return cfg.get("offer_button") or "Открыть ссылку", ""
    subscriber = offer and offer.billing_basis == "subscriber"
    return (
        cfg.get("offer_button") or ("Подписаться" if subscriber else "Подать заявку"),
        cfg.get("verify_button") or ("✓ Я подписался" if subscriber else "✓ Я подал заявку"),
    )


def offer_screen(text, offer, link, *, cfg=None, extra=(), check=True, custom_url="", media_id=None):
    join, verify = offer_button_labels(offer, cfg or {})
    if offer.billing_basis == "external":
        return Screen(text, keyboard(((join, link.invite_link),), *extra), media_id=media_id)
    custom = ((("Открыть ссылку", custom_url),),) if custom_url and reference_key(custom_url) != reference_key(link.invite_link) else ()
    return Screen(text, keyboard(*custom, ((join, link.invite_link),), *extra,
                                 ((verify, f"fv:verify:{link.id}"),) if check else ()),
                  invitation=(link.id, utcnow()), media_id=media_id)


def switch_gate_screen(offer, link, cfg):
    action = "Подпишитесь на новый канал" if offer.billing_basis == "subscriber" else "Подайте заявку в новый канал"
    return offer_screen(f"Ваш прогресс сохранён. {action} и нажмите «Продолжить».", offer, link,
                        cfg=cfg, extra=((("Продолжить", f"fv:resume:{link.id}"),),), check=False)


def offer_switch_screen():
    return Screen("Предыдущий канал завершил работу или его ссылка недоступна. Ваш прогресс сохранён.",
                  keyboard((("Продолжить с новым оффером", "fv:switch"),)))


def _plan_reminder(viewer, link, minutes, current, *, kind="", stage=-1):
    if link.id is None and kind == "final":
        minutes = 0
    viewer.reminder_at = current + timedelta(minutes=minutes) if minutes and not viewer.test else None
    viewer.reminder_link_id = link.id if viewer.reminder_at else None
    viewer.reminder_kind = kind if viewer.reminder_at else ""
    viewer.reminder_stage = stage if viewer.reminder_at else -1
    viewer.reminder_media_sent = False


def _display_config(cfg, *, personal=False):
    # The legacy closing text promises automatic approval. Keep the stored template
    # intact so switching back to a tracked offer restores the original copy.
    if not (personal or cfg.get(DESTINATION)):
        return cfg
    defaults = default_config()
    cfg = dict(cfg)
    if cfg.get("intro") == defaults["intro"] and not any("{comment}" in st["text"] for st in cfg["stages"]):
        cfg["intro"] = "**Добро пожаловать!**\n\n{offer_link}" + (
            "\n\nНажми «{tasks_button}», чтобы начать." if cfg["stages"] else "")
    if cfg.get("final") == defaults["final"]:
        cfg["final"] = "**Все задания выполнены!**\n\nСпасибо! Ссылка доступна по кнопке ниже."
    return cfg


def _viewer_config(s, funnel, viewer, permission, known=None):
    started_at = viewer.started_at
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    cleanup_at = (funnel.config or {}).get("_external_links_removed_at", 0)
    if permission.existing_allowed and started_at.timestamp() > cleanup_at:
        return viewer.config
    if known is None:
        known = known_urls(s, funnel.worker_id)
    cleaned = clean_funnel_config(viewer.config, known)
    if permission.confirmed and cleaned != viewer.config and not policy(s, funnel.worker_id).mode.offer_only:
        viewer.config = cleaned
    return cleaned


def viewer_action(bot_id, generation, user_id, update_id, action, *, photo="", album="", test=False, outbox=False):
    from funnel_delivery import serialize_markup

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation:
            return Screen("Бот временно недоступен.")
        if test and s.get(Worker, funnel.worker_id).tg_id != user_id:
            return None
        if funnel.paused:
            return Screen("Выдача временно приостановлена. Попробуйте зайти позже.")
        key = (bot_id, user_id, test)
        viewer = s.get(FunnelViewer, key, with_for_update=True)
        new_viewer = viewer is None
        current = utcnow()
        if viewer and update_id <= viewer.last_update:
            return None
        if viewer:
            viewer.offer_id = viewer_offer_id(s, viewer)
        permissions = policy(s, funnel.worker_id)
        personal = bool(((viewer.config if viewer else funnel.config) or {}).get(DESTINATION))
        if personal and not permissions.mode.own:
            return Screen("Выдача временно приостановлена. Попробуйте зайти позже.")
        if personal and action.partition(":")[0] in {"verify", "resume", "switch"}:
            return Screen("Проверка недоступна. Откройте /start.", alert=action != "start")
        offer, link = destination(s, funnel, viewer)
        restart = not new_viewer and action == "start"
        if viewer and action == "switch":
            if not link:
                replacement, replacement_link = route(s, funnel)
                if replacement_link and replacement.id != viewer.offer_id:
                    offer, link = replacement, replacement_link
                    viewer.offer_id = offer.id
                    viewer.switch_gate_pending = not test and viewer.stage >= 0 and viewer.config.get("gate") == "offer"
                    _plan_reminder(viewer, link, 0, current)
            action = "start"
        if viewer and not viewer.switch_gate_pending and action.startswith("verify:"):
            raw = action.partition(":")[2]
            exposed = s.get(WorkerOfferLink, int(raw)) if raw.isascii() and raw.isdecimal() and len(raw) <= 18 else None
            if (permissions.mode.links and exposed and permissions.accepts(exposed.offer_id)
                    and exposed.worker_id == funnel.worker_id and (viewer.offer_id is None or viewer.offer_id == exposed.offer_id)):
                offer, link = s.get(Offer, exposed.offer_id), exposed
        if not link or not offer:
            if viewer and route(s, funnel)[1]:
                return offer_switch_screen()
            return Screen("Выдача временно приостановлена. Попробуйте зайти позже.")
        if not viewer:
            if action != "start":
                return Screen("Откройте /start, чтобы начать.")
            viewer = FunnelViewer(bot_id=bot_id, user_id=user_id, test=test, offer_id=offer.id,
                                  assigned_link_id=link.id,
                                  started_at=current, stage=-1, config=_display_config(settings(funnel)), photos={}, last_update=-1,
                                  last_album="")
            s.add(viewer)
            if viewer.config["stages"]:
                _plan_reminder(viewer, link, viewer.config["start_delay"], current, kind="start", stage=-1)
        elif viewer.offer_id is None:
            viewer.offer_id = offer.id
        if viewer.switch_gate_pending or not action.startswith("verify:"):
            viewer.assigned_link_id = link.id
        permission = funnel_permission(s, s.get(Worker, funnel.worker_id))
        cfg = _viewer_config(s, funnel, viewer, permission)
        transit = transition_url(cfg)
        if new_viewer and any(len(stage["phrases"]) > STAGE_VARIANTS for stage in cfg["stages"]):
            # Each visitor has a frozen config. Store only the selected phrases,
            # never another copy of up to 2,000 source lines per visitor.
            values = _stage_values(transit)
            stages = [
                {**stage, "phrases": _stage_phrases(viewer, i, stage, values)}
                for i, stage in enumerate(cfg["stages"])
            ]
            viewer.config = cfg = {**cfg, "stages": stages}
        parts = action.split(":")
        action = parts[0]

        def persist(screen, kind, stage_num):
            record_action(s, viewer, current, update_id, restart)
            screen.screen_kind = kind
            if personal and kind in {"intro", "stage", "final"}:
                targets = {"intro": {"старт", "оба"}, "final": {"финал", "оба"}, "stage": {str(stage_num + 1)}}
                rows = [((item["label"], item["url"]),) for item in cfg.get("_buttons", [])
                        if item["where"] in targets[kind]]
                if rows:
                    if not screen.markup:
                        screen.markup = keyboard(*rows)
                    else:
                        pos = 0 if kind == "stage" else 1
                        screen.markup.inline_keyboard[pos:pos] = keyboard(*rows).inline_keyboard
            if outbox and not screen.alert and not screen.duplicate:
                s.execute(
                    update(FunnelOutbox)
                    .where(
                        FunnelOutbox.bot_id == bot_id,
                        FunnelOutbox.user_id == user_id,
                        FunnelOutbox.test.is_(test),
                        FunnelOutbox.status == "retry",
                    )
                    .values(status="superseded", retry_at=None)
                    .execution_options(synchronize_session="fetch")
                )
                entry = FunnelOutbox(
                    bot_id=bot_id,
                    generation=generation,
                    user_id=user_id,
                    test=test,
                    screen_kind=kind,
                    stage=stage_num,
                    link_id=screen.invitation[0] if screen.invitation else None,
                    text=screen.text,
                    markup_json=serialize_markup(screen.markup),
                    media_id=screen.media_id,
                    media_sent=False,
                    status="claimed",
                    attempts=1,
                    created_at=current,
                    updated_at=current,
                )
                s.add(entry)
                s.flush()
                screen.outbox_id = entry.id
            return screen

        if viewer.switch_gate_pending:
            if (action != "resume" or parts[1:] != [str(link.id)]
                    or not offer_action_done(s, bot_id, user_id, offer)):
                if action == "resume" and parts[1:] == [str(link.id)]:
                    return Screen("Действие пока не найдено. Откройте канал и попробуйте ещё раз.", alert=True)
                viewer.last_update = update_id
                return persist(switch_gate_screen(offer, link, cfg), "switch_gate", viewer.stage)
            viewer.switch_gate_pending = False
            action = "start"
            if viewer.finished_at:
                _plan_reminder(viewer, link, cfg["delay"], current, kind="final")
            elif viewer.stage < len(cfg["stages"]) and cfg["stages"][viewer.stage]["photos"]:
                _plan_reminder(viewer, link, cfg.get("screenshots_delay", 30), current,
                               kind="screenshots", stage=viewer.stage)
        if action == "verify":
            if len(parts) != 2 or parts[1] != str(link.id):
                return Screen("Ссылка обновилась. Откройте /start, чтобы получить актуальную.", alert=True)
            exposure = s.get(FunnelExposure, (*key[:2], link.id)) if not test else None
            if not test and (not exposure or not present(s, user_id, offer, link, exposure.shown_at)):
                if not offer.is_open and route(s, funnel)[1]:
                    return offer_switch_screen()
                missing = "подайте заявку" if offer.billing_basis == "join_request" else "подпишитесь"
                return Screen(f"Действие пока не найдено. Откройте канал по кнопке, {missing} и проверьте ещё раз.", alert=True)
            if exposure:
                exposure.confirmed_at = exposure.confirmed_at or current
            viewer.last_update = update_id
            _plan_reminder(viewer, link, 0, current)
            success = cfg["success"]
            if success == "✓ Telegram подтвердил действие.":
                success = default_config()["success"]
            return persist(Screen(success, media_id=cfg.get("media", {}).get("success")), "verify", viewer.stage)
        if action == "start":
            viewer.last_update = update_id
            if viewer.finished_at:
                return persist(
                    offer_screen(render_offer(cfg["final"], offer, link, transit), offer, link, cfg=cfg,
                                 custom_url=cfg.get("custom_url", ""), media_id=cfg.get("media", {}).get("final")),
                    "final", viewer.stage,
                )
            if viewer.stage >= 0 and viewer.stage < len(cfg["stages"]):
                return persist(
                    Screen(*stage_text(viewer, cfg, transit), media_id=cfg["stages"][viewer.stage].get("media_id")),
                    "stage", viewer.stage,
                )
            if viewer.stage >= len(cfg["stages"]) and cfg["stages"]:
                viewer.finished_at = current
                viewer.photos = {}
                _plan_reminder(viewer, link, cfg["delay"], current, kind="final", stage=-1)
                return persist(
                    offer_screen(render_offer(cfg["final"], offer, link, transit), offer, link, cfg=cfg,
                                 custom_url=cfg.get("custom_url", ""), media_id=cfg.get("media", {}).get("final")),
                    "final", viewer.stage,
                )
            viewer.stage = -1
            extra = []
            if cfg["stages"] and cfg["intro_button"]:
                extra.append(((cfg["intro_button"], f"fv:next:{link.id or 0}"),))
            prefix = "Предпросмотр\n\n" if viewer.test else ""
            return persist(
                offer_screen(prefix + render_offer(cfg["intro"], offer, link, transit,
                                                   tasks=bool(cfg["stages"]), tasks_button=cfg["intro_button"]),
                             offer, link, cfg=cfg, extra=extra, check=not cfg["stages"], custom_url=cfg.get("custom_url", ""),
                             media_id=cfg.get("media", {}).get("intro")),
                "intro", -1,
            )
        if action == "next" and viewer.stage < 0:
            if not cfg["stages"] or len(parts) != 2 or parts[1] != str(link.id or 0):
                return Screen("Ссылка обновилась. Откройте /start.", alert=True)
            if cfg["gate"] == "offer" and not test and not personal:
                exposure = s.get(FunnelExposure, (bot_id, user_id, link.id))
                if not exposure or not present(s, user_id, offer, link, exposure.shown_at):
                    return Screen("Сначала выполните действие в канале по ссылке выше.", alert=True)
            viewer.entered_at = current
            viewer.stage = 0
            viewer.last_update = update_id
            stage = cfg["stages"][0]
            _plan_reminder(
                viewer, link, cfg.get("screenshots_delay", 30) if stage["photos"] else 0, current,
                kind="screenshots" if stage["photos"] else "", stage=0 if stage["photos"] else -1,
            )
            return persist(Screen(*stage_text(viewer, cfg, transit), media_id=stage.get("media_id")), "stage", 0)
        if viewer.stage < 0 or viewer.finished_at:
            return Screen("Откройте /start, чтобы увидеть текущий шаг.", alert=action != "photo")
        stage = cfg["stages"][viewer.stage]
        if action == "photo":
            if not stage["photos"]:
                return None
            if not photo:
                return Screen("Пришлите скриншот как фото или файл изображения.")
            if album and viewer.last_album == album:
                return None
            if cfg["unique_photos"] and photo in viewer.photos:
                viewer.last_update = update_id
                return Screen(duplicate_notice(1), duplicate=True)
            viewer.photos = {**viewer.photos, photo if cfg["unique_photos"] else str(update_id): viewer.stage}
            viewer.last_update = update_id
            collected = sum(value == viewer.stage for value in viewer.photos.values())
            if collected < stage["photos"]:
                if viewer.reminder_at:
                    _plan_reminder(
                        viewer, link, cfg.get("screenshots_delay", 30), current,
                        kind="screenshots", stage=viewer.stage,
                    )
                return Screen(f"✓ Принято · {collected}/{stage['photos']}", delay=cfg["photo_delay"] if album else 0)
        elif action == "done" and not stage["photos"]:
            if parts[1:] != [str(viewer.stage), str(viewer.last_update)]:
                return Screen("Этот шаг уже пройден.", alert=True)
        else:
            return None
        viewer.last_update = update_id
        viewer.last_album = album
        viewer.stage += 1
        if viewer.stage < len(cfg["stages"]):
            text, markup = stage_text(viewer, cfg, transit)
            stage = cfg["stages"][viewer.stage]
            _plan_reminder(
                viewer, link, cfg.get("screenshots_delay", 30) if stage["photos"] else 0, current,
                kind="screenshots" if stage["photos"] else "", stage=viewer.stage if stage["photos"] else -1,
            )
            return persist(
                Screen("✅ Предыдущий этап пройден.\n\n" + text, markup, media_id=stage.get("media_id")),
                "stage", viewer.stage,
            )
        viewer.finished_at = current
        viewer.photos = {}
        _plan_reminder(viewer, link, cfg["delay"], current, kind="final", stage=-1)
        return persist(
            offer_screen(render_offer(cfg["final"], offer, link, transit), offer, link, cfg=cfg,
                         custom_url=cfg.get("custom_url", ""), media_id=cfg.get("media", {}).get("final")),
            "final", viewer.stage,
        )


def _infer_reminder_kind(viewer):
    if viewer.reminder_kind:
        return viewer.reminder_kind
    if viewer.finished_at:
        return "final"
    if viewer.stage < 0:
        return "start"
    return "screenshots"


def due_reminders(bot_id, generation, *, limit=1):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation or funnel.paused:
            return []
        permission = funnel_permission(s, s.get(Worker, funnel.worker_id))
        known = known_urls(s, funnel.worker_id) if not permission.existing_allowed else None
        now = utcnow()
        screens = []
        for _ in range(50):
            if len(screens) >= limit:
                break
            viewer = s.scalar(
                select(FunnelViewer)
                .where(
                    FunnelViewer.bot_id == bot_id,
                    FunnelViewer.test.is_(False),
                    FunnelViewer.reminder_at <= now,
                )
                .order_by(FunnelViewer.reminder_at, FunnelViewer.user_id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if viewer is None:
                break
            kind = _infer_reminder_kind(viewer)
            expected_stage = viewer.reminder_stage
            media_already = bool(viewer.reminder_media_sent)
            viewer.reminder_at = None
            viewer.reminder_media_sent = False
            viewer.offer_id = viewer_offer_id(s, viewer)
            personal = bool(viewer.config.get(DESTINATION))
            offer, link = destination(s, funnel, viewer) if personal or viewer.offer_id is not None else (None, None)
            if not link or viewer.switch_gate_pending:
                viewer.reminder_kind = ""
                viewer.reminder_stage = -1
                s.flush()
                continue
            viewer.assigned_link_id = link.id
            cfg = _viewer_config(s, funnel, viewer, permission, known)
            media = cfg.get("media", {})
            transit = transition_url(cfg)

            if kind == "start":
                if (viewer.finished_at is not None or viewer.stage >= 0 or viewer.entered_at is not None
                        or not cfg["stages"] or not cfg.get("start_delay", 20)):
                    viewer.reminder_kind = ""
                    viewer.reminder_stage = -1
                    s.flush()
                    continue
                viewer.reminder_link_id = link.id
                viewer.reminder_kind = "start"
                viewer.reminder_stage = -1
                template = cfg.get("start_reminder", default_config()["start_reminder"])
                reminder = render_offer(template, offer, link, transit, tasks_button=cfg["intro_button"])
                media_id = None if media_already else media.get("start_reminder")
                if cfg.get("gate") == "offer" and not personal:
                    tasks_label = cfg["intro_button"] or "🚀 К заданиям"
                    screen = offer_screen(
                        reminder, offer, link,
                        extra=(((tasks_label, f"fv:next:{link.id}"),),),
                        check=False, cfg=cfg, custom_url=cfg.get("custom_url", ""), media_id=media_id,
                    )
                    screen.screen_kind = "start"
                else:
                    button = keyboard(((cfg["intro_button"], f"fv:next:{link.id or 0}"),)) if cfg["intro_button"] else None
                    has_link = "{offer_link}" in template
                    screen = Screen(
                        reminder, button,
                        invitation=(link.id, now) if has_link and not personal else None,
                        media_id=media_id, screen_kind="start",
                    )
                s.flush()
                screens.append((viewer.user_id, link.id, screen))
                continue

            if kind == "screenshots":
                stage_valid = (
                    viewer.finished_at is None
                    and 0 <= viewer.stage < len(cfg["stages"])
                    and (expected_stage < 0 or viewer.stage == expected_stage)
                    and bool(cfg["stages"][viewer.stage]["photos"])
                    and bool(cfg.get("screenshots_delay", 30))
                )
                if stage_valid:
                    collected = sum(value == viewer.stage for value in (viewer.photos or {}).values())
                    if collected >= cfg["stages"][viewer.stage]["photos"]:
                        stage_valid = False
                if not stage_valid:
                    viewer.reminder_kind = ""
                    viewer.reminder_stage = -1
                    s.flush()
                    continue
                viewer.reminder_link_id = link.id
                viewer.reminder_kind = "screenshots"
                viewer.reminder_stage = viewer.stage
                template = cfg.get("screenshots_reminder", default_config()["screenshots_reminder"])
                reminder = render_offer(template, offer, link, transit, tasks_button=cfg["intro_button"])
                media_id = None if media_already else media.get("screenshots_reminder")
                has_link = "{offer_link}" in template
                screen = Screen(
                    reminder, None,
                    invitation=(link.id, now) if has_link and not personal else None,
                    media_id=media_id, screen_kind="screenshots",
                )
                s.flush()
                screens.append((viewer.user_id, link.id, screen))
                continue

            if personal or viewer.finished_at is None or not cfg.get("delay") or offer_action_done(s, bot_id, viewer.user_id, offer):
                viewer.reminder_kind = ""
                viewer.reminder_stage = -1
                s.flush()
                continue
            viewer.reminder_link_id = link.id
            viewer.reminder_kind = "final"
            viewer.reminder_stage = -1
            media_id = None if media_already else media.get("reminder")
            screen = offer_screen(
                render_offer(cfg["reminder"], offer, link, transit), offer, link, cfg=cfg,
                custom_url=cfg.get("custom_url", ""), media_id=media_id,
            )
            screen.screen_kind = "final"
            s.flush()
            screens.append((viewer.user_id, link.id, screen))
        return screens


def reminder_result(bot_id, user_id, success, retry=0, *, media_sent=False):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        viewer = s.get(FunnelViewer, (bot_id, user_id, False), with_for_update=True)
        if not viewer:
            return
        if success:
            viewer.reminder_sent_at = utcnow()
            s.add(FunnelEvent(bot_id=bot_id, user_id=user_id, kind="reminder", at=viewer.reminder_sent_at,
                              sequence=int(viewer.reminder_sent_at.timestamp() * 1_000_000)))
            viewer.reminder_kind = ""
            viewer.reminder_stage = -1
            viewer.reminder_media_sent = False
        elif retry:
            kind = viewer.reminder_kind
            still_matching = (
                (kind == "start" and viewer.stage < 0 and viewer.finished_at is None and viewer.entered_at is None)
                or (kind == "screenshots" and viewer.finished_at is None and viewer.stage >= 0
                    and (viewer.reminder_stage < 0 or viewer.stage == viewer.reminder_stage))
                or (kind in {"final", ""})
            )
            if still_matching:
                viewer.reminder_at = utcnow() + timedelta(seconds=max(retry, 1))
                viewer.reminder_media_sent = bool(viewer.reminder_media_sent or media_sent)
            else:
                viewer.reminder_kind = ""
                viewer.reminder_stage = -1
                viewer.reminder_media_sent = False


def admin_context(s, bot_id, generation, user_id):
    identity = s.get(FunnelBot, bot_id)
    funnel = bot_funnel(s, identity)
    if not funnel or funnel.bot_id != bot_id or funnel.generation != generation:
        return None
    worker = s.get(Worker, funnel.worker_id)
    if not worker or worker.tg_id != user_id or not available(s, funnel, identity):
        return None
    return funnel


_TEXTS = {
    "intro": ("Приветствие", 1600), "intro_button": ("Кнопка продолжения", 50),
    "offer_button": ("Подпись основной кнопки", 50), "verify_button": ("Кнопка проверки действия", 50),
    "final": ("Финал", 1600), "reminder": ("Напоминание", 1600), "success": ("Подтверждение", 1600),
    "custom_url": ("Дополнительная ссылка", 2048),
    "start_reminder": ("Не открыл задания", 1600),
    "screenshots_reminder": ("Остановился на скриншотах", 1600),
    "broadcast": ("Текст рассылки", 1600),
}
_OFFER_BUTTONS = {"offer_button", "verify_button"}
_MEDIA_FIELDS = set(_TEXTS) - {"intro_button", "custom_url"} - _OFFER_BUTTONS
_STAGE_FIELDS = {"text": "Текст этапа", "photos": "Скриншоты", "phrases": "Комментарии", "words": "Слова для поиска"}
_ENTRY_FIELDS = {"intro", "intro_button", "custom_url"}
_DELAYS = {"delay": ("Финал и напоминание", "напоминания", "мин", (0, 15, 30, 60, 120)),
           "photo_delay": ("Приём скриншотов", "ответа на альбом", "сек", (0, .5, 1, 2)),
           "start_delay": ("Напоминания в процессе", "до начала заданий", "мин", (0, 15, 20, 30)),
           "screenshots_delay": ("Напоминания в процессе", "на этапе со скриншотами", "мин", (0, 15, 20, 30))}
_STAGE_ACTIONS = {"stage", "field", "set_photos", "drop", "drop_confirm", "move", "insert", "variants", "variant",
                  "remove_confirm", "remove"}
_MUTATIONS = {"save_template", "apply_template", "reset", "new", "drop", "move", "gate", "unique_photos", "publish", "cancel_broadcast",
              "format", "insert", "remove", "set_photos", *("set_" + key for key in _DELAYS)}
_HOME = (("‹ К настройкам", "fa:home"),)
_STYLES = {"title": "Заголовок", "bold": "Всё жирным", "plain": "Обычный"}
_PAGE_SIZE = 8
_PHOTO_PRESETS = ("0", "1", "5", "10", "20")


def is_post(args):
    return bool(args) and (args[0] in _MEDIA_FIELDS or args[0] == "field" and args[2:] == ["text"])


def _copy_row(markup, *items):
    markup.inline_keyboard.append([
        InlineKeyboardButton(text=label, copy_text=CopyTextButton(text=text)) for label, text in items
    ])


def _text_section(key):
    if key in _OFFER_BUTTONS:
        return "offer_buttons"
    if key in _ENTRY_FIELDS:
        return "entry"
    if key in {"start_reminder", "screenshots_reminder"}:
        return "followups"
    return "broadcast_menu" if key == "broadcast" else "finish"


def _broadcast_card(funnel, job, cfg, *, running=False, note=""):
    if running:
        status = f"Идёт отправка · отправлено {job.sent if job else 0}"
    elif job:
        status = ("Завершена" if job.status == "done" else "Остановлена") + f" · отправлено {job.sent}"
    else:
        status = "Ещё не запускалась"
    draft = _clip(cfg["broadcast"], 500) or "Без текста"
    media = "есть" if cfg.get("media", {}).get("broadcast") else "нет"
    return Screen(f"**Рассылка посетителям бота**\n\n{note}{status}\n\n**Черновик** · медиа {media}\n{draft}", keyboard(
        (("Текст", "fa:broadcast"), ("Медиа", _versioned("fa:media:broadcast", funnel))),
        (("Предпросмотр", "fa:preview:broadcast"),),
        (("Остановить", _versioned("fa:cancel_broadcast", funnel)),) if running else
        (("Запустить", "fa:publish_confirm", "primary"),), _HOME))


def _media_target(cfg, args, funnel):
    if len(args) != 2:
        return None
    key = args[1]
    if key in _MEDIA_FIELDS:
        return cfg.setdefault("media", {}), key, f"fa:{_text_section(key)}"
    index = _stage_index(args, cfg)
    if index is not None:
        return cfg["stages"][index], "media_id", _versioned(f"fa:stage:{index}", funnel)
    return None


def _versioned(route, funnel):
    return f"{route}:v:{funnel.config_version}"


def _template_signature(template):
    if not template:
        return "new"
    payload = json.dumps(template.config, sort_keys=True, ensure_ascii=False).encode()
    return sha256(payload).hexdigest()[:16]


def _stage_index(args, cfg):
    if len(args) > 1 and args[1] in map(str, range(len(cfg["stages"]))):
        return int(args[1])
    return None


def _clip(text, maximum):
    if len(text) <= maximum:
        return text
    limit = max(maximum - 1, 1)
    cut = limit
    for start, end, _ in reference_spans(text):
        if start < cut < end:
            cut = start if start > 0 else limit
            break
    candidate = text[:cut].rstrip()
    last_nl = candidate.rfind("\n") + 1
    line = candidate[last_nl:]
    if line.count("**") % 2 == 1:
        pos = candidate.rfind("**")
        if pos >= last_nl:
            candidate = candidate[:pos].rstrip()
    return (candidate or text[:limit].rstrip()) + "…"


def _duration(value, unit):
    return f"{value:g} {unit}" if value else "Выкл."


def _post_summary(cfg, key, label):
    media = " · с медиа" if cfg.get("media", {}).get(key) else ""
    sample = _clip(" ".join(cfg[key].replace("**", "").split()), 110)
    return f"**{label}**{media}\n{sample}"


def _comment_summary(stage):
    issue = comment_issue(stage)
    if issue == "hidden":
        return "! Список не вставлен в текст. Добавьте метку {comment}."
    if issue == "empty":
        return "! Добавьте свои варианты комментариев."
    if issue == "stock":
        return f"❗ Замените примеры по умолчанию · {sum(map(default_comment, stage['phrases']))}"
    count = len(stage["phrases"])
    if not count:
        return "Без комментариев"
    shown = f" · в задании {STAGE_VARIANTS}" if count > STAGE_VARIANTS else ""
    return f"✓ Своих вариантов · {count}{shown}"


def _comments_route(funnel, stage, index):
    # Reopening an existing personal list should not erase it on the next message.
    if len(stage["phrases"]) >= MAX_STAGE_PHRASES:
        return _versioned(f"fa:variants:{index}:0", funnel)
    mode = ":add" if any(not default_comment(p) for p in stage["phrases"]) else ""
    return _versioned(f"fa:field:{index}:phrases{mode}", funnel)


def _stage_hint(stage):
    text = stage["text"].replace("**", "").replace("{comment}", "…")
    return _clip(" ".join(text.split()), 72)


def _comment_menu(funnel, cfg):
    lines = ["**Комментарии и слова**", "У каждого этапа свой список. Выберите этап и пришлите варианты по одному на строку."]
    problems = comment_issues(cfg)
    if "stock" in problems.values():
        lines.append("\n❗ **Обязательно замените примеры своими комментариями до запуска трафика.**")
    elif problems:
        lines.append("\n❗ **Проверьте списки и вставьте их в тексты заданий до запуска трафика.**")
    rows = []
    for index, stage in enumerate(cfg["stages"]):
        lines.extend(("", f"**Этап {index + 1}** · {_stage_hint(stage)}", _comment_summary(stage)))
        badge = "! " if index in problems else "✓ " if stage["phrases"] else ""
        row = [(f"{badge}{index + 1} · Комментарии", _comments_route(funnel, stage, index))]
        if word_block(stage["text"]):
            row.append((f"{index + 1} · Слова", _versioned(f"fa:field:{index}:words", funnel)))
        else:
            row.append((f"{index + 1} · Текст", _versioned(f"fa:field:{index}:text", funnel)))
        rows.append(row)
    if not rows:
        lines = ["**Комментарии и слова**", "Сначала добавьте этап."]
    return Screen("\n".join(lines), keyboard(*rows, (("▶ Предпросмотр", "fa:preview"), ("К этапам", "fa:stages")), _HOME))


def _variant_list(funnel, stage, index, page, note=""):
    phrases = stage["phrases"]
    pages = max(1, (len(phrases) + _PAGE_SIZE - 1) // _PAGE_SIZE)
    page = min(page, pages - 1)
    offset = page * _PAGE_SIZE
    lines = [f"**Этап {index + 1} · Комментарии**", f"{note}{len(phrases)} из {MAX_STAGE_PHRASES} · стр. {page + 1}/{pages}"]
    items = []
    for pos, phrase in enumerate(phrases[offset:offset + _PAGE_SIZE], offset):
        badge = "! " if default_comment(phrase) else ""
        lines.append(f"{badge}{pos + 1}. {phrase}")
        items.append((f"✎ {pos + 1}", _versioned(f"fa:variant:{index}:{pos}", funnel)))
    if items:
        lines.extend(("", "Выберите номер для изменения или удаления."))
    paging = tuple((label, _versioned(f"fa:variants:{index}:{p}", funnel))
                   for label, p in (("‹ Назад", page - 1), ("Далее ›", page + 1)) if 0 <= p < pages)
    return Screen("\n".join(lines), keyboard(
        items[:4], items[4:], paging,
        (("＋ Добавить", _versioned(f"fa:field:{index}:phrases:add", funnel)),) if len(phrases) < MAX_STAGE_PHRASES else (),
        (("Заменить список", _versioned(f"fa:field:{index}:phrases", funnel)),),
        (("‹ К этапу", _versioned(f"fa:stage:{index}", funnel)),),
    ))


def _stage_list(funnel, cfg, note="", *, personal=False):
    stages = cfg["stages"]
    warning = content_warning(cfg, personal=personal)
    rows = []
    for index, stage in enumerate(stages):
        sample = " ".join(stage["text"].replace("**", "").replace("{comment}", "Комментарии").split())
        badge = "! " if warning and content_warning({"stages": [stage]}, personal=personal) else ""
        requirement = f"{stage['photos']} фото" if stage["photos"] else "Готово"
        rows.append(((f"{badge}{index + 1}. {_clip(sample, 27)} · {requirement}",
                      _versioned(f"fa:stage:{index}", funnel)),))
    if len(stages) < 10:
        rows.append((("+ Добавить этап", _versioned("fa:new", funnel), "primary"),))
    summary = f"{len(stages)} из 10" if stages else "Пока пусто. Добавьте этап, чтобы появились задания."
    if stages:
        rows.append((("≋ Комментарии и слова", "fa:comments"),))
        summary += f" · всего скриншотов {sum(stage['photos'] for stage in stages)}"
    return Screen(f"**Этапы воронки**\n\n{note}{summary}" + ("\n\n" + warning if warning else ""), keyboard(*rows, _HOME))


def _stage_card(funnel, cfg, index, note="", *, keep_adding=False, saved_comments=False):
    stage = cfg["stages"][index]

    def field(key):
        if key == "phrases":
            return _STAGE_FIELDS[key], _comments_route(funnel, stage, index)
        return _STAGE_FIELDS[key], _versioned(f"fa:field:{index}:{key}", funnel)

    rows = [(field("text"), ("Медиа этапа", _versioned(f"fa:media:{index}", funnel))),
            (field("phrases"), field("words")) if word_block(stage["text"]) else (field("phrases"),)]
    if stage["phrases"] and "{comment}" not in stage["text"]:
        rows.append((("＋ Вставить список в конец текста", _versioned(f"fa:insert:{index}", funnel)),))
    rows.append((field("photos"), ("Посмотреть этап", _versioned(f"fa:preview:stage:{index}:card", funnel))))
    if keep_adding:
        rows.insert(0, (("✓ Готово", _versioned(f"fa:stage:{index}", funnel), "success"),))
    if saved_comments and not comment_issue(stage):
        pending = list(comment_issues(cfg))
        if pending:
            target = next((i for i in pending if i > index), pending[0])
            target_stage = cfg["stages"][target]
            route = (_versioned(f"fa:stage:{target}", funnel) if comment_issue(target_stage) == "hidden"
                     else _comments_route(funnel, target_stage, target))
            rows.insert(0, ((f"→ Комментарии · этап {target + 1}", route, "primary"),))
        else:
            rows.insert(0, (("▶ Проверить весь шаблон", "fa:preview", "primary"),))
    order = []
    if index:
        order.append(("↑ Выше", _versioned(f"fa:move:{index}:up", funnel)))
    if index + 1 < len(cfg["stages"]):
        order.append(("↓ Ниже", _versioned(f"fa:move:{index}:down", funnel)))
    photos = f"Скриншоты · {stage['photos']}" if stage["photos"] else "Проход по кнопке «Готово»"
    info = _comment_summary(stage)
    words = default_words(stage)
    if words:
        info += "\nСлова из шаблона · " + ", ".join(words)
    media = "Медиа прикреплено" if stage.get("media_id") else "Без медиа"
    return Screen(
        f"**Этап {index + 1} из {len(cfg['stages'])}**\n\n{note}{_clip(stage['text'], 1400)}\n\n"
        f"{photos} · {media}\n{info}",
        keyboard(*rows, tuple(order),
                 (("Удалить этап", _versioned(f"fa:drop_confirm:{index}", funnel), "danger"),),
                 (("‹ К этапам", "fa:stages"), ("Все списки", "fa:comments"))),
        next_prompt=(["field", str(index), "phrases", "add"], funnel.config_version) if keep_adding else None,
    )


def _post_args(key, cfg):
    if key in _MEDIA_FIELDS:
        return [key]
    if _stage_index(["stage", key], cfg) is not None:
        return ["field", key, "text"]
    return None


def _post_prompt(funnel, cfg, args, *, personal=False):
    stage = args[0] == "field"
    key = args[1] if stage else args[0]
    if stage:
        item = cfg["stages"][int(key)]
        current, media = item["text"], item.get("media_id")
        title = f"Этап {int(key) + 1} · Текст задания"
        back = _versioned(f"fa:stage:{key}", funnel)
        preview = _versioned(f"fa:preview:stage:{key}:card", funnel)
    else:
        current, media = cfg[key], cfg.get("media", {}).get(key)
        title = _TEXTS[key][0]
        back = f"fa:{_text_section(key)}"
        preview = f"fa:preview:{key}:{_text_section(key)}"
    lines = [f"**{title}** · {len(current)}/1600 · " + ("с медиа" if media else "без медиа"),
             "", current or "Текста пока нет.", "",
             "**Как изменить**", "Пришлите новый текст. Выделите слова в Telegram и выберите «Жирный» "
             "или обрамите их звёздочками.", "<code>**жирный** и обычный</code>"]
    if key == "broadcast":
        lines.append("Чтобы удалить текст, отправьте «-».")
    markup = keyboard()
    if current:
        if len(current.encode("utf-16-le")) <= 512:
            _copy_row(markup, ("⧉ Скопировать текст с разметкой", current))
        else:
            markup.inline_keyboard.extend(keyboard(
                (("⧉ Открыть текст для копирования", _versioned(f"fa:source:{key}", funnel)),),
            ).inline_keyboard)
        markup.inline_keyboard.extend(keyboard(tuple(
            (label, _versioned(f"fa:style:{key}:{mode}", funnel)) for mode, label in _STYLES.items()
        )).inline_keyboard)
    if stage:
        lines.extend(("", "Вставьте {comment} отдельной строкой. Здесь появятся варианты для копирования.",
                      _comment_summary(item)))
        _copy_row(markup, ("⧉ Скопировать {comment}", "{comment}"))
        markup.inline_keyboard.extend(keyboard(
            (("≋ Настроить комментарии", _versioned(f"fa:field:{key}:phrases", funnel)),),
        ).inline_keyboard)
        if "{comment}" not in current and item["phrases"]:
            markup.inline_keyboard.extend(keyboard(
                (("＋ Вставить список в конец текста", _versioned(f"fa:insert:{key}", funnel)),),
            ).inline_keyboard)
    elif key != "success":
        lines.extend(("", "Кнопки ⧉ копируют метки. Вставьте их в сообщение в нужном месте."))
        _copy_row(markup, ("⧉ Своя ссылка" if personal else "⧉ Ссылка оффера", "{offer_link}"),
                  ("⧉ Действие", "{offer_action}"))
        if key in {"intro", "start_reminder", "screenshots_reminder"}:
            more = [("⧉ Имя кнопки", "{tasks_button}")]
            if key == "intro":
                more.append(("⧉ О заданиях", "{tasks_hint}"))
            _copy_row(markup, *more)
    markup.inline_keyboard.extend(keyboard(
        (("▶ Предпросмотр", preview), ("Медиа", _versioned(f"fa:media:{key}", funnel))),
        (("× Отменить", back),),
    ).inline_keyboard)
    return Screen("\n".join(lines), markup)


def _post_tool(funnel, cfg, args):
    action, key = args[:2]
    target = _post_args(key, cfg)
    if not target:
        return Screen("Сообщение не найдено.", keyboard(_HOME))
    back = (("‹ В редактор", _versioned("fa:" + ":".join(target), funnel)),)
    current = cfg[key] if key in _MEDIA_FIELDS else cfg["stages"][int(key)]["text"]
    if not current:
        return Screen("Сначала добавьте текст.", keyboard(back))
    if action == "source":
        return Screen(current, keyboard(back), next_prompt=(target, funnel.config_version), copy_source=True)
    mode = args[2] if len(args) == 3 else None
    if mode not in _STYLES:
        return Screen("Выберите оформление в редакторе.", keyboard(back))
    updated = style_post(current, mode)
    if len(updated) > 1600:
        return Screen("С оформлением текст длиннее 1600 символов. Сократите его в редакторе.", keyboard(back))
    if updated == current:
        return Screen("Такое оформление уже выбрано.", keyboard(back))
    if action == "style":
        hint = {"title": "Жирной будет только первая строка.", "bold": "Ссылки и метки остаются обычными.",
                "plain": "Жирное выделение будет снято."}[mode]
        return Screen(f"**{_STYLES[mode]} · Предпросмотр**\n\n{updated}\n\n{hint}",
                      keyboard((("✓ Применить", _versioned(f"fa:format:{key}:{mode}", funnel), "success"),), back))
    return target, updated


def _preview(s, funnel, cfg, args, user_id):
    if not funnel_permission(s, s.get(Worker, funnel.worker_id)).existing_allowed:
        cfg = clean_funnel_config(cfg, known_urls(s, funnel.worker_id))
    personal = bool(cfg.get(DESTINATION)) or not policy(s, funnel.worker_id).mode.links
    cfg = _display_config(cfg, personal=personal)
    back = (("‹ К предпросмотру", "fa:preview"),)
    if len(args) == 1:
        stages = tuple((f"Этап {i + 1}", _versioned(f"fa:preview:stage:{i}", funnel))
                       for i in range(len(cfg["stages"])))
        _, link = destination(s, funnel)
        warning = content_warning(cfg, personal=personal)
        return Screen("**Предпросмотр**\n\nПроверьте все сообщения. Перед запуском трафика обязательно пройдите "
                      "воронку до финала с другого аккаунта Telegram, который ещё не запускал бота."
                      + ("\n\n" + warning if warning else "")
                      + ("" if link and not funnel.paused else
                         "\n\nДля просмотра текстов ссылка не нужна. Для тестового прохода нужна активная выдача."),
                      keyboard((("Первый экран", "fa:preview:intro"),),
                               *(stages[i:i + 3] for i in range(0, len(stages), 3)),
                               (("Финал", "fa:preview:final"),) if personal else
                               (("Финал", "fa:preview:final"), ("Напоминание", "fa:preview:reminder")),
                               (("Подтверждение", "fa:preview:success"),) if not personal else (),
                               (("До начала", "fa:preview:start_reminder"), ("О скриншотах", "fa:preview:screenshots_reminder")),
                               (("≋ Комментарии и слова", "fa:comments"),) if warning else (),
                               (("▶ Пройти как посетитель", "fa:test", "primary"),)
                               if link and not funnel.paused else (), _HOME))
    stage_index = _stage_index(args[1:], cfg) if args[1] == "stage" else None
    if stage_index is not None:
        if args[3:] == ["card"]:
            back = (("‹ К этапу", _versioned(f"fa:stage:{stage_index}", funnel)),)
        sample_viewer = SimpleNamespace(bot_id=funnel.bot_id, user_id=user_id, stage=stage_index, photos={},
                                        last_update=0)
        sample, _ = stage_text(sample_viewer, cfg, transition_url(cfg))
        media_id = cfg["stages"][stage_index].get("media_id")
        edit = _versioned(f"fa:field:{stage_index}:text", funnel)
    elif args[1] in _MEDIA_FIELDS:
        key = args[1]
        edit = _versioned(f"fa:{key}", funnel)
        if args[2:] == ["entry"]:
            back = (("‹ К первому экрану", "fa:entry"),)
        elif args[2:] == ["finish"]:
            back = (("‹ К финалу и напоминанию", "fa:finish"),)
        elif args[2:] == ["followups"]:
            back = (("‹ К напоминаниям", "fa:followups"),)
        offer, link = destination(s, funnel)
        if key == "success":
            sample = cfg[key]
        elif key == "broadcast" and not (offer and link):
            sample = cfg[key].replace("{offer_link}", "").replace("{offer_action}", "").strip()
        else:
            tasks = key == "intro" and bool(cfg["stages"])
            label = cfg["intro_button"] if key in {"intro", "start_reminder", "screenshots_reminder"} else "К заданиям"
            sample = render_offer(cfg[key], offer or SimpleNamespace(billing_basis="external" if personal else "join_request"),
                                  link or SimpleNamespace(invite_link="«своя ссылка»" if personal else "«ссылка оффера»"),
                                  transition_url(cfg),
                                  tasks=tasks, tasks_button=label)
        if personal and key in {"intro", "final"}:
            join = cfg.get("offer_button") or "Открыть ссылку"
            sample += f"\n\nКнопки · {join}" + (f" · {cfg['intro_button']}" if key == "intro" and cfg["stages"] else "")
        elif not personal and (key in {"intro", "final", "reminder"} or key == "start_reminder" and cfg["gate"] == "offer"):
            join, verify = offer_button_labels(offer, cfg)
            secondary = cfg["intro_button"] if key == "start_reminder" or key == "intro" and cfg["stages"] else verify
            sample += f"\n\nКнопки · {join} · {secondary}"
            if cfg.get("custom_url") and (not link or reference_key(cfg["custom_url"]) != reference_key(link.invite_link)):
                sample += f"\n\nДополнительная ссылка · {cfg['custom_url']}"
        elif key == "start_reminder":
            sample += f"\n\nКнопка · {cfg['intro_button']}"
        media_id = cfg.get("media", {}).get(key)
        if key == "broadcast":
            back = (("‹ К рассылке", "fa:broadcast_menu"),)
    else:
        return Screen("Этот экран уже изменился.", keyboard(back))
    if personal:
        position = str(stage_index + 1) if stage_index is not None else {"intro": "старт", "final": "финал"}.get(args[1])
        if position:
            labels = [item["label"] for item in cfg.get("_buttons", [])
                      if item["where"] == position or item["where"] == "оба" and stage_index is None]
            if labels:
                sample += "\n\nДополнительные кнопки · " + " · ".join(labels)
    return Screen(f"**Предпросмотр**\n\n{sample or 'Текст ещё не настроен.'}",
                  keyboard((("✎ Изменить текст", edit),), back), media_id=media_id)


def _statistics(s, funnel, args):
    from funnel_service import FunnelCohort, PERIODS, cohort_metrics, period_buttons, report_days, unfinished_by_stage
    from utils import fmt_count

    days = int(args[1]) if len(args) >= 2 and args[1] in {"1", "7", "30"} else 7
    bot_id, worker_id = funnel.bot_id, funnel.worker_id
    own = bool((funnel.config or {}).get(DESTINATION)) or not policy(s, worker_id).mode.links
    back = (("‹ К статистике", f"fa:stats:{days}"),)
    if args[0] == "days":
        page = int(args[2]) if len(args) == 3 and args[2] in {"0", "1", "2"} and days == 30 else 0
        rows = report_days(s, worker_id, min(days, 10), bot_id=bot_id, offset=page * 10)
        lines = [f"**▤ По дням · {PERIODS[days]}**", "По дате каждого действия, время Киева.", "",
                 "**Дата · Первые запуски · Заявки**"]
        if own:
            lines[-1] = "**Дата · Первые запуски**"
            lines.extend(f"{date:%d.%m}  ·  {fmt_count(starts)}" for date, starts, _ in rows)
        else:
            lines.extend(f"{date:%d.%m}  ·  {fmt_count(starts)}  ·  {fmt_count(requests)}" for date, starts, requests in rows)
            lines.extend(("", "Заявки учитываются после показа той же ссылки. Посетитель мог запустить бота раньше."))
        paging = tuple((label, f"fa:days:{days}:{p}") for label, p in (("‹ Новее", page - 1), ("Старше ›", page + 1))
                       if 0 <= p * 10 < days)
        return Screen("\n".join(lines), keyboard(period_buttons("fa:days", days), paging, back, _HOME))
    if args[0] == "progress":
        rows = unfinished_by_stage(s, worker_id, bot_id, days)
        lines = [f"**Задания в процессе · {PERIODS[days]}**",
                 "Впервые запустили бота за этот период и ещё не закончили задания.", ""]
        if rows:
            total = sum(count for _, count in rows)
            lines.append(f"Всего в процессе · **{fmt_count(total)}**")
            lines.extend(f"Этап {index + 1} · **{fmt_count(count)}**" for index, count in rows)
            lines.extend(("", "Каждый человек учтён один раз. Номера этапов соответствуют его версии воронки."))
        else:
            lines.append("Среди новых посетителей нет людей с незавершёнными заданиями.")
        return Screen("\n".join(lines), keyboard(period_buttons("fa:progress", days),
                      (("↻ Обновить", f"fa:progress:{days}"),), back, _HOME))
    data = cohort_metrics(s, worker_id, [bot_id], days).get(bot_id, FunnelCohort())
    lines = [f"**▤ Статистика · {PERIODS[days]}**", "Первые запуски по времени Киева. Без тестов.", ""]
    if data.starts:
        def metric(label, count):
            return f"{label} · **{fmt_count(count)}** · {data.share(count)}"

        lines.extend((
            f"Новые посетители · **{fmt_count(data.starts)}**", "",
            "**Задания**", metric("Открыли", data.entered), metric("Завершили все этапы", data.finished), "",
            "**Ссылка**", metric("Получили ссылку", data.shown),
            ("Для своей ссылки подписки и заявки не проверяются." if own or data.external == data.starts else
             f"Проверка оффера · **{fmt_count(data.confirmed)}**" if data.external else metric("Прошли проверку", data.confirmed)),
            "", "Доли от всех новых посетителей бота. Показ ссылки не подтверждает переход или начисление.",
        ))
        if not own and 0 < data.external < data.starts:
            lines.append(f"Своя ссылка · {data.external}. Оффер · {data.starts - data.external}. Задания и показы общие.")
    else:
        lines.append("За период новых посетителей пока нет.")
    return Screen("\n".join(lines), keyboard(period_buttons("fa:stats", days),
                  (("По этапам", f"fa:progress:{days}"), ("По дням", f"fa:days:{days}")),
                  (("▤ Активность и блокировки", f"fa:activity:{days}"),),
                  (("↻ Обновить", f"fa:stats:{days}"),), _HOME))


def admin_action(bot_id, generation, user_id, args, *, expected=None, value=None):
    action = args[0] if args else ""
    if expected is None and action in {"drop", "reset"}:
        action += "_confirm"
    writing = action in _MUTATIONS or value is not None
    with session() as s, s.begin():
        if writing and expected is not None:
            begin_sqlite_immediate(s)
        funnel = admin_context(s, bot_id, generation, user_id)
        if not funnel:
            return Screen("Действие недоступно.", alert=True)
        if writing and expected is not None:
            funnel = bot_funnel(s, s.get(FunnelBot, bot_id), lock=True, refresh=True)
            if not admin_context(s, bot_id, generation, user_id):
                return Screen("Карточка изменилась. Откройте /admin.", alert=True)
        cfg = settings(funnel)
        worker = s.get(Worker, funnel.worker_id)
        mode = policy(s, funnel.worker_id).mode
        personal = bool(cfg.get(DESTINATION)) or not mode.links
        if not mode.broadcast and (action in {"broadcast_menu", "publish_confirm", "publish", "cancel_broadcast"} or "broadcast" in args):
            return Screen("Пока недоступно.", keyboard(_HOME))
        if personal and any(arg in {"gate", "custom_url", "verify_button", "delay", "set_delay", "success", "reminder"} for arg in args):
            return Screen("Для своей ссылки проверка подписки отключена.", keyboard(_HOME))
        if (writing or expected is not None) and expected != funnel.config_version:
            target = "fa:preview" if action == "preview" else "fa:stages" if action in _STAGE_ACTIONS | {"new"} else "fa:home"
            return Screen("Настройки уже изменились. Откройте актуальный экран и повторите действие.",
                          keyboard((("↻ Открыть актуальный экран", target),)))
        if action == "activity" and len(args) == 2 and args[1] in {"1", "y", "7", "30", "all"}:
            return Screen(activity(s, bot_id, args[1]), keyboard(*period_rows("fa:activity", args[1]),
                          (("‹ Статистика", "fa:stats:7"),), _HOME))
        if action in {"stats", "progress", "days"}:
            return _statistics(s, funnel, args)
        note = ""
        if action == "comments":
            return _comment_menu(funnel, cfg)
        if action == "set_photos" and len(args) == 3 and args[2] in _PHOTO_PRESETS:
            args, value = ["field", args[1], "photos"], args[2]
            action = "field"
        if action in {"source", "style", "format"} and len(args) >= 2:
            result = _post_tool(funnel, _display_config(cfg, personal=personal), args)
            if isinstance(result, Screen):
                return result
            args, value = result
            action = args[0]
        if action == "media" and value is not None:
            target = _media_target(cfg, args, funnel)
            if target is None:
                return Screen("Этот экран уже изменился.", keyboard(_HOME))
            fields, field, back = target
            if value == "-":
                fields.pop(field, None)
            elif isinstance(value, dict):
                asset = FunnelMedia(worker_id=funnel.worker_id, file_bot_id=bot_id, **value)
                s.add(asset)
                fields[field] = asset.id
            else:
                return Screen("Пришлите медиафайл или «-», чтобы удалить вложение.", retry_input=True)
            _save(funnel, cfg)
            if field == "media_id":
                return _stage_card(funnel, cfg, int(args[1]), "✓ Медиа сохранено.\n\n")
            return Screen("✓ Медиа сохранено.", keyboard((("‹ К настройке", back),), _HOME))
        if action in {"broadcast_menu", "publish_confirm", "publish", "cancel_broadcast"}:
            broadcast = s.get(FunnelBroadcast, bot_id, with_for_update=writing)
            running = bool(broadcast and broadcast.generation == generation and broadcast.status == "queued")
            if action == "cancel_broadcast" and running:
                broadcast.status = "cancelled"
                running = False
            if action in {"publish_confirm", "publish"} and not running:
                message = cfg["broadcast"]
                attachment = cfg.get("media", {}).get("broadcast")
                audience = s.scalar(select(func.count()).select_from(FunnelViewer).where(
                    FunnelViewer.bot_id == bot_id, FunnelViewer.test.is_(False), reachable()
                ))
                if not audience or not (message or attachment):
                    return Screen("Для рассылки нужны подписчики бота и текст или вложение.",
                                  keyboard((("‹ К рассылке", "fa:broadcast_menu"),)))
                if action == "publish_confirm":
                    return Screen(f"**Запустить рассылку?**\n\nПолучателей · {audience}",
                                  keyboard((("Запустить рассылку", _versioned("fa:publish", funnel), "primary"),),
                                           (("‹ К рассылке", "fa:broadcast_menu"),)))
                if message and not allows_input(s, worker, (message,)):
                    return Screen(RESTRICTED, keyboard((("‹ К рассылке", "fa:broadcast_menu"),)))
                next_run = ((broadcast.run_id or 1) + 1) if broadcast else 1
                broadcast = s.merge(FunnelBroadcast(bot_id=bot_id, run_id=next_run, generation=generation, started_at=utcnow(),
                                                    text=message, media_id=attachment, cursor=0, sent=0, status="queued"))
                _save(funnel, cfg)
                running = True
            return _broadcast_card(funnel, broadcast, cfg, running=running)
        if action == "save_template":
            if args[1:] and args[1:] != [_template_signature(s.get(FunnelTemplate, funnel.worker_id))]:
                return Screen("Шаблон изменился. Открой его заново.", keyboard((("‹ К шаблону", "fa:template"),)))
            save_template(s, funnel)
            action = "template"
            note = "✓ Шаблон сохранён. Новые боты начнут с него.\n\n"
        elif action in {"apply_template_confirm", "apply_template"}:
            saved = s.get(FunnelTemplate, funnel.worker_id)
            back = (("‹ К шаблону", "fa:template"),)
            if not saved:
                return Screen("Сначала сохрани настройки одной из воронок как шаблон.", keyboard(back))
            signature = _template_signature(saved)
            if action == "apply_template_confirm":
                target = _versioned(f"fa:apply_template:{signature}", funnel)
                return Screen("**Применить шаблон к этому боту?**\n\n"
                              "Для новых посетителей заменятся тексты, этапы, медиа и напоминания. "
                              "Ссылки и статистика сохранятся.",
                              keyboard((("Применить", target, "primary"),), back))
            if args[1:] != [signature]:
                return Screen("Шаблон изменился. Открой подтверждение заново.", keyboard(back))
            cfg = load_template(s, worker, saved)
            if not apply_template(funnel, cfg):
                return Screen("В шаблоне меньше этапов. Сначала перенеси кнопки с лишних этапов в Hub.", keyboard(back))
            action = "template"
            note = "✓ Шаблон применён.\n\n"
        if action == "reset":
            cfg = default_config()
            if not apply_template(funnel, cfg):
                return Screen("Сначала перенеси кнопки с этапов после третьего в Hub.", keyboard(_HOME))
            action = "template"
            note = "✓ Базовые настройки восстановлены.\n\n"
        elif action == "new":
            if len(cfg["stages"]) >= 10:
                return Screen("В воронке может быть до 10 этапов.", alert=True)
            cfg["stages"].append({"text": "Выполните шаг и нажмите «Готово».", "photos": 0, "phrases": []})
            _save(funnel, cfg)
            return _stage_card(funnel, cfg, len(cfg["stages"]) - 1, "✓ Этап добавлен.\n\n")
        elif action in _STAGE_ACTIONS:
            index = _stage_index(args, cfg)
            if index is None:
                return _stage_list(funnel, cfg, "Этап уже изменился.\n\n", personal=personal)
            stage = cfg["stages"][index]
            if action == "insert":
                if "{comment}" in stage["text"]:
                    return _stage_card(funnel, cfg, index)
                if len(stage["text"]) + len("\n\n{comment}") > 1600:
                    return _stage_card(funnel, cfg, index, "Текст слишком длинный. Освободите место для {comment}.\n\n")
                stage["text"] += "\n\n{comment}"
                _save(funnel, cfg)
                return _stage_card(funnel, cfg, index, "✓ Список вставлен в конец текста.\n\n")
            if action in {"variants", "variant", "remove_confirm", "remove"}:
                phrases = stage["phrases"]
                if len(args) != 3 or args[2] not in map(str, range(MAX_STAGE_PHRASES)):
                    return _stage_card(funnel, cfg, index)
                pos = int(args[2])
                if action == "variants":
                    return _variant_list(funnel, stage, index, pos)
                page = pos // _PAGE_SIZE
                if pos >= len(phrases):
                    return _variant_list(funnel, stage, index, page)
                back = (("‹ К списку", _versioned(f"fa:variants:{index}:{page}", funnel)),)
                if action == "remove_confirm":
                    return Screen(f"**Удалить комментарий {pos + 1}?**\n\n{phrases[pos]}",
                                  keyboard((("Удалить", _versioned(f"fa:remove:{index}:{pos}", funnel), "danger"),), back))
                if action == "remove":
                    phrases.pop(pos)
                    _save(funnel, cfg)
                    return _variant_list(funnel, stage, index, page, "✓ Удалено.\n\n")
                if value is not None:
                    try:
                        if len(value.splitlines()) != 1:
                            raise ValueError("Отправьте один комментарий в одну строку.")
                        if default_comment(value):
                            raise ValueError("Это пример по умолчанию. Пришлите свой комментарий.")
                        updated, skipped = parse_phrases(value, phrases[:pos] + phrases[pos + 1:])
                        if skipped:
                            raise ValueError("Такой комментарий уже есть. Пришлите другой.")
                    except ValueError as exc:
                        return Screen(str(exc), keyboard(back), retry_input=True)
                    if not allows_input(s, worker, (updated[-1],), previous_texts=(phrases[pos],)):
                        return Screen(RESTRICTED, keyboard(back), retry_input=True)
                    phrases[pos] = updated[-1]
                    _save(funnel, cfg)
                    return _variant_list(funnel, stage, index, page, "✓ Комментарий обновлён.\n\n")
                return _variant_list(funnel, stage, index, page)
            if action == "drop_confirm":
                return Screen(f"**Удалить этап {index + 1}?**\n\n{_clip(stage['text'], 260)}",
                              keyboard((("Удалить", _versioned(f"fa:drop:{index}", funnel), "danger"),),
                                       (("‹ К этапу", _versioned(f"fa:stage:{index}", funnel)),)))
            if action == "drop":
                extras = cfg.get("_buttons", [])
                if any(b["where"] == str(index + 1) for b in extras):
                    return _stage_card(funnel, cfg, index, "Сначала перенеси кнопки этапа в Hub → Мои ссылки.\n\n")
                for button in extras:
                    if button["where"].isdigit() and int(button["where"]) > index + 1:
                        button["where"] = str(int(button["where"]) - 1)
                cfg["stages"].pop(index)
                _save(funnel, cfg)
                return _stage_list(funnel, cfg, "✓ Этап удалён.\n\n", personal=personal)
            if action == "move":
                shift = {"up": -1, "down": 1}.get(args[2]) if len(args) == 3 else None
                if shift is None or not 0 <= index + shift < len(cfg["stages"]):
                    return _stage_card(funnel, cfg, index)
                target = index + shift
                cfg["stages"][index], cfg["stages"][target] = cfg["stages"][target], stage
                left, right = str(index + 1), str(target + 1)
                for button in cfg.get("_buttons", []):
                    button["where"] = {left: right, right: left}.get(button["where"], button["where"])
                _save(funnel, cfg)
                return _stage_card(funnel, cfg, target, "✓ Порядок этапов обновлён.\n\n")
            elif action == "field" and value is not None:
                append = args[2:] == ["phrases", "add"]
                field = args[2] if len(args) == 3 or append else None
                if field == "photos":
                    if not value.isascii() or not value.isdecimal() or len(value) > 2 or int(value) > 20:
                        return Screen("Введите число от 0 до 20. Ноль означает проход по кнопке «Готово».",
                                      retry_input=True)
                    stage[field] = int(value)
                elif field == "phrases":
                    if value == "-" and not append:
                        stage[field] = []
                        _save(funnel, cfg)
                        return _stage_card(funnel, cfg, index, "✓ Список очищен.\n\n")
                    previous = [p for p in stage[field] if not default_comment(p)] if append else []
                    try:
                        if value == "-":
                            raise ValueError("Чтобы очистить список, откройте замену фраз.")
                        phrases, skipped = parse_phrases(value, previous)
                        if any(map(default_comment, phrases)):
                            raise ValueError("В списке есть пример по умолчанию. Замените его своим комментарием.")
                    except ValueError as exc:
                        return Screen(f"{exc}\nСписок не изменён. Пришлите исправленный вариант.",
                                      keyboard((("‹ К этапу", _versioned(f"fa:stage:{index}", funnel)),)),
                                      retry_input=True)
                    if not allows_input(s, worker, phrases, previous_texts=stage[field]):
                        return Screen(RESTRICTED, retry_input=True)
                    stage[field] = phrases
                    _save(funnel, cfg)
                    note = f"✓ Сохранено · {len(phrases)} из {MAX_STAGE_PHRASES}"
                    if skipped:
                        note += f"\nПропущено повторов · {skipped}"
                    more = len(phrases) < MAX_STAGE_PHRASES
                    if more:
                        note += f"\nСледующее сообщение дополнит этап {index + 1}. Для смены этапа нажмите кнопку."
                    return _stage_card(funnel, cfg, index, note + "\n\n", keep_adding=more, saved_comments=True)
                elif field in {"text", "words"}:
                    if field == "words":
                        try:
                            value = replace_words(stage["text"], value)
                        except ValueError as exc:
                            return Screen(str(exc), retry_input=True)
                    if not value or len(value) > 1600:
                        return Screen("Текст этапа вместе с оформлением должен занимать до 1600 символов.", retry_input=True)
                    if not allows_input(s, worker, (value,), previous_texts=(stage["text"],)):
                        return Screen(RESTRICTED, retry_input=True)
                    stage["text"] = value
                if field in _STAGE_FIELDS:
                    _save(funnel, cfg)
                    note = "✓ Сохранено.\n\n"
            return _stage_card(funnel, cfg, index, note)
        elif action in _TEXTS and value is not None:
            _, limit = _TEXTS[action]
            if action == "custom_url":
                url = "" if value == "-" else manual_url(value)
                if url is None:
                    return Screen("Отправьте ссылку HTTP/HTTPS или «-», чтобы убрать её.", retry_input=True)
                if url and not allows_input(s, worker, urls=(url,), previous_urls=(cfg.get(action, ""),)):
                    return Screen(RESTRICTED, retry_input=True)
                value = url
            elif not allows_input(s, worker, (value,), previous_texts=(cfg[action],)):
                return Screen(RESTRICTED, retry_input=True)
            optional = {"custom_url", "broadcast"} | _OFFER_BUTTONS
            if action in optional - {"custom_url"} and value == "-":
                value = ""
            if action in _OFFER_BUTTONS:
                value = " ".join(value.split())
            if (not value and action not in optional) or len(value) > limit:
                return Screen(f"Введите текст длиной до {limit} символов.", retry_input=True)
            cfg[action] = value
            _save(funnel, cfg)
            action = _text_section(action)
            note = "✓ Сохранено.\n\n"
            if action == "broadcast_menu":
                job = s.get(FunnelBroadcast, bot_id)
                running = bool(job and job.generation == generation and job.status == "queued")
                return _broadcast_card(funnel, job, cfg, running=running, note=note)
        elif action == "unique_photos":
            cfg[action] = not cfg[action]
            _save(funnel, cfg)
            action = "protection"
        elif action == "gate":
            cfg["gate"] = "off" if cfg["gate"] == "offer" else "offer"
            _save(funnel, cfg)
            action = "entry"
        elif action.startswith("set_") and action.removeprefix("set_") in _DELAYS:
            field = action.removeprefix("set_")
            choices = {str(item): item for item in _DELAYS[field][3]}
            if len(args) != 2 or args[1] not in choices:
                return Screen("Выберите значение кнопкой.", alert=True)
            cfg[field] = choices[args[1]]
            _save(funnel, cfg)
            action = {"delay": "finish", "photo_delay": "protection"}.get(field, "followups")
            note = "✓ Сохранено.\n\n"
        if action == "stages":
            return _stage_list(funnel, cfg, personal=personal)
        if action == "preview":
            return _preview(s, funnel, cfg, args, user_id)
        if action in _DELAYS:
            title, label, unit, choices = _DELAYS[action]
            buttons = tuple((("✓ " if item == cfg[action] else "") + _duration(item, unit),
                             _versioned(f"fa:set_{action}:{item}", funnel),
                             "success" if item == cfg[action] else None) for item in choices)
            target = {"delay": "finish", "photo_delay": "protection"}.get(action, "followups")
            back = (("‹ " + title, f"fa:{target}"),)
            return Screen(f"**Задержка {label}**\n\nСейчас · {_duration(cfg[action], unit)}",
                          keyboard(buttons[:3], buttons[3:], back))
        if action == "reset_confirm":
            return Screen("**Восстановить базовые настройки?**\n\n"
                          "Заменятся текущие тексты, этапы, напоминание и параметры скриншотов. "
                          "Сохранённый шаблон останется доступен.",
                          keyboard((("Восстановить", _versioned("fa:reset", funnel), "danger"),),
                                   (("‹ К шаблонам", "fa:template"),)))
        if action == "template":
            saved = s.get(FunnelTemplate, funnel.worker_id)
            status = ("Сохранённая копия в актуальном состоянии." if saved and saved.config == template_payload(cfg) else
                      "Есть сохранённая копия. Текущие настройки отличаются." if saved else
                      "Сохрани настройки, чтобы перенести их в другую свою воронку.")
            if note and content_warning(cfg, personal=personal):
                note += content_warning(cfg, personal=personal) + "\n\n"
            return Screen(f"**Шаблон воронки**\n\n{note}{status}\n\n"
                          "Для новых ботов · " + ("мой шаблон" if saved else "Комментарии · 3 этапа") +
                          ". Адреса кнопок и рассылки остаются у каждого бота свои.", keyboard(
                (("Сохранить для новых ботов", _versioned(f"fa:save_template:{_template_signature(saved)}", funnel)),),
                (("Применить сохранённый шаблон", "fa:apply_template_confirm", "primary"),) if saved else (),
                (("Вернуть «Комментарии»", "fa:reset_confirm"),), _HOME))
        if action == "offer_buttons":
            offer, _ = destination(s, funnel)
            if personal:
                return Screen(f"**Кнопка ссылки**\n\n{note}{cfg.get('offer_button') or 'Открыть ссылку'}",
                              keyboard((("Изменить подпись", "fa:offer_button"),), (("‹ К первому экрану", "fa:entry"),), _HOME))
            join, verify = offer_button_labels(offer, cfg)
            return Screen(f"**Кнопки оффера**\n\n{note}Переход · {join}\nПроверка · {verify}", keyboard(
                (("Изменить подпись перехода", "fa:offer_button"),),
                (("Изменить подпись проверки", "fa:verify_button"),),
                (("‹ К первому экрану", "fa:entry"),), _HOME))
        if action == "entry":
            if personal:
                return Screen(f"**Первый экран**\n\n{note}{_post_summary(_display_config(cfg, personal=True), 'intro', 'Приветствие')}\n\n"
                              "Своя ссылка · без проверки подписки", keyboard(
                    (("Текст приветствия", "fa:intro"), ("Кнопка заданий", "fa:intro_button")),
                    (("Кнопка ссылки", "fa:offer_buttons"), ("Медиа", _versioned("fa:media:intro", funnel))),
                    (("Посмотреть приветствие", "fa:preview:intro:entry"),), _HOME))
            button = cfg["intro_button"] if cfg["stages"] else "Нет этапов, вместо заданий доступна проверка"
            gate = ("Сначала нужно выполнить действие в канале." if cfg["gate"] == "offer"
                    else "Задания доступны сразу.") if cfg["stages"] else ""
            return Screen(f"**Первый экран**\n\n{note}{_post_summary(cfg, 'intro', 'Приветствие')}\n\n"
                          f"К заданиям · {button}\nДополнительная ссылка · {_clip(cfg.get('custom_url') or 'нет', 80)}\n"
                          f"{gate}", keyboard(
                (("Текст приветствия", "fa:intro"), ("Подпись кнопки", "fa:intro_button")),
                (("Кнопки оффера", "fa:offer_buttons"), ("Дополнительная ссылка", "fa:custom_url")),
                (("Медиа приветствия", _versioned("fa:media:intro", funnel)),),
                ((f"Проверка перед заданиями · {'Вкл.' if cfg['gate'] == 'offer' else 'Выкл.'}",
                  _versioned("fa:gate", funnel)),),
                (("Посмотреть приветствие", "fa:preview:intro:entry"),), _HOME))
        if action == "finish":
            if personal:
                return Screen(f"**Финал**\n\n{note}{_post_summary(_display_config(cfg, personal=True), 'final', 'После последнего этапа')}\n\n"
                              "Проверка и напоминание о подписке отключены. Проверьте текст перед запуском.", keyboard(
                    (("Текст финала", "fa:final"), ("Медиа", _versioned("fa:media:final", funnel))),
                    (("Посмотреть финал", "fa:preview:final:finish"),), _HOME))
            return Screen(f"**Финал и напоминание**\n\n{note}{_post_summary(cfg, 'final', 'После последнего этапа')}\n\n"
                          f"{_post_summary(cfg, 'success', 'После успешной проверки')}\n\n"
                          f"{_post_summary(cfg, 'reminder', 'Если действие не подтверждено')}\n"
                          f"Задержка · {_duration(cfg['delay'], 'мин')}",
                          keyboard(
                (("Финальный текст", "fa:final"), ("Текст подтверждения", "fa:success")),
                (("Текст напоминания", "fa:reminder"),),
                (("Медиа финала", _versioned("fa:media:final", funnel)),
                 ("Медиа подтверждения", _versioned("fa:media:success", funnel))),
                (("Медиа напоминания", _versioned("fa:media:reminder", funnel)),),
                (("Выбрать время напоминания", "fa:delay"),),
                (("Посмотреть финал", "fa:preview:final:finish"),), _HOME))
        if action == "followups":
            start = _duration(cfg["start_delay"], "мин")
            photos = _duration(cfg["screenshots_delay"], "мин")
            return Screen(f"**Напоминания в процессе**\n\n{note}"
                          f"{_post_summary(cfg, 'start_reminder', 'Не открыл задания')}\nЗадержка · {start}\n\n"
                          f"{_post_summary(cfg, 'screenshots_reminder', 'Не прислал все скриншоты')}\nЗадержка · {photos}",
                          keyboard(
                (("✎ До заданий", "fa:start_reminder"), ("Время · " + start, "fa:start_delay")),
                (("✎ Скриншоты", "fa:screenshots_reminder"), ("Время · " + photos, "fa:screenshots_delay")),
                _HOME))
        if action == "protection":
            return Screen(f"**Приём скриншотов**\n\n{note}Задержка ответа на альбом · {_duration(cfg['photo_delay'], 'сек')}",
                          keyboard(
                ((f"Дубли · {'Отклонять' if cfg['unique_photos'] else 'Принимать'}",
                  _versioned("fa:unique_photos", funnel)),),
                (("Выбрать задержку ответа", "fa:photo_delay"),), _HOME))
        offer, link = destination(s, funnel)
        status = "На паузе" if funnel.paused else "Выдача включена" if link else "Ожидает ссылку"
        title = _clip(offer.title, 160) if offer else "Не назначен"
        warning = content_warning(cfg, personal=personal)
        photos = sum(stage["photos"] for stage in cfg["stages"])
        return Screen(
            f"**Настройки воронки** · @{s.get(FunnelBot, bot_id).username}\n\n{status}\n"
            + ("Своя ссылка · без проверки подписки\n" if personal else f"Оффер · {title}\n") +
            f"Этапов · {len(cfg['stages'])}  /  скриншотов · {photos}\n\n"
            "Изменения видят новые посетители. У тех, кто уже начал, остаётся прежняя версия."
            + ("\n\n" + warning if warning else ""),
            keyboard((("Первый экран", "fa:entry"), ("Этапы", "fa:stages")),
                     ((("! " if warning else "≋ ") + "Комментарии и слова", "fa:comments"),),
                     (("Финал" if personal else "Финал и напоминание", "fa:finish"), ("Приём скриншотов", "fa:protection")),
                     (("Напоминания в процессе", "fa:followups"),) + ((("Рассылка", "fa:broadcast_menu"),) if mode.broadcast else ()),
                     (("▶ Предпросмотр", "fa:preview", "primary"), ("▤ Статистика", "fa:stats:7")),
                     (("Шаблон воронки", "fa:template"),)),
        )


def _save(funnel, cfg):
    # SQLAlchemy JSON does not track edits to nested dictionaries in-place.
    from sqlalchemy.orm.attributes import flag_modified

    removed_at = (funnel.config or {}).get("_external_links_removed_at")
    if url := (funnel.config or {}).get(DESTINATION):
        cfg[DESTINATION] = url
    if extras := (funnel.config or {}).get("_buttons"):
        cfg.setdefault("_buttons", extras)
    if removed_at:
        cfg["_external_links_removed_at"] = removed_at
    funnel.config = cfg
    flag_modified(funnel, "config")
    funnel.config_version += 1


def admin_prompt(bot_id, generation, user_id, args, *, expected=None):
    with session() as s:
        funnel = admin_context(s, bot_id, generation, user_id)
        if not args or not funnel or (expected is not None and expected != funnel.config_version):
            return None
        cfg = settings(funnel)
        mode = policy(s, funnel.worker_id).mode
        if "broadcast" in args and not mode.broadcast:
            return None
        if (cfg.get(DESTINATION) or not mode.links) and any(
                arg in {"custom_url", "verify_button", "success", "reminder"} for arg in args):
            return None
        if args[0] == "media":
            target = _media_target(cfg, args, funnel)
            if target is None:
                return None
            fields, field, back = target
            status = "Вложение добавлено." if fields.get(field) else "Вложения пока нет."
            return funnel.config_version, Screen(
                f"**Медиа сообщения**\n\n{status}\nПришлите фото, GIF, видео, аудио или файл до 10 МБ. "
                "Для удаления отправьте «-».", keyboard((("× Отменить", back),)),
            )
        if is_post(args):
            if args[0] == "field" and _stage_index(args, cfg) is None:
                return None
            personal = bool(cfg.get(DESTINATION)) or not mode.links
            display = _display_config(cfg, personal=personal)
            return funnel.config_version, _post_prompt(funnel, display, args, personal=personal)
        if args[0] == "variant" and len(args) == 3:
            index = _stage_index(args, cfg)
            if index is None or args[2] not in map(str, range(len(cfg["stages"][index]["phrases"]))):
                return None
            pos = int(args[2])
            current = cfg["stages"][index]["phrases"][pos]
            warning = "\n! Комментарий по умолчанию" if default_comment(current) else ""
            markup = keyboard()
            if len(current.encode("utf-16-le")) <= 512:
                _copy_row(markup, ("⧉ Скопировать", current))
            markup.inline_keyboard.extend(keyboard(
                (("Удалить", _versioned(f"fa:remove_confirm:{index}:{pos}", funnel), "danger"),),
                (("‹ К списку", _versioned(f"fa:variants:{index}:{pos // _PAGE_SIZE}", funnel)),),
            ).inline_keyboard)
            return funnel.config_version, Screen(
                f"**Этап {index + 1} · Комментарий {pos + 1}**{warning}\n\n<code>{current}</code>\n\n"
                f"Пришлите замену одной строкой до {MAX_PHRASE_LENGTH} символов.", markup)
        if args[0] in _TEXTS:
            key = args[0]
            label, limit = _TEXTS[key]
            current = cfg.get(key) or "Не задано"
            back = f"fa:{_text_section(key)}"
            if key == "custom_url":
                hint = ("Отправьте ссылку HTTP/HTTPS. Чтобы убрать её, отправьте «-». "
                        "Используйте адрес, разрешённый настройками воронки.")
            else:
                hint = f"Отправьте подпись до {limit} символов. На кнопках доступен только обычный текст."
                if key in _OFFER_BUTTONS:
                    hint += "\nОтправьте «-», чтобы вернуть стандартную подпись."
        elif args[0] == "field" and (len(args) == 3 or args[2:] == ["phrases", "add"]) and args[2] in _STAGE_FIELDS:
            index = _stage_index(args, cfg)
            if index is None:
                return None
            key = args[2]
            label = f"Этап {index + 1} · {_STAGE_FIELDS[key]}"
            stage = cfg["stages"][index]
            back = _versioned(f"fa:stage:{index}", funnel)
            if key == "words":
                block = word_block(stage["text"])
                if not block:
                    return None
                warning = "\n! В тексте остались слова из шаблона." if default_words(stage) else ""
                return funnel.config_version, Screen(
                    f"**{label}**{warning}\n\n{block[0]}\n\nПришлите новый список, по одному запросу на строку. "
                    "Бот сам расставит кавычки. Остальной текст этапа сохранится.",
                    keyboard((("Изменить весь текст", _versioned(f"fa:field:{index}:text", funnel)),),
                             (("‹ К этапу", back), ("‹ Все списки", "fa:comments"))))
            current = stage[key]
            if key == "phrases":
                append = args[3:] == ["add"]
                stock = next((i for i, phrase in enumerate(current) if default_comment(phrase)), None)
                custom = any(not default_comment(p) for p in current)
                if append:
                    mode = "Новые строки дополнят ваши варианты." + (" Примеры по умолчанию уберём." if stock is not None else "")
                elif stock is not None and not custom:
                    mode = "Обязательно пришлите свои комментарии. Они заменят примеры."
                elif current:
                    mode = "Первая отправка заменит весь список. Следующие дополнят его."
                else:
                    mode = "Пришлите свои комментарии для этого этапа."
                toggle = ("Заменить список", "") if append else ("＋ Добавить к текущим", ":add")
                buttons = []
                if current:
                    if stock is not None and len(current) > 1:
                        buttons.append(((f"! Изменить пример №{stock + 1}", _versioned(f"fa:variant:{index}:{stock}", funnel)),))
                    buttons.append((("✎ Изменить по одному", _versioned(f"fa:variants:{index}:0", funnel)),))
                    if append or (custom and len(current) < MAX_STAGE_PHRASES):
                        buttons.append(((toggle[0], _versioned(f"fa:field:{index}:phrases{toggle[1]}", funnel)),))
                    if "{comment}" not in stage["text"]:
                        buttons.append((("＋ Вставить список в конец текста", _versioned(f"fa:insert:{index}", funnel)),))
                buttons.append((("Текст этапа", _versioned(f"fa:field:{index}:text", funnel)),
                                ("▶ Посмотреть", _versioned(f"fa:preview:stage:{index}:card", funnel))))
                buttons.append((("‹ К этапу", back), ("‹ Все списки", "fa:comments")))
                sample = _clip("\n".join(("! " if default_comment(p) else "") + p for p in current), 850) if current else "Пока нет вариантов."
                clear = "\nЧтобы очистить список, отправьте «-»." if current and not append else ""
                return funnel.config_version, Screen(
                    f"**{label}**\n{_stage_hint(stage)}\n\n{_comment_summary(stage)}\n{sample}\n\n"
                    f"**{mode}**\nОдин вариант на строку. Можно отправить TXT в UTF-8 до 256 КБ.\n"
                    f"До {MAX_STAGE_PHRASES} вариантов по {MAX_PHRASE_LENGTH} символов. Повторы пропустим. "
                    f"Посетитель увидит до {STAGE_VARIANTS} вариантов на месте {{comment}}.{clear}",
                    keyboard(*buttons),
                )
            choices = tuple((("✓ " if str(current) == count else "") + count,
                             _versioned(f"fa:set_photos:{index}:{count}", funnel)) for count in _PHOTO_PRESETS)
            return funnel.config_version, Screen(
                f"**{label}**\n\nСейчас · {current}\nВыберите количество или отправьте число от 0 до 20. "
                "При 0 посетитель нажимает «Готово».\n\nЧисло в тексте задания меняется отдельно.",
                keyboard(choices, (("× Отменить", back),)))
        else:
            return None
        return funnel.config_version, Screen(
            f"**{label}**\n\nСейчас\n{_clip(str(current), 1750)}\n\n{hint}",
            keyboard((("× Отменить", back),)),
        )


async def send_screen(bot, update, screen, *, fresh=False):
    if not screen:
        return False
    query, message = update.callback_query, update.message
    if query:
        try:
            await bot.answer_callback_query(query.id, text=screen.text if screen.alert else None, show_alert=screen.alert)
        except TelegramBadRequest as exc:
            if not any(reason in str(exc).lower() for reason in ("query is too old", "query id is invalid")):
                raise
        if screen.alert:
            return False
        message = query.message
        from funnel_delivery import fits_message
        if (not fresh and not screen.media_id and query.data.startswith("fa:") and hasattr(message, "edit_text")
                and (screen.copy_source or fits_message(screen.text))):
            try:
                rendered = f"<pre>{escape(screen.text, quote=False)}</pre>" if screen.copy_source else display_text(screen.text)
                await bot.edit_message_text(rendered, chat_id=message.chat.id, message_id=message.message_id,
                                            reply_markup=screen.markup, parse_mode="HTML",
                                            link_preview_options={"is_disabled": True})
            except TelegramBadRequest as exc:
                reason = str(exc).lower()
                if "message is not modified" in reason:
                    return True
                if not any(item in reason for item in (
                    "message to edit not found", "message can't be edited", "there is no text in the message to edit"
                )):
                    raise
            except TelegramNotFound:
                pass
            else:
                return True
    if screen.copy_source:
        await bot.send_message(message.chat.id, f"<pre>{escape(screen.text, quote=False)}</pre>",
                               reply_markup=screen.markup, parse_mode="HTML")
        return True
    if screen.delay:
        await asyncio.sleep(screen.delay)
    from funnel_delivery import send_payload

    return await send_payload(bot, message.chat.id, screen)
