"""Compact owner screens shared by Telegram rendering and mobile previews."""
from __future__ import annotations

import html

from autoresponder_admin_store import MASS_DELAY_MIN_SECONDS, MASS_DELAY_MAX_SECONDS
from autoresponder_content import TYPE_LABELS
from autoresponder_ui import keyboard, number, shorten
from autoresponder_presentation import STATE_LABELS, STATE_ICONS, responder_state, rich_article
from rich_ui import RichPanel, details


def owner_keyboard(rows):
    markup = keyboard(rows)
    for row in markup.inline_keyboard:
        for button in row:
            parts = (button.callback_data or "").split(":")
            action = ":".join(parts[:2])
            if action in {"ara:access", "arq:toggle", "arq:apply"} and len(parts) >= 4:
                choice = parts[3]
                button.style = "success" if choice == ("0" if action == "ara:access" else "1") else "danger"
            elif action in {"arc:launch", "arc:resume", "arc:done", "arq:save"}:
                button.style = "success"
            elif action in {"arc:delete_apply", "arc:discard_apply", "arc:cancel_apply", "ara:detach_ok"}:
                button.style = "danger"
            elif not button.text.startswith(("←", "↻")) and action in {
                "arc:mass_new", "arc:preview", "arc:content", "arc:results", "arq:edit", "ars:conversion",
            }:
                button.style = "primary"
            elif action == "ara:users" and len(parts) > 2 and parts[2] == "attention":
                if button.text.startswith("⚠"):
                    button.style = "primary"
    return markup


def control_panel(snapshot):
    states = snapshot["states"]
    attention = int(states.get("attention", 0))
    traffers_enabled = snapshot.get("traffers_enabled", True)
    text = (
        "🎛 <b>Управление автоответчиками</b>\n"
        f"Трафферов в разделе: <b>{number(snapshot['participants'])}</b>\n"
        f"Доступ трафферам: <b>{'● включён' if traffers_enabled else '○ отключён (только владелец)'}</b>\n\n"
        "<b>🔌 Рабочие аккаунты</b>\n"
        f"● Работают <b>{number(states.get('running'))}</b> · ‖ На паузе <b>{number(states.get('paused'))}</b>\n"
        f"⚠ Требуют внимания <b>{number(attention)}</b>\n"
        f"○ Нужна настройка <b>{number(states.get('setup'))}</b> · × Запрещены <b>{number(states.get('denied'))}</b>\n\n"
        "<b>📤 Отправка постов</b>\n"
        f"Рассылки: <b>{number(snapshot['campaign_running'])}</b> активны · <b>{number(snapshot['campaign_paused'])}</b> на паузе\n"
        f"Пост по условию: <b>{'включён' if snapshot['request_enabled'] else 'выключен'}</b>\n"
        f"В очереди автоответов: <b>{number(snapshot['reply_queue'])}</b>"
    )
    if not snapshot["participants"]:
        text += "\n\nПока нет настроенных автоответчиков. Откройте список трафферов: подключение выполняется из личного профиля."
    sources = snapshot["deliveries"]
    if any(sources.values()):
        text += "\n\n<b>Отправлено сообщений · за всё время</b>\n"
        text += "\n".join(
            f"{label}: <b>{number(sources.get(key, {}).get('sent'))}</b>"
            for key, label in (("auto", "Автоответы"), ("broadcast", "Рассылки"), ("request", "Пост по условию"))
        )
    target = "configured" if snapshot["participants"] else "all"
    refresh = ("↻ Обновить", "ara:home")
    attention_link = (f"⚠ Внимание · {number(attention)}", "ara:users:attention:0")
    back = [("← Личный автоответчик", "ar:home")]
    rows = [
        [("👥 Аккаунты", f"ara:users:{target}:0"), attention_link if attention else refresh],
        [("⌕ Найти аккаунт", "ara:account_search"), ("📈 Конверсия", "ars:conversion:0:0")],
        [("📣 Рассылка по всем", "arc:mass_new"), ("📨 Рассылки", "arc:home")],
        [("◇ Пост по условию", "arq:home"), ("▤ Статистика", "ars:all:0:0")],
        [("≡ История", "arh:home"), ("ⓘ Помощь", "ara:help")],
        back + ([refresh] if attention else []),
    ]
    return rich_article(text, folds=("<b>Отправлено сообщений · за всё время</b>",)), rows


def worker_card_panel(info, *, owner_target=False, date_label):
    w, p, a = (info[key] or {} for key in ("worker", "profile", "account"))
    state, reason = responder_state(info["responder_data"])
    if state == "paused":
        reason = "Автоответчик выключен. Траффер может включить его из своего профиля."
    elif state == "setup":
        reason = (
            "Траффер ещё не подключил рабочий аккаунт." if not p.get("active_account_id") else
            "Трафферу нужно добавить текст ответа." if not str(p.get("reply_text") or "").strip() else
            "Трафферу нужно добавить свою рабочую ссылку."
        )
    elif state == "denied":
        reason = "Действует персональный запрет. Настройки сохранены; повторное включение заблокировано."
    elif state == "attention":
        if not info["responder_data"].get("worker_access", True):
            reason = "Доступ траффера к боту заблокирован. Автоответы недоступны." if w["is_blocked"] else "Траффер ещё не одобрен в боте. До одобрения автоответы недоступны."
        elif not info["responder_data"].get("binding_valid", True):
            reason = "Привязка аккаунта изменилась. Трафферу нужно проверить или заменить рабочий аккаунт."
        elif not info["responder_data"].get("connection_enabled"):
            reason = "Рабочий аккаунт отключён. Трафферу нужно восстановить подключение в Telegram."
        else:
            reason = "Нет права отправлять ответы. Трафферу нужно разрешить их в автоматизации чатов Telegram."
    account = "@" + a["username"] if a.get("username") else a.get("name") or "Не подключён"
    text = (
        f"◎ <b>{html.escape(shorten(w['display_name'] or str(w['tg_id']), 70))}</b>\n"
        f"{STATE_ICONS[state]} <b>{STATE_LABELS[state]}</b>\n{html.escape(reason)}\n\n"
        f"Рабочий аккаунт: <b>{html.escape(shorten(account, 70))}</b>\n\n"
        "<b>Ответ собеседнику</b>\n"
        f"<blockquote>{html.escape(shorten(p.get('reply_text') or 'Текст не добавлен', 180))}</blockquote>\n"
        f"Ссылка: {'добавлена' if p.get('button_url') else 'не добавлена'}\n"
        f"{'Текст и кнопка' if p.get('use_button') else 'Текст, затем ссылка'} · {int(p.get('delay_seconds') or 0)} сек.\n\n"
        "<b>Автоответы · всё время</b>\n"
        f"Написали: <b>{number(info['people'])}</b> · получили ответ: <b>{number(info['answered'])}</b>\n"
        f"Полных автоответов: <b>{number(info['full_auto'])}</b> · в очереди: <b>{number(info['queued'])}</b>"
    )
    unknown = int(info["counts"].get("unknown", 0))
    if unknown:
        text += f"\n\n! По всем инструментам: нет подтверждения отправки <b>{number(unknown)}</b> сообщений. Они могли дойти. Подробности — в истории отправок."
    details_text = (
        f"Telegram ID траффера: <code>{w['tg_id']}</code>\n"
        f"Рабочий аккаунт: <code>{a.get('tg_id') or '—'}</code>\n"
        f"В боте с {date_label(w['created_at'])}\nПоследний /start: {date_label(w['last_started_at'])}"
    )
    fallback = text + "\n\n<b>Данные профиля</b>\n" + details_text
    rich = rich_article(text).rich_html + details("Данные профиля", "<p>" + details_text.replace("\n", "<br>") + "</p>")
    rows = []
    if p.get("enabled"):
        rows += [[("Ⅱ Приостановить автоответ", f"ara:pause:{w['id']}")]]
    if a.get("worker_id") == w["id"] and a.get("tg_id") == p.get("active_account_id"):
        rows += [[("⛓ Отвязать рабочий аккаунт", f"ara:detach:{w['id']}:{a['tg_id']}:{p['binding_revision']}")]]
    if not owner_target:
        denied = bool(info["access_denied"])
        if info.get("pairing_request_id") and not denied:
            rows += [[("◎ Рассмотреть заявку на привязку", f"ara:pair:{info['pairing_request_id']}")]]
        rows += [[("✓ Разрешить автоответчик" if denied else "⊘ Запретить автоответчик",
                   f"ara:access:{w['id']}:{int(not denied)}:{info['access_revision']}")]]
        if info.get("pairing_allowed"):
            rows += [[("⊘ Отозвать разрешение на привязку",
                       f"ara:pair_revoke:{w['id']}:{info['access_revision']}")]]
    rows += [
        [("Полный текст", f"ara:text:{w['id']}"), ("Рабочая ссылка", f"ara:link:{w['id']}")],
        *([[("Проверить подключение", f"ara:refresh:{w['id']}")]] if info["connection"] else []),
        [("Статистика", f"ars:worker:{w['id']}:0"), ("Общая карточка", f"adm_w:{w['id']}")],
    ]
    return RichPanel(fallback, rich), rows


def duration(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return " ".join(part for part in (
        f"{hours} ч" if hours else "", f"{minutes} мин" if minutes else "",
        f"{seconds} сек" if seconds else "",
    ) if part) or "0 сек"


def post_title(content, limit=28):
    if not content:
        return "Пост не добавлен"
    first = content[0]
    text = first["kwargs"].get("text") or first["kwargs"].get("caption")
    return shorten(" ".join(str(text).split()), limit) if text else (
        f"Альбом · {len(content)} файлов" if len(content) > 1
        else TYPE_LABELS.get(first["kind"], "Пост")
    )


def post_preview(content, limit=160):
    if not content:
        return "Пока не добавлен. Пришлите текст, медиа или альбом."
    first = content[0]
    kind = f"Альбом · {len(content)} файлов" if len(content) > 1 else TYPE_LABELS[first["kind"]]
    text = first["kwargs"].get("text") or first["kwargs"].get("caption")
    return html.escape(kind) + (
        "\n<blockquote>" + html.escape(shorten(text, limit)) + "</blockquote>" if text else ""
    )


def campaign_panel(c, statuses, *, audience=None, counts=None, preview=False):
    key, automatic = c["id"], c["auto_delay_seconds"] is not None
    mass = c.get("mass", False)
    draft = c["status"] == "draft"
    account_posts = c.get("account_posts") or {}
    own_posts = sum(bool(account_posts.get(str(aid))) for aid in c["senders"])
    ready = bool(c["senders"] and all(account_posts.get(str(aid)) or c["content"] for aid in c["senders"]))
    lines = [
        ("📣 <b>Рассылка по всем</b>" if mass else "◷ <b>Авторассылка</b>" if automatic else "▷ <b>Разовая рассылка</b>"),
        statuses[c["status"]], "",
    ]
    if automatic:
        lines += [f"Таймер: <b>{duration(c['auto_delay_seconds'])}</b> после последнего входящего."]
    if mass:
        lines += [f"Пауза между отправками · <b>{MASS_DELAY_MIN_SECONDS}–{MASS_DELAY_MAX_SECONDS} сек.</b>"]
    lines += [
        f"Аккаунтов: <b>{number(len(c['senders']))}</b> · "
        + ("только Premium" if c["premium_only"] else "все получатели"),
        "Без общего лимита получателей" if automatic else
        "Получатели: <b>все доступные</b>" if mass and not c["recipient_limit"] else
        f"Лимит запуска: <b>{number(c['recipient_limit'])}</b>",
        "", "<b>Посты для отправки</b>",
        f"Отдельные посты: <b>{own_posts} / {len(c['senders'])}</b> аккаунтов.",
        "Общий пост для остальных:\n" + post_preview(c["content"]) if c["content"]
        else "У каждого выбранного аккаунта настроен свой пост." if ready
        else "Общий пост не задан. Добавьте его или настройте пост каждому аккаунту.",
    ]
    rows = []
    if draft:
        if not c["senders"]:
            hint, primary = "1 из 3 · Выберите рабочие аккаунты", ("1. Выбрать аккаунты", f"arc:senders:{key}:0")
        elif not ready:
            hint = "2 из 3 · Добавьте пост для выбранных аккаунтов"
            primary = ("✎ Добавить пост", f"arc:content:{key}") if mass else ("2. Настроить посты", f"arc:posts:{key}:0")
        else:
            hint, primary = "3 из 3 · Проверьте и подтвердите запуск", ("3. Проверить и запустить", f"arc:preview:{key}")
        lines += ["", "<b>" + hint + "</b>"]
        if audience is not None:
            eligible = audience["fresh_count"]
            planned = eligible if automatic or not c["recipient_limit"] else min(eligible, c["recipient_limit"])
            lines += [
                f"Будет поставлено в очередь: <b>{number(planned)}</b> из {number(eligible)} подходящих." if mass else
                f"Сейчас подходят: <b>{number(planned)}</b> отправок.",
                "Новые подходящие контакты будут добавляться автоматически." if automatic
                else "Аудитория будет зафиксирована при запуске.",
            ]
            if not automatic and not eligible:
                lines += ["Пока некому отправлять. Откройте «Кому отправим», чтобы увидеть причины."]
        if preview and ready and (automatic or audience is not None and audience["fresh_count"]):
            rows += [[("▶ Подтвердить рассылку" if mass else "▷ Включить авторассылку" if automatic
                       else "▷ Запустить рассылку", f"arc:launch:{key}:{c['revision']}")]]
        elif not preview or not ready:
            rows += [[primary]]
        editing = []
        if c["senders"]:
            editing += [(f"◎ Аккаунты · {len(c['senders'])}", f"arc:senders:{key}:0"),
                        ("▤ Посты аккаунтов", f"arc:posts:{key}:0")]
        if editing:
            rows += [editing]
        if primary[1] != f"arc:content:{key}":
            rows += [[("≡ Общий пост", f"arc:content:{key}")]]
        rows += [
            [("◷ " + duration(c["auto_delay_seconds"]), f"arc:hours:{key}") if automatic
             else (f"# Лимит · {c['recipient_limit'] or 'все'}", f"arc:limit:{key}"),
             ("☑ Только Premium" if c["premium_only"] else "☐ Только Premium", f"arc:filter:{key}")],
            [("◎ Кому отправим", f"arc:audience:{key}"), ("ⓘ Правила", "arc:help")],
        ]
        rows += [[("← К настройкам" if preview else "↻ Обновить", f"arc:view:{key}"),
                  ("× Удалить", f"arc:discard:{key}")]]
    else:
        counts = counts or {}
        lines += [
            "", "<b>Результаты</b>",
            f"✓ Отправлено: <b>{number(counts.get('sent'))}</b>",
            f"◷ В очереди: <b>{number(counts.get('pending'))}</b> · отправляются: <b>{number(counts.get('sending'))}</b>",
            f"! Ошибки: <b>{number(counts.get('failed'))}</b> · пропущено: <b>{number(counts.get('skipped'))}</b>",
        ]
        if counts.get("unknown"):
            lines += [f"? Нет подтверждения: <b>{number(counts['unknown'])}</b>. Автоповтор отключён, чтобы не дублировать пост."]
        if counts.get("cancelled"):
            lines += [f"× Отменено: <b>{number(counts['cancelled'])}</b>"]
        if c["note"]:
            lines += ["", html.escape(shorten(c["note"], 200))]
        if c["status"] in {"running", "automatic"}:
            rows += [[("Ⅱ Приостановить", f"arc:pause:{key}")]]
        if c["status"] == "paused" and mass:
            lines += ["", "Продолжение запустит оставшуюся очередь. Состав получателей и пост уже зафиксированы."]
            rows += [[("▶ Продолжить", f"arc:resume:{key}:{c['revision']}"),
                      ("■ Отменить", f"arc:cancel:{key}")]]
        elif c["status"] == "paused":
            lines += ["", "Меняйте настройки на паузе. После проверки нажмите «Продолжить». "
                      "Подтверждённые отправки повторяться не будут."]
            rows += [[("▷ Продолжить" if preview else "✓ Проверить и продолжить",
                       f"arc:resume:{key}:{c['revision']}" if preview else f"arc:preview:{key}")]]
            if audience is not None:
                lines += [f"Новых подходят сейчас: <b>{number(audience['fresh_count'])}</b>. "
                          "Сохранённая очередь показана в результатах выше."]
            rows += [[("◎ Аккаунты", f"arc:senders:{key}:0"), ("▤ Посты аккаунтов", f"arc:posts:{key}:0")],
                     [("≡ Общий пост", f"arc:content:{key}")],
                     [("◷ " + duration(c["auto_delay_seconds"]), f"arc:hours:{key}") if automatic
                      else (f"# Лимит · {c['recipient_limit']}", f"arc:limit:{key}"),
                      ("☑ Только Premium" if c["premium_only"] else "☐ Только Premium", f"arc:filter:{key}")]]
        if c["status"] in {"running", "automatic"} and not mass:
            lines += ["", "Чтобы изменить пост или аккаунты, сначала нажмите «Приостановить»."]
        if c["status"] != "paused":
            rows += [[("▤ Посты аккаунтов", f"arc:posts:{key}:0"), ("◎ Аккаунты", f"arc:senders:{key}:0")]]
        if mass:
            rows += [[("📊 Отчёт по рассылке", f"arc:results:{key}:0")]]
        rows += [
            [("✓ Отправлено", f"arh:list:{key}:0:0:sent"), ("≡ Результаты", f"arh:list:{key}:0:0:all")],
            [("↓ Отчёт CSV", f"arh:csv:{key}:0"), ("ⓘ Правила", "arc:help")],
            [("↻ Обновить", f"arc:view:{key}")]
            + ([("× Удалить", f"arc:delete:{key}")] if c["status"] != "deleted" else []),
        ]
    rows += [[("← Все рассылки", "arc:home")]]
    if mass:
        lines += ["", "<i>Один пост на человека за запуск. История прежних рассылок не влияет на выбор. "
                  "Нужно входящее за последние 24 часа. Диалоги, у которых окно закрылось в очереди, будут пропущены.</i>"]
    else:
        lines += ["", "<i>Рассылки одному человеку от одного аккаунта — не чаще раза в 72 часа. "
                  "Пауза между попытками: 5–20 сек., случайная."
                  + (" Отправлено — подтверждение Telegram, а не прочтение." if not draft else "") + "</i>"]
    return "\n".join(lines), rows
