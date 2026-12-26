"""Shared responder states and compact Telegram screens; no database writes."""
from __future__ import annotations

import html
import re

from rich_ui import RichPanel, details, _split_heading


STATE_LABELS = {
    "running": "Работает",
    "paused": "На паузе",
    "attention": "Требует внимания",
    "denied": "Запрещён администратором",
    "setup": "Настройка не завершена",
}
STATE_ICONS = {"running": "●", "paused": "Ⅱ", "attention": "!", "denied": "⊘", "setup": "○"}
LIST_LABELS = {
    "configured": "Участники автоответчика", "all": "Все трафферы",
    **STATE_LABELS, "running": "Работают", "paused": "На паузе",
    "attention": "Требуют внимания", "denied": "Запрещены", "setup": "Нужна настройка",
    "approved": "Одобренные трафферы", "pending": "Ожидают доступа к боту", "blocked": "Доступ к боту закрыт",
}


def clip(value, limit=120):
    value = str(value or "")
    if len(value.encode("utf-16-le")) // 2 <= limit:
        return value
    result, units = [], 0
    for char in value:
        size = len(char.encode("utf-16-le")) // 2
        if units + size > limit - 1:
            break
        result.append(char)
        units += size
    return "".join(result).rstrip() + "…"


def num(value):
    return f"{int(value or 0):,}".replace(",", " ")


def responder_state(data):
    """Order matches the owner's SQL filters, including stale enabled flags."""
    if data.get("access_denied"):
        return "denied", "Администратор запретил автоответчик. Включение недоступно до разрешения."
    if data.get("worker_access", True) is False:
        return "attention", "Доступ траффера к боту закрыт. Автоответы недоступны."
    if not data.get("active_account_id"):
        return "setup", "Подключите отдельный рабочий аккаунт. Управление останется в этом профиле."
    if not data.get("binding_valid", True):
        return "attention", "Привязка аккаунта изменилась. Проверьте подключение."
    if not data.get("connection_enabled"):
        return "attention", "Рабочий аккаунт отключён от бота. Восстановите подключение в Telegram."
    if not data.get("can_reply"):
        return "attention", "Нет права отправлять ответы. Разрешите их в автоматизации чатов Telegram."
    if not str(data.get("reply_text") or "").strip():
        return "setup", "Добавьте текст, который получит собеседник."
    if not str(data.get("button_url") or "").strip():
        return "setup", "Добавьте свою рабочую ссылку для ответа."
    if data.get("link_invalid"):
        return "attention", "Ссылка оффера недоступна. Смените ссылку, чтобы продолжить отправку."
    if data.get("reply_links_invalid"):
        return "attention", "Автоответы приостановлены. В тексте ответа или подписи кнопки осталась недействительная ссылка оффера."
    if data.get("enabled"):
        return "running", "Ответы отправляются по новым входящим сообщениям."
    return "paused", "Настройки сохранены. Автоответы начнутся после вашего включения."


def autolink_label(data):
    if data.get("auto_link_status") == "access_paused":
        return "на паузе до включения автоответчика"
    return "включена" if data.get("auto_link_enabled") else "выключена"


def worker_home(data):
    state, reason = responder_state(data)
    heading = "◎ <b>Автоответчик</b>"
    status = f"{STATE_ICONS[state]} <b>{STATE_LABELS[state]}</b>"
    if state == "attention" and data.get("enabled") and (data.get("link_invalid") or data.get("reply_links_invalid")):
        status = "🔴 <b>Автоответчик приостановлен</b>"
    rows = []
    if not data.get("active_account_id"):
        text = "\n\n".join([
            heading, status, reason,
            "Когда человек напишет рабочему аккаунту, он получит ваш текст и ссылку от имени этого аккаунта.",
            "<b>Первый запуск · 3 шага</b>\n1. Подключите рабочий аккаунт.\n2. Добавьте текст и ссылку.\n3. Проверьте пример и включите автоответ.",
        ])
        rows += [[("1. Подключить аккаунт", "ar:connect")], [("Инструкция подключения", "ar:help")]]
    else:
        account = (
            "@" + str(data["account_username"]) if data.get("account_username")
            else clip(data.get("account_name") or "Рабочий аккаунт", 60)
        )
        offer = html.escape(clip(data.get("offer_title") or "—", 60))
        link = html.escape(clip(data.get("link_name") or ("Своя ссылка" if data.get("button_url") else "—"), 60))
        text = "\n\n".join([
            heading, status + "\n" + reason,
            f"Рабочий аккаунт · <b>{html.escape(account)}</b>\nОффер · <b>{offer}</b>\n"
            f"Ссылка · <b>{link}</b>\nАвтозамена · {autolink_label(data)}",
            "<b>Текущий ответ</b>\n<blockquote>" + html.escape(clip(data.get("reply_text") or "Текст не добавлен", 160)) + "</blockquote>",
            "<b>Результаты · всё время</b>\n"
            f"Написали · <b>{num(data.get('people'))}</b>\nПолучили ответ · <b>{num(data.get('answered'))}</b>\n"
            f"Подали заявку · <b>{num(data.get('requests'))}</b>\nВ очереди · <b>{num(data.get('queued'))}</b>",
        ])
        if data.get("unknown"):
            text += f"\n\n! Нет подтверждения отправки: <b>{num(data['unknown'])}</b> сообщений. Они могли дойти. Сначала проверьте историю."
        if data.get("enabled"):
            rows += [[("Ⅱ Приостановить автоответ", f"ar:run:0:{int(data.get('revision') or 0)}")]]
        if state == "attention" and not (data.get("link_invalid") or data.get("reply_links_invalid")):
            repair = (
                ("Заменить рабочий аккаунт", "ar:connect") if not data.get("binding_valid", True) else
                ("↻ Проверить подключение", "ar:refresh") if data.get("connection_id") else
                ("Настроить подключение", "ar:account")
            )
            rows += [[repair]]
        elif state == "setup":
            rows += [[("Добавить текст", "ar:edit:reply_text")]] if not str(data.get("reply_text") or "").strip() else [[("Выбрать свою ссылку", "ar:links:0")]]
        elif state == "paused":
            rows += [[("▷ Включить автоответ", f"ar:run:1:{int(data.get('revision') or 0)}")]]
        rows += [
            [("≡ Изменить текст", "ar:edit:reply_text"), ("↻ Сменить ссылку", "ar:links:0")],
            [("▤ Статистика", "ars:my:0:0"), ("◷ История", "ar:history:0")],
            [("◇ Предпросмотр", "ar:preview"), ("⚙ Настройки", "ar:settings")],
            [("◎ Рабочий аккаунт", "ar:account")],
            [("Помощь", "ar:help"), ("↻ Обновить", "ar:home")],
        ]
        if state in {"attention", "setup"} and not data.get("enabled"):
            rows.insert(1, [("Включение пока недоступно", "disabled:setup")])
    if data.get("is_owner"):
        rows += [[("▣ Центр управления", "ara:home")]]
    rows += [[("← Профиль", "profile")]]
    return text, rows


def rich_article(text, *, folds=()):
    """Convert trusted regular Telegram HTML into valid Rich block structure."""
    parts, first = [], True
    for block in re.split(r"(<blockquote>.*?</blockquote>)", str(text), flags=re.S):
        if block.startswith("<blockquote>"):
            parts.append(block.replace("\n", "<br>"))
            continue
        for paragraph in block.strip().split("\n\n"):
            if not paragraph:
                continue
            if paragraph.startswith("<i>") and paragraph.endswith("</i>"):
                parts.append("<footer>" + paragraph[3:-4].replace("\n", "<br>") + "</footer>")
                continue
            lines = paragraph.split("\n")
            if first:
                heading, rest = _split_heading(paragraph.replace("\n", "<br>"))
                parts.append(f"<h2>{heading}</h2>")
                first = False
                if rest:
                    parts.append(f"<p>{rest}</p>")
                continue
            if lines:
                content = "<br>".join(lines)
                if lines[0] in folds:
                    title = re.sub(r"<[^>]+>", "", lines[0])
                    parts.append(details(html.unescape(title), "<p>" + "<br>".join(lines[1:]) + "</p>"))
                else:
                    parts.append("<p>" + content + "</p>")
    return RichPanel(str(text), "".join(parts))
