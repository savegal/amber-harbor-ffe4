"""Owner screens for platform modes. All mutations use a revision and a confirmation."""
import asyncio
from html import escape
import re
import secrets

from aiogram import F
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import select

import platform_access as access
from autoresponder_presentation import rich_article
from admin_audit import add_admin_audit_tx
from config import CFG
from db import Setting, Worker, begin_sqlite_immediate, session
from keyboards import kb_approval
from utils import edit_panel


class PlatformInput(StatesGroup):
    waiting = State()


def keyboard(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label, callback_data=route, style=style[0] if style else None)
         for label, route, *style in row] for row in rows if row
    ])


def type_button(worker_id, suffix=""):
    return InlineKeyboardButton(text="◈ Тип доступа", callback_data=f"pa:view:u{worker_id}{suffix}", style="primary")


def _scope(s, data, scope):
    if scope == "all":
        return "Общие настройки для трафферов"
    if not re.fullmatch(r"u[1-9]\d{0,9}", scope):
        raise ValueError("Откройте настройки заново.")
    worker = s.get(Worker, int(scope[1:]))
    if not worker or worker.tg_id in CFG.ADMIN_IDS:
        raise ValueError("Траффер недоступен.")
    return f"{worker.display_name or 'Траффер'} · {worker.tg_id}"


def _summary(mode):
    active = [access.LABELS[key] for key in ("funnels", "offers", "soft", "replies", "transitions") if getattr(mode, key)]
    lines = [f"<b>{access.title(mode)}</b>", " · ".join(active)]
    if mode.funnels:
        sources = [name for flag, name in ((mode.own, "своя"), (mode.links, "из оффера")) if flag]
        lines.extend(("Ссылки · " + " и ".join(sources), f"Ботов на человека · {mode.limit or 'без лимита'}",
                      "Рассылки · " + ("включены" if mode.broadcast else "выключены")))
    if mode.offer_only:
        lines.append("Сторонние ссылки запрещены во всех текстах.")
    if mode.funnels and mode.links and not mode.offers:
        lines.append("Можно выбрать ссылку оффера в боте. Раздел дохода и выплат скрыт.")
    return "\n".join(lines)


def _back(scope, suffix=""):
    return [("‹ Назад", f"pa:view:{scope}{suffix}")]


def auto_button(data=None):
    if data is None:
        with session() as s:
            data = access.load(s)
    name = access.auto_mode(data)
    status = {"off": "выкл.", "funnel": "воронки", "offers": "офферы", "full": "полный"}[name]
    return f"⚡ Автовыдача доступа · {status}"


def _apply(s, data, scope, op, value):
    key = scope[1:]
    if op == "auto" and scope == "all" and value in access.auto_choices():
        data["auto"] = value
        data["auto_rev"] += 1
        if value == "off":
            return "Новые заявки снова будут приходить на ручное одобрение."
        return "Новые трафферы и те, кто ждёт одобрения, получат доступ по /start без заявки.\n\n" + _summary(access.PRESETS[value][1])
    if scope != "all" and op == "toggle" and value != "broadcast":
        raise ValueError("Выбери тип доступа в карточке траффера.")
    if op in {"preset", "toggle", "limit", "sources"}:
        mode = access.change(access.mode_for(data, scope), op, value)
        access.set_mode(data, scope, mode)
        return _summary(mode)
    if op == "reset" and scope.startswith("u"):
        data["personal"].pop(key, None)
        return "Вернуть общие настройки.\n\n" + _summary(access.mode_for(data, scope))
    raise ValueError("Неизвестное действие.")


def modify(actor, scope, op, value, revision, *, commit=False):
    if actor.id not in CFG.ADMIN_IDS:
        raise ValueError("Доступ владельца.")
    with session() as s, s.begin():
        change_soft = scope.startswith("u") and op == "preset"
        if commit:
            begin_sqlite_immediate(s)
            # Approval acquires locks in the same order.
            if change_soft:
                if not re.fullmatch(r"u[1-9]\d{0,9}", scope):
                    raise ValueError("Откройте настройки заново.")
                worker = s.get(Worker, int(scope[1:]), with_for_update=True)
                if not worker or not worker.is_approved or worker.is_blocked:
                    raise ValueError("Сначала одобрите заявку или снимите блокировку.")
        row = access.lock_settings(s) if commit else s.scalar(select(Setting).where(Setting.key == access.KEY))
        data = access.decode(row.value if row else None)
        # New admissions must not invalidate the owner's button to turn enrollment off.
        if data["auto_rev" if op == "auto" else "rev"] != int(revision):
            raise ValueError("Настройки изменились. Откройте раздел заново.")
        name = _scope(s, data, scope)
        result = _apply(s, data, scope, op, value)
        if not commit:
            if op == "auto":
                question = "Выключить автовыдачу?" if value == "off" else "Включить автовыдачу?"
                return (f"<b>⚡ {question}</b>\n\n{result}\n\n"
                        "Права действующих пользователей и блокировки сохранятся.")
            if change_soft:
                return (f"<b>Изменить тип доступа?</b>\n{escape(name)}\n\n{result}\n\n"
                        "Новый тип заменит личные настройки разделов и воронок. Подключённые боты, "
                        "статистика, баланс и подписка сохранятся. Права обновятся при следующем действии.")
            note = "Личные допуски TikTok сохранятся."
            return (f"<b>Применить изменения?</b>\n{escape(name)}\n\n{result}\n\n{note} "
                    "Лимит действует на новые подключения. Настройки отключённых ботов сохранятся.")
        if change_soft:
            worker.soft_access = access.mode_for(data, scope).soft
            if not worker.soft_access:
                worker.last_section = "traffic"
        access.save(s, row, data)
        add_admin_audit_tx(s, actor, category="settings", action_key="platform_mode",
                           summary=f"Доступ к платформе · {name}", target_type="platform", target_id=scope,
                           details={"changed": op, "to": str(value)[:120]})
        return scope


def view(scope="all", section="view", page=0, *, suffix=""):
    with session() as s:
        data = access.load(s)
        name = _scope(s, data, scope)
        mode = access.mode_for(data, scope)
        key, rev = scope[1:], data["rev"]
        text = f"<b>◈ Режим платформы</b>\n{escape(name)}\n\n"
        rows = []

        def ask(op, value):
            return f"pa:ask:{scope}:{op}:{value}:{rev}{suffix}"

        if section == "auto" and scope == "all":
            active = access.auto_mode(data)
            choices = access.auto_choices()
            rev = data["auto_rev"]
            text = (f"<b>⚡ Автовыдача доступа</b>\nСейчас · <b>{choices[active]}</b>\n\n"
                    "Выбери доступ для всех, кто нажмёт «Старт» в личном чате. "
                    "Ожидающим одобрения достаточно повторить /start.\n\n"
                    "Режим действует до отключения. Уже выданные права и блокировки сохраняются.")
            for slug, label in choices.items():
                rows.append([(("✓ " if slug == active else "") + label, ask("auto", slug))])
            return text, keyboard(*rows, [("‹ Панель владельца", "hub:owner")])

        worker = s.get(Worker, int(key)) if scope != "all" else None
        if worker:
            back = ([("‹ К профилю TikTok", f"adm_soft_profile:{key}")] if suffix == ":soft"
                    else [("‹ К карточке", f"adm_w:{key}{suffix}")])
            heading = f"<b>◈ Тип доступа</b>\n{escape(name)}\n\n"
            if worker.is_blocked:
                action = (("Доступы и лимиты", f"adm_wr:{key}") if worker.is_approved else
                          ("К отклонённой заявке", f"adm_approval_worker:{worker.tg_id}:rejected:0"))
                return heading + "Доступ закрыт. Сначала проверь блокировку или отказ.", keyboard([action], back)
            if not worker.is_approved:
                approval = kb_approval(worker.tg_id, show_soft="full" in access.auto_choices())
                approval.inline_keyboard.extend(keyboard(back).inline_keyboard)
                return heading + "Заявка ждёт решения. Выбери тип доступа для одобрения.", approval

        text += _summary(mode)
        if section == "sources":
            text += ("\n\n<b>Ссылки в воронке</b>\nСвободный режим разрешает личные адреса. "
                     "Смешанный добавляет выбор проекта. В строгом режиме разрешены только активные "
                     "ссылки этого траффера из офферов. Правило действует и в тексте сообщений.")
            for key_name, label, active in (
                ("free", "Свои ссылки", mode.own and not mode.links),
                ("both", "Свои и из офферов", mode.own and mode.links),
                ("offers", "Только из офферов", mode.offer_only)):
                rows.append([(("✓ " if active else "") + label, ask("sources", key_name))])
            return text, keyboard(*rows, _back(scope, suffix))
        if section == "personal" and scope == "all":
            ids = sorted(int(uid) for uid in data["personal"])
            page = min(page, max(0, (len(ids) - 1) // 8))
            text += f"\n\n<b>Личные исключения · {len(ids)}</b>\nНовый доступ можно выдать из карточки траффера."
            for w in s.scalars(select(Worker).where(Worker.id.in_(ids[page*8:page*8+8])).order_by(Worker.id)):
                rows.append([((w.display_name or str(w.tg_id))[:38], f"pa:view:u{w.id}")])
            rows.append([(title, f"pa:personal:all:{i}") for title, i in (("‹ Ранее", page-1), ("Далее ›", page+1))
                         if 0 <= i*8 < len(ids)])
            return text, keyboard(*rows, [("Трафферы", "adm_workers")], _back(scope))
        if section == "options":
            text += "\n\n<b>Настройки воронок</b>" if worker else "\n\n<b>Разделы</b> · выберите, что изменить."
            flags = [("broadcast",)] if worker else [
                ("funnels", "offers"), ("soft",), ("replies", "transitions"), ("broadcast",)]
            for names in flags:
                rows.append([(("✓ " if getattr(mode, flag) else "– ") + access.LABELS[flag], ask("toggle", flag))
                             for flag in names])
            if worker:
                rows.append([("Ссылки в воронке", f"pa:sources:{scope}{suffix}")])
                if key in data["personal"]:
                    rows.append([("Вернуть общие настройки", ask("reset", 0))])
            rows.append([(f"Лимит · {mode.limit or '∞'}", f"pa:limit:{scope}{suffix}")])
            return text, keyboard(*rows, _back(scope, suffix))
        if section == "limit":
            return text + "\n\nЛимит подключённых ботов. Существующие боты сохранятся.", keyboard(
                [(str(i), ask("limit", i)) for i in (1, 2, 3, 5, 10)],
                [("Без лимита", ask("limit", 0)), ("Своё число", f"pa:input:{scope}:limit:{rev}{suffix}")], _back(scope, suffix))

        if worker:
            active = access.worker_type(mode, worker)
            current = access.worker_title(mode, worker)
            source = "личный" if key in data["personal"] else "общий"
            text = (f"<b>◈ Тип доступа</b>\n{escape(name)}\n\n"
                    f"Сейчас · <b>{current}</b> ({source})\n\n"
                    "<b>Полный доступ</b> · TikTok и весь раздел заработка, включая воронки.\n"
                    "<b>Офферы и заработок</b> · те же инструменты без TikTok.\n"
                    "<b>Только боты-воронки</b> · бесплатно, до 2 ботов, свои ссылки и рассылки.")
            if active and mode != access.PRESETS[active][1]:
                text += "\n\nСейчас действуют отдельные настройки. Перед заменой проверь итоговые права."
        else:
            active = next((slug for slug, (_, item) in access.PRESETS.items() if mode == item), None)
            text += ("\n\nОбщий режим действует для всех без личных исключений. "
                     "Если при одобрении доступ отличается от общего, бот сохранит его как личный.")
        for slug, (label, _) in access.PRESETS.items():
            rows.append([(("✓ " if slug == active else "") + label, ask("type", slug))])
        if worker:
            rows.append([("⚙ Настройки воронок", f"pa:options:{scope}{suffix}")])
            rows.append(back)
        else:
            rows.extend([[(auto_button(data), "pa:auto:all")],
                         [("≋ Разделы и лимиты", "pa:options:all")],
                         [("Ссылки в воронке", "pa:sources:all")],
                         [("▤ Активность платформы", "pa:metrics:all")],
                         [(f"Личные исключения · {len(data['personal'])}", "pa:personal:all")],
                         [("Трафферы", "adm_workers"), ("‹ Настройки", "hub:owner:settings")]])
        return text, keyboard(*rows)


def register(dp, is_owner, enter_owner_workspace):
    async def panel(event, scope, section="view", page=0, note="", *, suffix=""):
        if section == "metrics" and scope == "all":
            from funnel_metrics import owner_summary
            text = await asyncio.to_thread(owner_summary)
            markup = keyboard([("↻ Обновить", "pa:metrics:all")], _back(scope))
        else:
            text, markup = await asyncio.to_thread(view, scope, section, page, suffix=suffix)
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == event.from_user.id))
        if hasattr(event, "data"):
            await edit_panel(event.bot, worker, rich_article(note + text), markup, parse_mode="HTML", message=event.message)
        else:
            await event.answer(note + text, reply_markup=markup, parse_mode="HTML")

    @dp.callback_query(F.data.startswith("hub:worker-type:"))
    @dp.callback_query(F.data.startswith("pa:"))
    async def action(c, state):
        if not is_owner(c.from_user.id) or not c.message or c.message.chat.type != "private":
            return await c.answer("Доступ владельца.", show_alert=True)
        with session() as s:
            owner = s.scalar(select(Worker).where(Worker.tg_id == c.from_user.id))
        try:
            if c.data.startswith("hub:worker-type:"):
                # Soft identifies members by Telegram ID. Hub uses a separate worker primary key.
                raw = c.data.removeprefix("hub:worker-type:")
                if not owner or not re.fullmatch(r"[1-9][0-9]{0,18}", raw) or int(raw) > 2**63 - 1:
                    raise ValueError("Открой карточку траффера заново.")
                with session() as s:
                    worker_id = s.scalar(select(Worker.id).where(Worker.tg_id == int(raw)))
                if not worker_id:
                    raise ValueError("Траффер ещё не зарегистрирован в Hub. Попроси его нажать /start.")
                if int(raw) in CFG.ADMIN_IDS:
                    raise ValueError("Доступ владельца менять нельзя.")
                await c.answer()
                await enter_owner_workspace(owner, state)
                return await panel(c, f"u{worker_id}", suffix=":soft")
            origin = re.search(r":(?:(?:pg|team):[0-9]{1,7}|soft)$", c.data)
            suffix = origin.group() if origin else ""
            _, section, scope, *args = c.data.removesuffix(suffix).split(":")
            if section == "save":
                saved = await state.get_data()
                if not saved.get("platform_edit") or saved.get("platform_nonce") != scope:
                    raise ValueError("Подтверждение устарело.")
                scope, op, value, rev = saved["platform_edit"]
                section, args = "apply", [op, value, rev]
            if await state.get_state() == PlatformInput.waiting.state:
                await state.clear()
            if section == "input":
                op, rev = args
                if op != "limit":
                    raise ValueError("Откройте настройки заново.")
                prompt = "Введите лимит от 1 до 100."
                await state.set_state(PlatformInput.waiting)
                await state.set_data({"platform_input": [scope, op, rev], "suffix": suffix})
                await c.answer()
                return await edit_panel(c.bot, owner, prompt, keyboard(_back(scope, suffix)), message=c.message)
            if section in {"ask", "apply"}:
                op, value, rev = args
                if op == "preset":
                    raise ValueError("Состав доступа изменился. Открой карточку заново.")
                operation = "preset" if op == "type" else op
                result = await asyncio.to_thread(modify, c.from_user, scope, operation, value, rev, commit=section == "apply")
                if section == "ask":
                    await c.answer()
                    return await edit_panel(c.bot, owner, rich_article(result), keyboard(
                        [("✓ Применить", f"pa:apply:{scope}:{op}:{value}:{rev}{suffix}", "success")],
                        [("‹ Назад", "pa:auto:all")] if op == "auto" else _back(scope, suffix)),
                        message=c.message, parse_mode="HTML")
                section = {"auto": "auto", "toggle": "options", "limit": "options", "sources": "sources"}.get(op, "view")
                scope, args = result, []
                await c.answer("Настройки сохранены.")
            else:
                await c.answer()
            await panel(c, scope, section, int(args[0]) if args else 0, suffix=suffix)
        except (ValueError, KeyError, IndexError) as exc:
            await c.answer(str(exc)[:170] or "Откройте настройки заново.", show_alert=True)

    @dp.message(PlatformInput.waiting, F.chat.type == "private", ~F.text.startswith("/"))
    async def input_value(m, state):
        if not is_owner(m.from_user.id):
            return
        context = await state.get_data()
        if "platform_input" not in context:
            return await m.answer("Подтвердите изменения кнопкой или вернитесь назад.")
        scope, op, rev = context["platform_input"]
        suffix = context.get("suffix", "")
        if op == "limit" and (m.text or "").strip() == "0":
            return await m.answer("Введите число от 1 до 100. Для снятия лимита выберите «Без лимита».", reply_markup=keyboard(_back(scope, suffix)))
        edit = [scope, op, (m.text or "").strip(), rev]
        try:
            text = await asyncio.to_thread(modify, m.from_user, *edit)
        except (ValueError, KeyError) as exc:
            return await m.answer(str(exc), reply_markup=keyboard(_back(scope, suffix)))
        nonce = secrets.token_hex(6)
        await state.set_data({"platform_edit": edit, "platform_nonce": nonce})
        await m.answer(text, parse_mode="HTML", reply_markup=keyboard(
            [("✓ Применить", f"pa:save:{nonce}{suffix}", "success")], _back(scope, suffix)))

