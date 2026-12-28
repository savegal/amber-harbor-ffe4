"""Owner screens for platform modes. All mutations use a revision and a confirmation."""
import asyncio
from dataclasses import asdict
from html import escape
import json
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
from db import Offer, Setting, Worker, begin_sqlite_immediate, session
from utils import edit_panel


class PlatformInput(StatesGroup):
    waiting = State()


def keyboard(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label, callback_data=route, style=style[0] if style else None)
         for label, route, *style in row] for row in rows if row
    ])


def _scope(s, data, scope):
    if scope == "all":
        return "Общие настройки для трафферов"
    if not re.fullmatch(r"[gu][1-9]\d{0,9}", scope):
        raise ValueError("Откройте настройки заново.")
    if scope.startswith("g"):
        group = data["groups"].get(scope[1:])
        if not group:
            raise ValueError("Группа больше не существует.")
        return "Группа · " + group["name"]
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
    if mode.soft:
        lines.append("TikTok требует отдельного доступа к Proxima Soft.")
    if mode.funnels and mode.links and not mode.offers:
        lines.append("Можно выбрать ссылку оффера в боте. Раздел дохода и выплат скрыт.")
    return "\n".join(lines)


def _back(scope):
    return [("‹ Назад", f"pa:view:{scope}")]


def _apply(s, data, scope, op, value):
    key = scope[1:]
    if op in {"preset", "toggle", "limit"}:
        mode = access.change(access.mode_for(data, scope), op, value)
        access.set_mode(data, scope, mode)
        return _summary(mode)
    if op == "create" and scope == "all":
        name = " ".join(value.split())
        if not 1 <= len(name) <= 36 or any(g["name"].casefold() == name.casefold() for g in data["groups"].values()):
            raise ValueError("Укажите уникальное название от 1 до 36 символов.")
        data["groups"][str(data["next"])] = {"name": name, "mode": asdict(access.PRESETS["funnel"][1]), "offers": []}
        data["next"] += 1
        return f"Создать группу «{escape(name)}» в режиме «Только воронки»."
    if op == "assign" and scope.startswith("u"):
        if value == "0":
            data["members"].pop(key, None)
        elif value in data["groups"]:
            data["members"][key] = value
        else:
            raise ValueError("Выберите группу заново.")
        data["personal"].pop(key, None)
        name = data["groups"][value]["name"] if value != "0" else "Общие настройки"
        return f"Применить «{escape(name)}» и снять личное исключение.\n\n" + _summary(access.mode_for(data, scope))
    if op == "reset" and scope.startswith("u"):
        data["personal"].pop(key, None)
        return "Вернуть унаследованные настройки.\n\n" + _summary(access.mode_for(data, scope))
    if scope.startswith("g"):
        group = data["groups"][key]
        if op == "invite":
            if value == "off":
                group.pop("invite", None)
                return "Отключить ссылку группы. Старые приглашения и кнопки одобрения по ним перестанут действовать."
            if value != "new":
                raise ValueError("Откройте группу заново.")
            group["invite"] = secrets.token_hex(10)
            return "Выпустить ссылку для заявок в группу. Предыдущая ссылка перестанет действовать. Каждую заявку одобряете вы."
        if op == "offer":
            offer = s.get(Offer, int(value))
            if not offer or not (offer.is_open or offer.auto_start_queued or offer.id in group["offers"]):
                raise ValueError("Оффер недоступен.")
            if offer.id in group["offers"]:
                group["offers"].remove(offer.id)
                return f"Убрать ограничение группы для «{escape(offer.title)}». Открытый оффер станет общедоступным."
            if any(offer.id in item["offers"] for item in data["groups"].values()):
                raise ValueError("Оффер уже закреплён за другой группой.")
            group["offers"].append(offer.id)
            group["mode"]["links"] = True
            return (f"Закрепить «{escape(offer.title)}» только за этой группой. Включатся ссылки офферов. "
                    "Участникам будут доступны только закреплённые офферы. Уже выданные ссылки не отзываются.")
        if op == "members":
            ids = value.replace(",", " ").split()
            if not 1 <= len(ids) <= 100 or any(not re.fullmatch(r"[1-9]\d{0,17}", uid) for uid in ids):
                raise ValueError("Укажите от 1 до 100 Telegram ID через пробел.")
            ids = {int(uid) for uid in ids}
            workers = list(s.scalars(select(Worker).where(Worker.tg_id.in_(ids))))
            if len(workers) != len(ids) or ids.intersection(CFG.ADMIN_IDS):
                raise ValueError("Проверьте ID. Нужны зарегистрированные трафферы, кроме владельца.")
            for worker in workers:
                data["members"][str(worker.id)] = key
                data["personal"].pop(str(worker.id), None)
            return (f"Перенести в группу · {len(ids)}. Личные настройки заменятся групповыми. "
                    "Одобрение и блокировки сохранятся.\n\n" + ", ".join(str(i) for i in sorted(ids)))
        if op == "delete":
            if key in data["members"].values() or group["offers"]:
                raise ValueError("Сначала перенесите участников и снимите привязки офферов.")
            del data["groups"][key]
            return "Удалить пустую группу."
    raise ValueError("Неизвестное действие.")


def modify(actor, scope, op, value, revision, *, commit=False):
    if actor.id not in CFG.ADMIN_IDS:
        raise ValueError("Доступ владельца.")
    with session() as s, s.begin():
        if commit:
            begin_sqlite_immediate(s)
            if s.get_bind().dialect.name == "postgresql":
                from sqlalchemy.dialects.postgresql import insert
                s.execute(insert(Setting).values(key=access.KEY, value=json.dumps(access.empty()))
                          .on_conflict_do_nothing(index_elements=[Setting.key]))
        row = s.scalar(select(Setting).where(Setting.key == access.KEY).with_for_update())
        data = json.loads(row.value) if row else access.empty()
        if data["rev"] != int(revision):
            raise ValueError("Настройки изменились. Откройте раздел заново.")
        name = _scope(s, data, scope)
        result = _apply(s, data, scope, op, value)
        if not commit:
            return f"<b>Применить изменения?</b>\n{escape(name)}\n\n{result}\n\n" + (
                "Действующие запреты и права TikTok сохранятся. Лимит ограничивает новые подключения. "
                "Недоступные воронки приостановятся без удаления настроек.")
        data["rev"] += 1
        if not row:
            row = Setting(key=access.KEY)
            s.add(row)
        row.value = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        add_admin_audit_tx(s, actor, category="settings", action_key="platform_mode",
                           summary=f"Доступ к платформе · {name}", target_type="platform", target_id=scope,
                           details={"changed": op, "to": str(value)[:120]})
        return "g" + str(data["next"] - 1) if op == "create" else "all" if op == "delete" else scope


def view(scope="all", section="view", page=0, *, username=None):
    with session() as s:
        data = access.load(s)
        name = _scope(s, data, scope)
        mode = access.mode_for(data, scope)
        key, rev = scope[1:], data["rev"]
        text = f"<b>◈ Режим платформы</b>\n{escape(name)}\n\n"
        rows = []

        def ask(op, value):
            return f"pa:ask:{scope}:{op}:{value}:{rev}"

        if section in {"groups", "assign", "offers", "people"}:
            if section == "offers" and scope.startswith("g"):
                selected = data["groups"][key]["offers"]
                offers = s.scalars(select(Offer).where(Offer.is_open.is_(True) | Offer.auto_start_queued.is_(True)
                                                       | Offer.id.in_(selected)).order_by(Offer.id))
                items = [(("✓ " if offer.id in selected else "") + offer.title[:38], ask("offer", offer.id))
                         for offer in offers]
                text += ("Выберите оффер для группы. Без привязок доступен общий каталог, если разрешены офферы или их ссылки. "
                         "Для нового проекта задайте группу до запуска в предпросмотре.")
                if not items:
                    text += "\n\nНет открытых или запланированных офферов."
            elif section == "people" and scope.startswith("g"):
                ids = [int(w) for w, g in data["members"].items() if g == key]
                workers = s.scalars(select(Worker).where(Worker.id.in_(ids)).order_by(Worker.id))
                items = [(f"{(w.display_name or 'Траффер')[:25]} · {w.tg_id}", f"pa:view:u{w.id}") for w in workers]
                text += "Откройте участника, чтобы изменить режим или вывести из группы."
                if not items:
                    text += "\n\nВ группе пока никого нет. Пригласите новичков по ссылке или добавьте зарегистрированных по ID."
                rows.append([("⧉ Пригласить по ссылке", f"pa:invite:{scope}")])
                rows.append([("+ Добавить по Telegram ID", f"pa:input:{scope}:members:{rev}")])
            else:
                items = [(g["name"], ask("assign", gid) if section == "assign" else f"pa:view:g{gid}")
                         for gid, g in data["groups"].items()]
                if section == "assign":
                    rows.append([("Общие настройки", ask("assign", 0))])
                    text += "Выберите источник прав."
                else:
                    rows.append([("+ Создать группу", f"pa:input:all:create:{rev}")])
                    text += "Группы используют свои настройки. Участники добавляются после регистрации."
            page = min(page, max(0, (len(items) - 1) // 8))
            rows.extend([[item] for item in items[page * 8:page * 8 + 8]])
            rows.append([(label, f"pa:{section}:{scope}:{p}") for label, p in (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                         if 0 <= p * 8 < len(items)])
            return text, keyboard(*rows, _back(scope))

        text += _summary(mode)
        if section == "invite" and scope.startswith("g"):
            code = data["groups"][key].get("invite")
            text += ("\n\n<b>Приглашение в группу</b>\nПришлите ссылку новым трафферам. "
                     "После /start вам придёт заявка. Кнопка «Одобрить в группу» сразу применит права группы. "
                     "Для уже одобренных используйте «Участники».")
            if code and username:
                text += f"\n\n<code>https://t.me/{escape(username)}?start=team_{code}</code>"
            elif code:
                text += "\n\nНе удалось получить имя бота. Откройте приглашение ещё раз."
            rows.append([("↻ Заменить ссылку" if code else "+ Создать ссылку", ask("invite", "new"))])
            if code:
                rows.append([("Отключить ссылку", ask("invite", "off"))])
            return text, keyboard(*rows, _back(scope))
        if section == "options":
            text += "\n\n<b>Разделы</b> · выберите, что изменить."
            for names in (("funnels", "offers"), ("soft",), ("replies", "transitions"),
                          ("own", "links"), ("broadcast",)):
                rows.append([(("✓ " if getattr(mode, flag) else "– ") + access.LABELS[flag], ask("toggle", flag))
                             for flag in names])
            rows.append([(f"Лимит · {mode.limit or '∞'}", f"pa:limit:{scope}")])
            return text, keyboard(*rows, _back(scope))
        if section == "limit":
            return text + "\n\nЛимит подключённых ботов. Существующие боты сохранятся.", keyboard(
                [(str(i), ask("limit", i)) for i in (1, 2, 3, 5, 10)],
                [("Без лимита", ask("limit", 0)), ("Своё число", f"pa:input:{scope}:limit:{rev}")], _back(scope))

        if scope == "all":
            text += (f"\n\nГрупп · {len(data['groups'])}   Личных исключений · {len(data['personal'])}"
                     "\nГруппы и личные настройки имеют приоритет. Права владельца сохраняются.")
        elif scope.startswith("g"):
            text += (f"\n\nУчастников · {list(data['members'].values()).count(key)}"
                     f"   Приватных офферов · {len(data['groups'][key]['offers'])}")
        else:
            group = data["groups"].get(data["members"].get(key))
            inherited = group["name"] if group else "общие настройки"
            text += "\n\nИсточник · " + ("личное исключение" if key in data["personal"] else escape(inherited))
            if group and key in data["personal"]:
                text += f"\nГруппа · {escape(group['name'])}"
        text += ("\n\n«Только воронки» · своя ссылка, один бот, без рассылок. "
                 "«Воронки + офферы» добавляет выбор оффера, статистику и выплаты.")
        presets = [(("✓ " if mode == preset else "") + label, ask("preset", slug))
                   for slug, (label, preset) in access.PRESETS.items()]
        rows.extend([presets[:2], [presets[2]], presets[3:], [("≋ Разделы и лимиты", f"pa:options:{scope}")]])
        if scope == "all":
            rows.extend([[("◎ Группы и приватные офферы", "pa:groups:all")],
                         [("Трафферы", "adm_workers"), ("‹ Настройки", "hub:owner:settings")]])
        elif scope.startswith("g"):
            rows.extend([[("⧉ Ссылка для приглашения", f"pa:invite:{scope}")],
                         [("Участники", f"pa:people:{scope}"), ("Офферы", f"pa:offers:{scope}")],
                         [("Удалить группу", ask("delete", 0))], [("‹ К группам", "pa:groups:all")]])
        else:
            rows.append([("Изменить группу", f"pa:assign:{scope}")])
            if key in data["personal"]:
                rows.append([("Вернуть унаследованные права", ask("reset", 0))])
            rows.append([("‹ Доступы и лимиты", f"adm_wr:{key}"), ("Режим платформы", "pa:view:all")])
        return text, keyboard(*rows)


def register(dp, is_owner, bot_username=None):
    async def panel(event, scope, section="view", page=0, note=""):
        username = await bot_username() if section == "invite" and bot_username else None
        text, markup = await asyncio.to_thread(view, scope, section, page, username=username)
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == event.from_user.id))
        if hasattr(event, "data"):
            await edit_panel(event.bot, worker, rich_article(note + text), markup, parse_mode="HTML", message=event.message)
        else:
            await event.answer(note + text, reply_markup=markup, parse_mode="HTML")

    @dp.callback_query(F.data.startswith("pa:"))
    async def action(c, state):
        if not is_owner(c.from_user.id) or not c.message or c.message.chat.type != "private":
            return await c.answer("Доступ владельца.", show_alert=True)
        with session() as s:
            owner = s.scalar(select(Worker).where(Worker.tg_id == c.from_user.id))
        try:
            _, section, scope, *args = c.data.split(":")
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
                prompt = {"limit": "Введите лимит от 1 до 100.", "create": "Отправьте название новой группы.",
                          "members": "Пришлите Telegram ID трафферов через пробел или с новой строки."}[op]
                await state.set_state(PlatformInput.waiting)
                await state.set_data({"platform_input": [scope, op, rev]})
                await c.answer()
                return await edit_panel(c.bot, owner, prompt, keyboard(_back(scope)), message=c.message)
            if section in {"ask", "apply"}:
                op, value, rev = args
                result = await asyncio.to_thread(modify, c.from_user, scope, op, value, rev, commit=section == "apply")
                if section == "ask":
                    await c.answer()
                    return await edit_panel(c.bot, owner, rich_article(result), keyboard(
                        [("✓ Применить", f"pa:apply:{scope}:{op}:{value}:{rev}", "success")], _back(scope)),
                        message=c.message, parse_mode="HTML")
                section = {"toggle": "options", "limit": "options", "offer": "offers", "members": "people", "invite": "invite"}.get(op, "view")
                scope, args = result, []
                await c.answer("Настройки сохранены.")
            else:
                await c.answer()
            await panel(c, scope, section, int(args[0]) if args else 0)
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
        if op == "limit" and (m.text or "").strip() == "0":
            return await m.answer("Введите число от 1 до 100. Для снятия лимита выберите «Без лимита».", reply_markup=keyboard(_back(scope)))
        edit = [scope, op, (m.text or "").strip(), rev]
        try:
            text = await asyncio.to_thread(modify, m.from_user, *edit)
        except ValueError as exc:
            return await m.answer(str(exc), reply_markup=keyboard(_back(scope)))
        nonce = secrets.token_hex(6)
        await state.set_data({"platform_edit": edit, "platform_nonce": nonce})
        await m.answer(text, parse_mode="HTML", reply_markup=keyboard(
            [("✓ Применить", f"pa:save:{nonce}", "success")], _back(scope)))

