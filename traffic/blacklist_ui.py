"""Owner-only shared blacklist screens independent of disabled greetings."""
from __future__ import annotations

import asyncio
import html
import logging
import secrets
import shutil
import tempfile
import time
from pathlib import Path

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, FSInputFile, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

import greeting_service as greetings
from blacklist_exports import export_blacklist_csv, export_blacklist_txt
from teamlead_access import is_owner

router = Router(name="owner_blacklist")
_EXPORT_TASKS: dict[int, asyncio.Task] = {}
_EXPORT_SEMAPHORE = asyncio.Semaphore(1)
_EXPORT_ROOT = Path(tempfile.gettempdir()) / "statbot_blacklist_exports"
_BLACKLIST_SOURCE_RU = {
    "manual": "вручную",
    "username_match": "по username",
    "legacy_import": "из старой базы",
    "channel_admin": "администратор канала",
}


class BlacklistInput(StatesGroup):
    waiting = State()


def cleanup_old_exports(max_age_seconds: int = 24 * 3600) -> int:
    _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    if _EXPORT_ROOT.is_symlink():
        raise RuntimeError("Unexpected blacklist export directory link")
    root = _EXPORT_ROOT.resolve()
    removed = 0
    for path in _EXPORT_ROOT.iterdir():
        if path.is_symlink() or not path.is_dir() or not path.name.startswith("blacklist_export_"):
            continue
        resolved = path.resolve()
        if root not in resolved.parents:
            continue
        if time.time() - path.stat().st_mtime < max_age_seconds:
            continue
        shutil.rmtree(resolved)
        removed += 1
    return removed


def _h(value) -> str:
    return html.escape(str(value or ""))


def _kb(*rows):
    builder = InlineKeyboardBuilder()
    for row in rows:
        buttons = row if isinstance(row, list) else [row]
        child = InlineKeyboardBuilder()
        for label, callback in buttons:
            child.button(text=label, callback_data=callback)
        builder.row(*child.buttons)
    return builder.as_markup()


def _page_controls(prefix: str, page: int, total: int, size: int) -> list[tuple[str, str]]:
    pages = max(1, (total + size - 1) // size)
    page = max(0, min(page, pages - 1))
    if pages == 1:
        return []
    controls = []
    if page > 1:
        controls.append(("« В начало", f"{prefix}:0"))
    if page:
        controls.append(("‹", f"{prefix}:{page - 1}"))
    controls.append((f"{page + 1} из {pages}", f"{prefix}:{page}"))
    if page + 1 < pages:
        controls.append(("›", f"{prefix}:{page + 1}"))
    if page + 2 < pages:
        controls.append(("В конец »", f"{prefix}:{pages - 1}"))
    return controls


async def _show(target, text: str, markup) -> None:
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await target.message.answer(text, reply_markup=markup, parse_mode="HTML")
        await target.answer()
    else:
        await target.answer(text, reply_markup=markup, parse_mode="HTML")


async def _blacklist_view(target, page: int = 0, *, notice: str = "") -> None:
    page = max(0, int(page))
    data = await asyncio.to_thread(greetings.blacklist_page, page)
    max_page = max(0, (max(data["id_count"], data["name_count"]) - 1) // 10)
    if page > max_page:
        page = max_page
        data = await asyncio.to_thread(greetings.blacklist_page, page)
    lines = [
        "⊘ <b>Общий чёрный список</b>",
        f"ID: <b>{data['id_count']}</b> · username: <b>{data['name_count']}</b>",
        "Применяется к набору команды и охране группы.",
        "Администраторы каналов защищены от повторного контакта.",
    ]
    if notice:
        lines.append(f"\n{_h(notice)}")
    rows = []
    for user_id, username, source in data["ids"]:
        name_note = f" (@{_h(username)})" if username else ""
        source_note = _BLACKLIST_SOURCE_RU.get(str(source or ""), str(source or ""))
        lines.append(f"• ID <code>{user_id}</code>{name_note} · {_h(source_note)}")
        rows.append((f"× Убрать ID {user_id}", f"bl:rm:i:{user_id}:{page}"))
    for username in data["names"]:
        lines.append(f"• @{_h(username)}")
        rows.append((f"× @{username}", f"bl:rm:u:{username}:{page}"))
    rows.append(("⌕ Найти по ID / username", "bl:search"))
    rows.append(("+ Добавить ID / username", "bl:add"))
    rows.append(("↓ Выгрузить весь список", "bl:exp:txt"))
    rows.append(("▤ Таблица ID и username · CSV", "bl:exp:csv"))
    if max(data["id_count"], data["name_count"]) > 10:
        rows.append(_page_controls("bl:p", page, max(data["id_count"], data["name_count"]), 10))
    rows.append(("⌫ Очистить ручные и импортированные правила", "bl:clr:c"))
    rows.append(("← Админ-панель", "admin"))
    await _show(target, "\n".join(lines), _kb(*rows))


async def _search_context(state: FSMContext, token: str) -> dict:
    saved = await state.get_data()
    if (
        not saved.get("bl_search_query")
        or not token
        or token != saved.get("bl_search_token")
    ):
        raise ValueError("Поиск устарел. Откройте поиск заново.")
    return saved


async def _blacklist_search_view(
    target, state: FSMContext, *, saved: dict | None = None, page: int = 0, notice: str = "",
) -> None:
    saved = saved or await state.get_data()
    token = str(saved["bl_search_token"])
    data = await asyncio.to_thread(
        greetings.search_blacklist,
        str(saved["bl_search_query"]),
        page,
        known_usernames=tuple(saved.get("bl_search_names") or ()),
    )
    await state.update_data(bl_search_names=data["usernames"])
    page = data["page"]
    lines = [
        f"⌕ <b>Поиск в чёрном списке: {_h(data['query'])}</b>",
        f"Совпадений: ID — <b>{data['id_count']}</b>, правил по username — <b>{data['name_count']}</b>.",
    ]
    if data["id_count"] and data["name_count"]:
        lines.append(
            "Найдены отдельные правила по ID и по username: удалите оба, "
            "если нужно полностью убрать человека."
        )
    if any(str(source or "") == "channel_admin" for _, _, source in data["ids"]):
        lines.append(
            "Для администратора канала удаление сохранит исключение: "
            "повторные сканирования не вернут этот ID в чёрный список."
        )
    if notice:
        lines.append(f"\n{_h(notice)}")
    rows = []
    for user_id, username, source in data["ids"]:
        name_note = f" (@{_h(username)})" if username else ""
        source_note = _BLACKLIST_SOURCE_RU.get(str(source or ""), str(source or ""))
        lines.append(f"• ID <code>{user_id}</code>{name_note} · {_h(source_note)}")
        rows.append((f"× Убрать ID {user_id}", f"bl:br:{token}:i:{user_id}:{page}"))
    for username in data["names"]:
        lines.append(f"• правило @{_h(username)}")
        rows.append((f"× Убрать @{username}", f"bl:br:{token}:u:{username}:{page}"))
    if not data["ids"] and not data["names"]:
        lines.append("\nПо этому запросу записей нет.")
    if data["usernames"]:
        lines.append(
            "\nСвязанный username: " + ", ".join(f"@{_h(n)}" for n in data["usernames"])
        )
    if data["pages"] > 1:
        rows.append(_page_controls(f"bl:bs:{token}", page, max(data["id_count"], data["name_count"]), 10))
    rows.extend([
        ("⌕ Новый поиск", "bl:search"),
        ("← Весь чёрный список", "bl:menu"),
        ("← Админ-панель", "admin"),
    ])
    await _show(target, "\n".join(lines), _kb(*rows))


async def _deliver_export(bot, user_id: int, *, fmt: str = "csv") -> None:
    try:
        async with _EXPORT_SEMAPHORE:
            if not is_owner(user_id):
                return
            _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
            if _EXPORT_ROOT.is_symlink():
                raise RuntimeError("Unexpected blacklist export directory link")
            with tempfile.TemporaryDirectory(prefix="blacklist_export_", dir=_EXPORT_ROOT) as directory:
                builder = export_blacklist_txt if fmt == "txt" else export_blacklist_csv
                generation = asyncio.create_task(asyncio.to_thread(builder, directory))
                try:
                    result = await asyncio.shield(generation)
                except asyncio.CancelledError:
                    await asyncio.gather(generation, return_exceptions=True)
                    raise
                if not result.ids and not result.username_rules:
                    await bot.send_message(user_id, "Чёрный список пуст.", parse_mode=None)
                    return
                paths = result.files
                caption = (
                    "⊘ Чёрный список · полностью\n"
                    f"ID: {result.ids:,} · с username: {result.ids_with_username:,}\n"
                    f"Отдельных правил по username: {result.username_rules:,}\n"
                    "CSV: ID и известный username.\n"
                    "Для правил по username без ID поле ID пустое."
                ).replace(",", " ")
                for number, path in enumerate(paths, 1):
                    if not is_owner(user_id):
                        return
                    file_caption = caption
                    group = paths
                    if fmt == "txt":
                        if path in result.id_files:
                            group = result.id_files
                            file_caption = (
                                f"⊘ ID для импорта: {result.ids:,}\n"
                                "Только числа — один ID на строку. Без заголовка."
                            ).replace(",", " ")
                        else:
                            group = result.username_files
                            file_caption = (
                                f"⊘ Username для импорта: {result.unique_usernames:,}\n"
                                "@username — один на строку. Без повторов и заголовка.\n"
                                "Включены известные имена из ID и отдельные правила по username."
                            ).replace(",", " ")
                    if len(group) > 1:
                        file_caption += f"\nЧасть {group.index(path)+1}/{len(group)}"
                    for attempt in range(5):
                        try:
                            await bot.send_document(
                                user_id, FSInputFile(path), caption=file_caption, parse_mode=None
                            )
                            break
                        except TelegramRetryAfter as exc:
                            if attempt == 4:
                                raise
                            await asyncio.sleep(max(float(exc.retry_after), 1))
                    if number < len(paths):
                        await asyncio.sleep(0.3)
    except asyncio.CancelledError:
        raise
    except Exception:
        logging.exception("[blacklist-ui] Export failed")
        try:
            await bot.send_message(user_id, "Не удалось завершить выгрузку чёрного списка. Повторите позже.", parse_mode=None)
        except Exception:
            pass
    finally:
        if _EXPORT_TASKS.get(user_id) is asyncio.current_task():
            _EXPORT_TASKS.pop(user_id, None)


async def _start_export(c: CallbackQuery, *, fmt: str = "csv") -> None:
    user_id = int(c.from_user.id)
    if not is_owner(user_id):
        await c.answer("Раздел доступен только владельцу.", show_alert=True)
        return
    existing = _EXPORT_TASKS.get(user_id)
    if existing and not existing.done():
        await c.answer("Выгрузка уже готовится.", show_alert=True)
        return
    task = asyncio.create_task(_deliver_export(c.bot, user_id, fmt=fmt), name=f"blacklist_{fmt}_{user_id}")
    _EXPORT_TASKS[user_id] = task
    await c.answer(f"Формирую весь чёрный список; {fmt.upper()} придёт в личные сообщения.")


async def cancel_exports() -> None:
    tasks = list(_EXPORT_TASKS.values())
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


def _private_owner_callback(c: CallbackQuery) -> bool:
    chat = getattr(getattr(c, "message", None), "chat", None)
    chat_type = str(getattr(getattr(chat, "type", ""), "value", getattr(chat, "type", "")))
    return bool(is_owner(getattr(getattr(c, "from_user", None), "id", None)) and (not chat or chat_type == "private"))


@router.callback_query(F.data.startswith("bl:"))
async def blacklist_callback(c: CallbackQuery, state: FSMContext) -> None:
    if not _private_owner_callback(c):
        await c.answer("Раздел доступен только владельцу в личном чате.", show_alert=True)
        return
    parts = str(c.data or "").split(":")
    try:
        action = parts[1]
        if action == "menu":
            await state.clear()
            await _blacklist_view(c, 0)
        elif action == "p":
            await state.clear()
            await _blacklist_view(c, int(parts[2]))
        elif action == "search":
            await state.clear()
            await state.set_state(BlacklistInput.waiting)
            await state.update_data(action="search")
            await _show(
                c,
                "Введите один Telegram ID или @username для поиска, например <code>123456789</code> или <code>@example</code>.",
                _kb(("← Назад", "bl:menu")),
            )
        elif action == "add":
            await state.clear()
            await state.set_state(BlacklistInput.waiting)
            await state.update_data(action="add")
            await _show(
                c,
                "Отправьте ID или @username (через пробел или с новой строки) или перешлите сообщение пользователя.",
                _kb(("← Назад", "bl:menu")),
            )
        elif action == "rm":
            kind = "id" if parts[2] == "i" else "username" if parts[2] == "u" else None
            if kind is None:
                raise ValueError("Неизвестный тип правила.")
            value, page = parts[3], int(parts[4])
            removed = await asyncio.to_thread(
                greetings.remove_blacklist, kind, value, actor_id=c.from_user.id
            )
            await _blacklist_view(
                c, page, notice="✓ Запись удалена." if removed else "Запись уже отсутствует."
            )
        elif action == "bs":
            saved = await _search_context(state, parts[2])
            await _blacklist_search_view(c, state, saved=saved, page=int(parts[3]))
        elif action == "br":
            saved = await _search_context(state, parts[2])
            kind = "id" if parts[3] == "i" else "username" if parts[3] == "u" else None
            if kind is None:
                raise ValueError("Неизвестный тип правила.")
            removed = await asyncio.to_thread(
                greetings.remove_blacklist, kind, parts[4], actor_id=c.from_user.id
            )
            await _blacklist_search_view(
                c,
                state,
                saved=saved,
                page=int(parts[5]),
                notice="✓ Правило удалено." if removed else "Правило уже отсутствует.",
            )
        elif action == "exp":
            await _start_export(c, fmt="txt" if parts[2] == "txt" else "csv")
        elif action == "clr":
            if parts[2] == "c":
                await _show(
                    c,
                    "Удалить ручные и импортированные записи? Администраторы каналов останутся в чёрном списке.",
                    _kb(("⌫ Да, очистить", "bl:clr:y"), ("← Отмена", "bl:menu")),
                )
            elif parts[2] == "y":
                removed = await asyncio.to_thread(greetings.clear_blacklist)
                await _blacklist_view(c, 0, notice=f"Удалено записей: {removed}.")
            else:
                raise ValueError("Кнопка устарела.")
        else:
            await c.answer("Кнопка устарела.", show_alert=True)
    except (IndexError, ValueError) as exc:
        await c.answer(str(exc)[:180] or "Ошибка данных", show_alert=True)


@router.message(BlacklistInput.waiting)
async def blacklist_input(m: Message, state: FSMContext) -> None:
    if not is_owner(getattr(getattr(m, "from_user", None), "id", None)):
        await state.clear()
        return
    data = await state.get_data()
    action = data.get("action")
    raw = str(getattr(m, "text", None) or getattr(m, "caption", None) or "").strip()
    if action == "search":
        try:
            saved = {
                "bl_search_token": secrets.token_hex(4),
                "bl_search_query": raw,
                "bl_search_names": [],
            }
            preview = await asyncio.to_thread(greetings.search_blacklist, raw, 0)
        except ValueError as exc:
            await m.answer(str(exc), parse_mode=None, reply_markup=_kb(("← Чёрный список", "bl:menu")))
            return
        await state.clear()
        saved["bl_search_names"] = preview["usernames"]
        await state.update_data(**saved)
        await _blacklist_search_view(m, state, saved=saved, page=0)
        return
    if action == "add":
        fwd = getattr(m, "forward_origin", None)
        ids, names, errors = greetings.parse_blacklist(raw)
        sender_user = getattr(fwd, "sender_user", None)
        if sender_user is not None:
            ids.append(int(sender_user.id))
            if getattr(sender_user, "username", None):
                names.append(str(sender_user.username).lstrip("@").lower())
        if not ids and not names:
            await m.answer(
                "Не удалось распознать Telegram ID или @username.",
                parse_mode=None,
                reply_markup=_kb(("← Чёрный список", "bl:menu")),
            )
            return
        try:
            added_ids, added_names = await asyncio.to_thread(
                greetings.add_blacklist, ids, names, int(m.from_user.id)
            )
        except ValueError as exc:
            await m.answer(str(exc), parse_mode=None, reply_markup=_kb(("← Чёрный список", "bl:menu")))
            return
        await state.clear()
        note = f"✓ Добавлено ID: {added_ids}, username: {added_names}."
        if errors:
            note += f" Пропущено: {', '.join(errors[:5])}"
        await _blacklist_view(m, 0, notice=note)
        return
    await state.clear()
