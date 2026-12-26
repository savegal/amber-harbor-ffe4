"""Regression checks for configurable, failure-safe interface images."""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import EditMessageMedia, SendPhoto

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
import utils
from keyboards import kb_admin


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


class _FakePanelBot:
    def __init__(self) -> None:
        self.photo_attempts = 0
        self.text_edits = 0
        self.text_sends = 0
        self.deleted: list[tuple[int, int]] = []

    async def send_photo(self, **_kwargs):
        self.photo_attempts += 1
        raise TelegramBadRequest(method=SendPhoto(chat_id=1001, photo="broken"), message="bad Telegram file_id")

    async def edit_message_media(self, **_kwargs):
        self.photo_attempts += 1
        raise TelegramBadRequest(
            method=EditMessageMedia(chat_id=1001, message_id=501, media=_kwargs["media"]),
            message="bad Telegram file_id",
        )

    async def edit_message_text(self, **_kwargs):
        self.text_edits += 1
        return True

    async def send_message(self, *, chat_id, **_kwargs):
        self.text_sends += 1
        return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=901)

    async def delete_message(self, *, chat_id, message_id):
        self.deleted.append((int(chat_id), int(message_id)))


def main() -> int:
    settings: dict[str, str] = {}
    original_get_setting = app.get_setting
    original_set_setting = app.set_setting
    original_main_view = app._main_menu_view
    original_main_photo = app._main_menu_photo_file_id
    original_is_admin = app.is_admin
    original_worker_getter = app.get_or_create_worker
    original_reset_panel = app.reset_panel
    original_write_admin_audit = app.write_admin_audit
    original_db_get_ui_state = db.get_ui_state
    original_db_set_ui_state = db.set_ui_state
    original_logging_disable_level = logging.root.manager.disable
    try:
        logging.disable(logging.CRITICAL)
        app.get_setting = lambda key, default=None: settings.get(key, default)
        app.set_setting = lambda key, value: settings.__setitem__(key, value)

        assert app._interface_image_slot("main_menu") == {
            "file_id": None,
            "visible": False,
        }
        app._save_interface_image_slot(
            "main_menu",
            file_id="telegram-photo-file-id",
            visible=True,
        )
        assert app._main_menu_photo_file_id() == "telegram-photo-file-id"
        overview_text, overview_markup = app._admin_images_overview_view()
        assert "✓ отображается" in overview_text
        overview_buttons = _buttons(overview_markup)
        assert ("◎ Профиль", "adm_images:profile") in overview_buttons
        assert ("≡ История проектов", "adm_images:history") in overview_buttons
        assert not any(route == "adm_images:my_stats" for _, route in overview_buttons)
        detail_text, detail_markup = app._admin_image_slot_view("main_menu")
        assert "только в главном меню" in detail_text
        assert ("○ Скрыть изображение", "adm_images:main_menu:hide") in _buttons(detail_markup)

        app._save_interface_image_slot(
            "main_menu",
            file_id="telegram-photo-file-id",
            visible=False,
        )
        assert app._main_menu_photo_file_id() is None
        hidden_buttons = _buttons(app._admin_image_slot_view("main_menu")[1])
        assert ("◉ Показать изображение", "adm_images:main_menu:show") in hidden_buttons
        assert ("▨ Изображения", "adm_images") in _buttons(kb_admin())

        for slot_name in ("profile", "history"):
            app._save_interface_image_slot(
                slot_name,
                file_id=f"{slot_name}-photo",
                visible=True,
            )
            assert app._interface_image_photo_file_id(slot_name) == f"{slot_name}-photo"
            slot_text, slot_markup = app._admin_image_slot_view(slot_name)
            assert "отображается" in slot_text
            assert (
                "○ Скрыть изображение",
                f"adm_images:{slot_name}:hide",
            ) in _buttons(slot_markup)

        settings["interface_image:my_stats"] = (
            '{"file_id":"old-stats-photo","visible":true}'
        )
        assert app._interface_image_photo_file_id("my_stats") is None
        old_slot_text, old_slot_markup = app._admin_image_slot_view("my_stats")
        assert "таблицей без изображения" in old_slot_text
        assert not any(":upload" in callback for _, callback in _buttons(old_slot_markup))

        assert app._offer_photo_file_id(SimpleNamespace(
            image_file_id="offer-photo",
            image_visible=True,
        )) == "offer-photo"
        assert app._offer_photo_file_id(SimpleNamespace(
            image_file_id="offer-photo",
            image_visible=False,
        )) is None

        # The upload handler stores Telegram's largest photo variant, makes it
        # visible immediately, clears the FSM state and rebuilds the controls.
        reset_calls: list[tuple[int, str]] = []

        class FakeUploadState:
            def __init__(self) -> None:
                self.cleared = False

            async def get_data(self):
                return {"interface_image_slot": "main_menu"}

            async def clear(self):
                self.cleared = True

        async def fake_reset_panel(_bot, chat_id, _worker, text, _markup, **_kwargs):
            reset_calls.append((int(chat_id), text))

        app.is_admin = lambda _tg_id: True
        app.get_or_create_worker = lambda tg_id, *_args: SimpleNamespace(id=9, tg_id=tg_id)
        app.reset_panel = fake_reset_panel
        app.write_admin_audit = lambda *_args, **_kwargs: True
        upload_state = FakeUploadState()
        upload_message = SimpleNamespace(
            from_user=SimpleNamespace(
                id=1009,
                username="admin",
                full_name="Admin",
            ),
            chat=SimpleNamespace(id=1009),
            photo=[
                SimpleNamespace(file_id="small-photo"),
                SimpleNamespace(file_id="largest-photo"),
            ],
        )
        asyncio.run(app.adm_images_upload_input(upload_message, upload_state))
        assert upload_state.cleared is True
        assert app._interface_image_slot("main_menu") == {
            "file_id": "largest-photo",
            "visible": True,
        }
        assert reset_calls and "отображается" in reset_calls[-1][1]

        # A broken saved Telegram file_id must result in the regular text menu.
        app._main_menu_view = lambda _worker: ("⌂ Menu", "inline-menu")
        app._save_interface_image_slot("offers", file_id="broken-file-id", visible=True)

        class FakeIncomingMessage:
            def __init__(self) -> None:
                self.photo_attempts = 0
                self.text_answers: list[tuple[str, object]] = []

            async def answer_photo(self, **_kwargs):
                self.photo_attempts += 1
                raise TelegramBadRequest(
                    method=SendPhoto(chat_id=1001, photo="broken-file-id"),
                    message="wrong file identifier",
                )

            async def answer(self, text, reply_markup=None, **_kwargs):
                self.text_answers.append((text, reply_markup))
                return SimpleNamespace()

        incoming = FakeIncomingMessage()
        asyncio.run(
            app._answer_main_menu(
                incoming,
                SimpleNamespace(id=1, tg_id=1001),
            )
        )
        assert incoming.photo_attempts == 1
        assert incoming.text_answers == [("⌂ Menu", "inline-menu")]

        # /start installs the persistent bottom keyboard through a short
        # visible message. Deleting it can hide the reply button on clients.
        # The actual menu arrives once with its final inline controls.
        app._save_interface_image_slot("offers", file_id="broken-file-id", visible=False)

        class FakeBootstrapMenu:
            chat = SimpleNamespace(id=1001)
            message_id = 501

            def __init__(self) -> None:
                self.deleted = False
                self.edit_attempts = 0

            async def edit_text(self, *_args, **_kwargs):
                self.edit_attempts += 1

            async def edit_reply_markup(self, **_kwargs):
                self.edit_attempts += 1

            async def delete(self):
                self.deleted = True

        class FakeBootstrapIncoming:
            def __init__(self) -> None:
                self.bootstrap = FakeBootstrapMenu()
                self.answers: list[tuple[str, object]] = []

            async def answer(self, text, reply_markup=None, **_kwargs):
                self.answers.append((text, reply_markup))
                if len(self.answers) == 1:
                    return self.bootstrap
                return SimpleNamespace(chat=SimpleNamespace(id=1001), message_id=502)

        bootstrap_incoming = FakeBootstrapIncoming()
        with patch.object(app, "set_ui_state") as remember:
            asyncio.run(
                app._answer_main_menu(
                    bootstrap_incoming,
                    SimpleNamespace(id=1, tg_id=1001),
                    install_bottom_keyboard=True,
                )
            )
        remember.assert_called_once_with(1, {"chat_id": 1001, "last_message_id": 502})
        assert len(bootstrap_incoming.answers) == 2
        installer_text, installer_markup = bootstrap_incoming.answers[0]
        assert installer_text == "⌂ Кнопка «Главное меню» доступна под полем ввода."
        assert installer_markup.keyboard[0][0].text == "🏠 Меню"
        assert bootstrap_incoming.answers[-1] == ("⌂ Menu", "inline-menu")
        assert bootstrap_incoming.bootstrap.edit_attempts == 0
        assert bootstrap_incoming.bootstrap.deleted is False

        # A configured menu photo follows the same atomic path: the visible
        # photo already contains its final inline controls when it appears.
        app._save_interface_image_slot("offers", file_id="valid-photo", visible=True)

        class FakePhotoIncoming(FakeBootstrapIncoming):
            def __init__(self) -> None:
                super().__init__()
                self.photo_calls: list[dict[str, object]] = []

            async def answer_photo(self, **kwargs):
                self.photo_calls.append(dict(kwargs))
                return SimpleNamespace(chat=SimpleNamespace(id=1001), message_id=503)

        photo_incoming = FakePhotoIncoming()
        with patch.object(app, "set_ui_state") as remember:
            asyncio.run(
                app._answer_main_menu(
                    photo_incoming,
                    SimpleNamespace(id=1, tg_id=1001),
                    install_bottom_keyboard=True,
                )
            )
        remember.assert_called_once_with(1, {"chat_id": 1001, "last_message_id": 503})
        assert len(photo_incoming.answers) == 1
        assert len(photo_incoming.photo_calls) == 1
        assert photo_incoming.photo_calls[0]["photo"] == "valid-photo"
        assert photo_incoming.photo_calls[0]["caption"] == "⌂ Menu"
        assert photo_incoming.photo_calls[0]["reply_markup"] == "inline-menu"
        assert photo_incoming.bootstrap.edit_attempts == 0
        assert photo_incoming.bootstrap.deleted is False

        # The reusable panel helper has the same fallback for callback panels.
        remembered: list[tuple[int, dict[str, int]]] = []
        db.get_ui_state = lambda _worker_id: None
        db.set_ui_state = lambda worker_id, value: remembered.append((worker_id, value))
        worker = SimpleNamespace(id=7, tg_id=1007)

        class _SuccessfulPhotoEditBot(_FakePanelBot):
            def __init__(self) -> None:
                super().__init__()
                self.edited_media = None

            async def edit_message_media(self, **kwargs):
                self.edited_media = kwargs["media"]
                return True

        successful_photo_bot = _SuccessfulPhotoEditBot()
        current_photo_panel = SimpleNamespace(
            chat=SimpleNamespace(id=1007),
            message_id=76,
            photo=[object()],
        )
        shown_as_photo = asyncio.run(
            utils.edit_panel(
                successful_photo_bot,
                worker,
                "⌂ Menu",
                message=current_photo_panel,
                photo="valid-file-id",
            )
        )
        assert shown_as_photo is True
        assert successful_photo_bot.edited_media.media == "valid-file-id"
        assert remembered[-1][1] == {"last_message_id": 76, "chat_id": 1007}

        # A single offer opened from a new text menu must appear next to that
        # menu, even when ui_state still points at an older photo card.
        class _SuccessfulPhotoSendBot(_FakePanelBot):
            def __init__(self) -> None:
                super().__init__()
                self.photo_chat_id = None

            async def send_photo(self, **kwargs):
                self.photo_attempts += 1
                self.photo_chat_id = kwargs["chat_id"]
                return SimpleNamespace(chat=SimpleNamespace(id=kwargs["chat_id"]), message_id=80)

            async def edit_message_media(self, **_kwargs):
                raise AssertionError("must not edit the saved, older photo card")

        db.get_ui_state = lambda _worker_id: {"last_message_id": 76, "chat_id": 1007}
        new_menu = SimpleNamespace(chat=SimpleNamespace(id=1007), message_id=77, photo=None)
        photo_send_bot = _SuccessfulPhotoSendBot()
        assert asyncio.run(
            utils.edit_panel(
                photo_send_bot,
                worker,
                "Single offer card",
                message=new_menu,
                photo="offer-image-id",
            )
        ) is True
        assert photo_send_bot.photo_chat_id == 1007
        assert photo_send_bot.deleted == [(1007, 77)]
        assert remembered[-1][1] == {"last_message_id": 80, "chat_id": 1007}
        db.get_ui_state = lambda _worker_id: None

        panel_bot = _FakePanelBot()
        current_text_panel = SimpleNamespace(
            chat=SimpleNamespace(id=1007),
            message_id=77,
            photo=None,
        )
        shown_as_photo = asyncio.run(
            utils.edit_panel(
                panel_bot,
                worker,
                "⌂ Menu",
                reply_markup="inline-menu",
                message=current_text_panel,
                photo="broken-file-id",
            )
        )
        assert shown_as_photo is True
        assert panel_bot.photo_attempts == 1
        assert panel_bot.text_edits == 1
        assert remembered[-1][1] == {
            "last_message_id": 77,
            "chat_id": 1007,
        }

        # Leaving an existing photo panel replaces it with text and removes the
        # stale media message if Telegram cannot edit media into text.
        class _PhotoToTextBot(_FakePanelBot):
            async def edit_message_text(self, **_kwargs):
                self.text_edits += 1
                raise RuntimeError("there is no text in the message to edit")

        photo_to_text_bot = _PhotoToTextBot()
        current_photo_panel = SimpleNamespace(
            chat=SimpleNamespace(id=1007),
            message_id=78,
            photo=[object()],
        )
        asyncio.run(
            utils.edit_panel(
                photo_to_text_bot,
                worker,
                "Next panel",
                message=current_photo_panel,
            )
        )
        assert photo_to_text_bot.text_sends == 1
        assert photo_to_text_bot.text_edits == 0
        assert photo_to_text_bot.deleted == [(1007, 78)]

        # The Stop button can live on a photo offer card. Its confirmation
        # must replace that photo instead of calling editMessageText on it.
        class _OfferSession:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return None

            def get(self, _model, _offer_id):
                return SimpleNamespace(title="Оффер с фото", is_open=True,
                                       auto_start_queued=False)

        class _StopCallback:
            data = "offer_stop:42:r:o:3"
            from_user = SimpleNamespace(id=1007, username="admin", full_name="Admin")
            message = SimpleNamespace(chat=SimpleNamespace(id=1007),
                                      message_id=81, photo=[object()])

            async def answer(self, *_args, **_kwargs):
                return None

        class _StopPanelBot(_FakePanelBot):
            def __init__(self):
                super().__init__()
                self.sent_text = ""
                self.sent_markup = None

            async def send_message(self, *, chat_id, **kwargs):
                self.sent_text = kwargs["text"]
                self.sent_markup = kwargs["reply_markup"]
                return await super().send_message(chat_id=chat_id, **kwargs)

        stop_panel_bot = _StopPanelBot()
        with patch.object(app, "session", lambda: _OfferSession()), \
                patch.object(app, "bot", stop_panel_bot), \
                patch.object(app, "_manual_stop_offer_and_freeze_sync",
                             side_effect=AssertionError("Stopped before confirmation")):
            asyncio.run(app.cb_offer_stop(_StopCallback()))
        assert stop_panel_bot.text_edits == 0
        assert stop_panel_bot.text_sends == 1
        assert stop_panel_bot.deleted == [(1007, 81)]
        assert "Подтверждение остановки оффера" in stop_panel_bot.sent_text
        assert ("✓ Да, остановить", "offer_stop_confirm:42:r:o:3") in _buttons(
            stop_panel_bot.sent_markup)
        assert ("× Отменить", "offer_open:42:page:3") in _buttons(
            stop_panel_bot.sent_markup)

        # Long panels must keep all text instead of being cut to the shorter
        # Telegram caption limit just to preserve a decorative image.
        long_panel_bot = _FakePanelBot()
        long_text = "x" * (utils.TELEGRAM_CAPTION_MAX_UTF16_UNITS + 1)
        long_text_panel = SimpleNamespace(
            chat=SimpleNamespace(id=1007),
            message_id=79,
            photo=None,
        )
        shown_as_photo = asyncio.run(
            utils.edit_panel(
                long_panel_bot,
                worker,
                long_text,
                message=long_text_panel,
                photo="valid-file-id",
            )
        )
        assert shown_as_photo is True
        assert long_panel_bot.photo_attempts == 0
        assert long_panel_bot.text_edits == 1
    finally:
        app.get_setting = original_get_setting
        app.set_setting = original_set_setting
        app._main_menu_view = original_main_view
        app._main_menu_photo_file_id = original_main_photo
        app.is_admin = original_is_admin
        app.get_or_create_worker = original_worker_getter
        app.reset_panel = original_reset_panel
        app.write_admin_audit = original_write_admin_audit
        db.get_ui_state = original_db_get_ui_state
        db.set_ui_state = original_db_set_ui_state
        logging.disable(original_logging_disable_level)

    print("interface image checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
