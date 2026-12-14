"""Regression checks for visible clickable usernames and chat buttons on payment checks."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import EditMessageText, SendMessage
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import app  # noqa: E402
import db  # noqa: E402
from db import Base, Offer, Payment, PaymentItem, Worker  # noqa: E402
from keyboards import build_payment_chat_button, kb_payment_actions  # noqa: E402
from teamlead_access import required_permission_for_callback  # noqa: E402


def _all_buttons(markup) -> list:
    return [btn for row in getattr(markup, "inline_keyboard", []) for btn in row]


def _assert_valid_markup(markup) -> None:
    payload = markup.model_dump(exclude_none=True)
    for row in payload["inline_keyboard"]:
        for button in row:
            assert button.get("style") in {None, "primary", "success", "danger"}, button
            cb = button.get("callback_data")
            if cb is not None:
                assert len(str(cb).encode("utf-8")) <= 64, cb


class _FakeBot:
    def __init__(self, *, reject_tg_user_url: bool = False, reject_tg_user_mention: bool = False):
        self.reject_tg_user_url = reject_tg_user_url
        self.reject_tg_user_mention = reject_tg_user_mention
        self.sent: list[dict] = []
        self.edited: list[dict] = []

    def _check_privacy(self, method, text: str, reply_markup) -> None:
        if self.reject_tg_user_url and reply_markup is not None:
            for btn in _all_buttons(reply_markup):
                if str(getattr(btn, "url", "") or "").startswith("tg://user?id="):
                    raise TelegramBadRequest(
                        method=method,
                        message="Bad Request: BUTTON_USER_PRIVACY_RESTRICTED",
                    )
        if self.reject_tg_user_mention and "tg://user?id=" in str(text or ""):
            raise TelegramBadRequest(
                method=method,
                message="Bad Request: BUTTON_USER_PRIVACY_RESTRICTED",
            )

    async def send_message(self, chat_id, text, **kwargs):
        self._check_privacy(SendMessage(chat_id=chat_id, text=text), text, kwargs.get("reply_markup"))
        msg_id = 100 + len(self.sent)
        self.sent.append({"chat_id": chat_id, "text": text, **kwargs})
        return SimpleNamespace(chat=SimpleNamespace(id=chat_id, type="private"), message_id=msg_id)

    async def edit_message_text(self, text, **kwargs):
        chat_id = kwargs.get("chat_id", 0)
        message_id = kwargs.get("message_id", 0)
        self._check_privacy(
            EditMessageText(chat_id=chat_id, message_id=message_id, text=text),
            text,
            kwargs.get("reply_markup"),
        )
        self.edited.append({"text": text, **kwargs})
        return SimpleNamespace(chat=SimpleNamespace(id=chat_id, type="private"), message_id=message_id)

    async def delete_message(self, **_kwargs):
        return True


class _FakeCallback:
    def __init__(self, actor_id: int, data: str, *, username: str | None = "admin_user", message=None):
        self.data = data
        self.from_user = SimpleNamespace(
            id=actor_id,
            username=username,
            full_name=f"Admin {actor_id}",
        )
        self.message = message or SimpleNamespace(
            chat=SimpleNamespace(id=actor_id, type="private"),
            message_id=55,
            text="stub",
            caption=None,
            photo=None,
            reply_markup=None,
        )
        self.bot = None
        self.answers: list[tuple[tuple, dict]] = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


def main() -> int:
    # 1. Notice builder preserves backwards compatibility and injects clickable Username.
    preview = "≡ *Чек на выплату*\n\n◎ Траффер: Иван\n└ ID: `777001`\n\n◇ *Оплата в личке*\n₽ *Итог*"
    with_user = app._admin_payout_notice_from_preview(
        preview, 42, "Иван", worker_username="@ivan_traffer"
    )
    assert "◎ Траффер: Иван\n├ Username: @ivan\\_traffer\n└ ID: `777001`" in with_user
    assert "`@ivan" not in with_user
    without_user = app._admin_payout_notice_from_preview(
        preview, 43, "Пётр", worker_username=""
    )
    assert "◎ Траффер: Пётр\n├ Username: —\n└ ID: `777001`" in without_user

    # 2. Keyboard buttons for with-username, without-username, and privacy fallback.
    kb_user = kb_payment_actions(10, 777001, worker_username="ivan_traffer")
    _assert_valid_markup(kb_user)
    chat_btn_user = next(b for b in _all_buttons(kb_user) if b.text == "◎ Перейти в чат")
    assert chat_btn_user.url == "https://t.me/ivan_traffer"

    kb_id = kb_payment_actions(11, 777002, worker_username=None)
    _assert_valid_markup(kb_id)
    chat_btn_id = next(b for b in _all_buttons(kb_id) if b.text == "◎ Перейти в чат")
    assert chat_btn_id.url == "tg://user?id=777002"

    kb_fb = kb_payment_actions(12, 777002, worker_username=None, force_chat_fallback=True)
    _assert_valid_markup(kb_fb)
    chat_btn_fb = next(b for b in _all_buttons(kb_fb) if b.text == "◎ Перейти в чат")
    assert chat_btn_fb.url is None and chat_btn_fb.callback_data == "pay_chat:12:n"

    invalid_btn = build_payment_chat_button(13, 777003, worker_username="bad user!")
    assert invalid_btn.url == "tg://user?id=777003"

    # 3. Teamlead permission policy for new callbacks.
    assert required_permission_for_callback("pay_chat:5") == "finance.view"
    assert required_permission_for_callback("pay_chat_ping:5") == "payments.manage"
    assert "pay_chat_ping" in app._TEAMLEAD_PAYMENT_CALLBACK_HEADS

    with TemporaryDirectory(prefix="pay_receipt_chat_") as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'receipts.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            admin = Worker(tg_id=999, username="owner_adm", display_name="Owner", is_approved=True)
            w_user = Worker(tg_id=5001, username="traffer_one", display_name="Иван Траффер", is_approved=True)
            w_no_user = Worker(tg_id=5002, username=None, display_name="Скрытый Траффер", is_approved=True)
            w_only_uname = Worker(tg_id=5003, username="onlynick", display_name="", is_approved=True)
            offer = Offer(title="Test Offer", channel_id=-100500, price_uah=100, description="", is_open=False, start_at=datetime.now(timezone.utc))
            s.add_all([admin, w_user, w_no_user, w_only_uname, offer])
            s.flush()
            p_user = Payment(worker_id=w_user.id, amount_uah=1000, usdt_trc20="", payout_network="external", status="pending")
            p_no_user = Payment(worker_id=w_no_user.id, amount_uah=2000, usdt_trc20="", payout_network="external", status="pending")
            p_only_uname = Payment(worker_id=w_only_uname.id, amount_uah=3000, usdt_trc20="", payout_network="external", status="pending")
            s.add_all([p_user, p_no_user, p_only_uname])
            s.flush()
            for pay in (p_user, p_no_user, p_only_uname):
                s.add(PaymentItem(payment_id=pay.id, offer_id=offer.id, leads_count=1, price_uah=pay.amount_uah, subtotal_uah=pay.amount_uah))
            p_user_id, p_no_user_id, p_only_uname_id = int(p_user.id), int(p_no_user.id), int(p_only_uname.id)
            w_no_user_id = int(w_no_user.id)

        rendered: list[tuple[str, object]] = []

        async def _capture_panel(_bot, _worker, text, markup, **_kwargs):
            _assert_valid_markup(markup)
            rendered.append((text, markup))
            return None

        try:
            with (
                patch.object(app, "session", lambda: Session()),
                patch.object(db, "session", lambda: Session()),
                patch.object(app, "is_admin", lambda tg_id: int(tg_id) == 999),
                patch.object(app, "has_permission", lambda _tg_id, _perm: True),
                patch.object(app, "get_or_create_worker", lambda tg_id, *_a, **_kw: admin),
                patch.object(app.CFG, "ADMIN_IDS", [999]),
            ):
                # 4. notify_admins retries cleanly on BUTTON_USER_PRIVACY_RESTRICTED.
                fake_bot = _FakeBot(reject_tg_user_url=True)
                kb_fb_11 = kb_payment_actions(11, 777002, worker_username=None, force_chat_fallback=True)
                with patch.object(app, "bot", fake_bot):
                    delivered = asyncio.run(
                        app.notify_admins(
                            without_user,
                            reply_markup=kb_id,
                            parse_mode="Markdown",
                            fallback_reply_markup=kb_fb_11,
                        )
                    )
                assert delivered == 1 and len(fake_bot.sent) == 1
                sent_chat_btn = next(b for b in _all_buttons(fake_bot.sent[0]["reply_markup"]) if b.text == "◎ Перейти в чат")
                assert sent_chat_btn.callback_data == "pay_chat:11:n"

                # 5. adm_payments list shows username without duplicating @nick · @nick.
                with patch.object(app, "edit_panel", _capture_panel):
                    asyncio.run(app.adm_payments(_FakeCallback(999, "adm_payments:all:0")))
                list_text = rendered[-1][0]
                assert "Иван Траффер · @traffer\\_one" in list_text
                assert "@onlynick · @onlynick" not in list_text

                # 6. adm_payment_detail shows Username and chat button (both with & without username).
                with patch.object(app, "edit_panel", _capture_panel):
                    asyncio.run(app.adm_payment_detail(_FakeCallback(999, f"adm_payment_detail:{p_user_id}:l:a:0")))
                detail_user_text, detail_user_markup = rendered[-1]
                assert "├ Username: @traffer\\_one" in detail_user_text
                btn_user = next(b for b in _all_buttons(detail_user_markup) if b.text == "◎ Перейти в чат")
                assert btn_user.url == "https://t.me/traffer_one"

                # Real utils.edit_panel fallback when Telegram throws BUTTON_USER_PRIVACY_RESTRICTED.
                real_bot_privacy = _FakeBot(reject_tg_user_url=True)
                with patch.object(app, "bot", real_bot_privacy):
                    asyncio.run(app.adm_payment_detail(_FakeCallback(999, f"adm_payment_detail:{p_no_user_id}:l:a:0")))
                assert len(real_bot_privacy.edited) == 1
                fb_btn = next(b for b in _all_buttons(real_bot_privacy.edited[0]["reply_markup"]) if b.text == "◎ Перейти в чат")
                assert fb_btn.callback_data == f"pay_chat:{p_no_user_id}:l:a:0"
                assert "├ Username: —" in real_bot_privacy.edited[0]["text"]

                # 7. Privacy fallback handler pay_chat (from detail and from notification) + pay_chat_ping.
                bot_chat = _FakeBot(reject_tg_user_url=True, reject_tg_user_mention=True)
                with patch.object(app, "bot", bot_chat):
                    asyncio.run(app.cb_pay_chat(_FakeCallback(999, f"pay_chat:{p_no_user_id}:l:a:0")))
                    assert len(bot_chat.edited) == 1
                    chat_buttons = _all_buttons(bot_chat.edited[0]["reply_markup"])
                    assert any(getattr(b, "copy_text", None) and b.copy_text.text == "5002" for b in chat_buttons)
                    assert any(b.callback_data == f"pay_chat_ping:{p_no_user_id}:l:a:0" for b in chat_buttons)
                    assert any(b.callback_data == f"adm_payment_detail:{p_no_user_id}:l:a:0" for b in chat_buttons)

                    # Notification entry sends a new helper message instead of overwriting the receipt notification.
                    asyncio.run(app.cb_pay_chat(_FakeCallback(999, f"pay_chat:{p_no_user_id}:n")))
                    assert len(bot_chat.sent) == 1
                    notif_buttons = _all_buttons(bot_chat.sent[0]["reply_markup"])
                    assert any(b.callback_data == f"adm_payment_detail:{p_no_user_id}" for b in notif_buttons)

                    # Pinging worker delivers direct message to worker with admin link.
                    ping_cb = _FakeCallback(999, f"pay_chat_ping:{p_no_user_id}:l:a:0", username="owner_adm")
                    asyncio.run(app.cb_pay_chat_ping(ping_cb))
                    assert len(bot_chat.sent) == 2
                    assert bot_chat.sent[1]["chat_id"] == 5002
                    assert "@owner\\_adm" in bot_chat.sent[1]["text"]
                    assert any(b.url == "https://t.me/owner_adm" for b in _all_buttons(bot_chat.sent[1]["reply_markup"]))
                    assert ping_cb.answers and ping_cb.answers[-1][1].get("show_alert") is True

                # If worker later sets a username, pay_chat immediately offers https://t.me/ link.
                with Session.begin() as s:
                    s.get(Worker, w_no_user_id).username = "appeared_later"
                bot_later = _FakeBot()
                with patch.object(app, "bot", bot_later):
                    asyncio.run(app.cb_pay_chat(_FakeCallback(999, f"pay_chat:{p_no_user_id}:n")))
                assert any(b.url == "https://t.me/appeared_later" for b in _all_buttons(bot_later.sent[0]["reply_markup"]))

                # Without privacy error, adm_payment_detail uses direct tg://user?id= button.
                assert p_only_uname_id > 0
                bot_open = _FakeBot(reject_tg_user_url=False)
                with patch.object(app, "bot", bot_open):
                    with Session.begin() as s:
                        s.get(Worker, w_no_user_id).username = None
                    asyncio.run(app.adm_payment_detail(_FakeCallback(999, f"adm_payment_detail:{p_no_user_id}:l:a:0")))
                direct_btn = next(b for b in _all_buttons(bot_open.edited[0]["reply_markup"]) if b.text == "◎ Перейти в чат")
                assert direct_btn.url == "tg://user?id=5002"
        finally:
            engine.dispose()

    print("OK: payment receipt username and chat button checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
