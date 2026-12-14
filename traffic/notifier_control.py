"""Persistent notifier settings and authenticated token encryption.

Only the second bot's token is stored here. The encryption key is derived from
the high-entropy main bot token (kept outside SQL). After rotating the main token,
an administrator must re-enter the notifier token; failures are fail-closed.
"""

from __future__ import annotations

import base64
import json
import re

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from sqlalchemy import select

from db import Setting

SETTING_KEY = "lead_notifier_control_v1"
TOKEN_RE = re.compile(r"[1-9][0-9]{4,19}:[A-Za-z0-9_-]{30,100}\Z")
DISABLED_TEXT = (
    "○ <b>Уведомления отключены администратором</b>\n\n"
    "Уведомления о заявках временно недоступны для всех трафферов. "
    "Самостоятельно включить их сейчас нельзя — дождись разрешения администратора.\n\n"
    "Заявки, статистика и учёт пересечений работают как обычно."
)


def redact_token_text(value: object) -> str:
    """HTTP errors can embed Bot API URLs; never persist their credentials."""
    return re.sub(
        r"[1-9][0-9]{4,19}:[A-Za-z0-9_-]{30,100}",
        "<bot-token-redacted>",
        str(value or ""),
    )[:500]


def token_cipher(main_token: str) -> Fernet:
    if not TOKEN_RE.fullmatch(main_token or ""):
        raise ValueError("Main bot secret is unavailable")
    key = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=None,
        info=b"admin-bot/notifier-token/v1",
    ).derive(main_token.encode())
    return Fernet(base64.urlsafe_b64encode(key))


def encrypt_token(token: str, main_token: str) -> str:
    if not TOKEN_RE.fullmatch(token or ""):
        raise ValueError("Invalid token format")
    return token_cipher(main_token).encrypt(token.encode()).decode()


def decrypt_token(ciphertext: str, main_token: str) -> str:
    try:
        token = token_cipher(main_token).decrypt(ciphertext.encode()).decode()
    except (InvalidToken, ValueError, UnicodeError):
        raise ValueError("Re-enter the notifier token in the admin panel") from None
    if not TOKEN_RE.fullmatch(token):
        raise ValueError("Re-enter the notifier token in the admin panel")
    return token


def read_control_tx(s, *, for_update: bool = False) -> dict:
    query = select(Setting).where(Setting.key == SETTING_KEY)
    if for_update:
        if s.get_bind().dialect.name == "sqlite":
            # SQLite ignores FOR UPDATE, and its legacy SELECT does not begin
            # a DBAPI transaction. Reserve the writer before reading a revision,
            # otherwise identity refresh could overwrite a newly saved token.
            connection = s.connection()
            if not connection.connection.driver_connection.in_transaction:
                connection.exec_driver_sql("BEGIN IMMEDIATE")
        query = query.with_for_update()
    row = s.scalar(query)
    if row is None:
        # Preserve the pre-control implementation until startup initializes the
        # setting. A fresh production installation is explicitly initialized off.
        return dict(
            revision=0, epoch=0, enabled=True, bot_id=0, username="", title="", token=""
        )
    try:
        data = json.loads(row.value)
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            raise ValueError("Invalid notifier settings")
        for key in ("revision", "epoch", "bot_id"):
            data[key] = max(0, int(data.get(key, 0)))
        for key in ("token", "username", "title"):
            if not isinstance(data.get(key), str):
                raise ValueError("Invalid notifier settings")
        return data
    except (ValueError, TypeError):
        # Corrupt configuration may not silently enable notifications.
        return dict(
            revision=0,
            epoch=0,
            enabled=False,
            bot_id=0,
            username="",
            title="",
            token="",
            damaged=True,
        )


def write_control_tx(s, control: dict) -> None:
    dialect_name = s.get_bind().dialect.name
    payload = json.dumps(control, ensure_ascii=True, separators=(",", ":"))
    if dialect_name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as pg_insert
        stmt = (
            pg_insert(Setting)
            .values(key=SETTING_KEY, value=payload)
            .on_conflict_do_update(
                index_elements=[Setting.key],
                set_={"value": payload},
            )
        )
        s.execute(stmt)
        return
    row = s.scalar(select(Setting).where(Setting.key == SETTING_KEY).with_for_update())
    if row is None:
        row = Setting(key=SETTING_KEY)
    row.value = payload
    s.add(row)


def public_control(control: dict) -> dict:
    return {key: value for key, value in control.items() if key != "token"}
