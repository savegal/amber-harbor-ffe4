"""Store Soft deliveries before the Telegram polling offset can advance."""
from __future__ import annotations

import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from functools import lru_cache

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from sqlalchemy import delete, select, update

from config import CFG
from db import HubForward, HubPhotoForward, HubPrivateUpdate, begin_sqlite_immediate, run_with_db_lock_retry, session

log = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def _cipher(bot_token: str) -> Fernet:
    if not bot_token:
        raise RuntimeError("A bot token is required to protect the Soft outbox")
    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
               info=b"proxima-hub/soft-outbox/v1").derive(bot_token.encode())
    return Fernet(base64.urlsafe_b64encode(key))


def store_forward(actor: int, update: dict | None) -> int:
    """A null payload is a section-switch barrier ordered with the updates."""
    update_id = update["update_id"] if update is not None else None
    with session() as s, s.begin():
        if update_id is not None:
            existing = s.scalar(select(HubForward.id).where(HubForward.update_id == update_id))
            if existing is not None:
                return existing
        ciphertext = _cipher(CFG.BOT_TOKEN).encrypt(json.dumps(update).encode()).decode() if update is not None else None
        row = HubForward(actor=actor, update_id=update_id, ciphertext=ciphertext,
                         expires_at=datetime.now(timezone.utc) + timedelta(minutes=5))
        s.add(row)
        s.flush()
        return row.id


def drop_forward(row_id: int) -> None:
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        row = s.get(HubForward, row_id)
        if row is not None:
            s.delete(row)


def load_forwards() -> list[tuple[int, int, dict | None, datetime]]:
    """Load old photo entries and current deliveries in order within each actor."""
    cipher = _cipher(CFG.BOT_TOKEN)
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        for photo in s.scalars(select(HubPhotoForward).order_by(HubPhotoForward.update_id)).all():
            existing = s.scalar(select(HubForward.id).where(HubForward.update_id == photo.update_id))
            if existing is None:
                s.add(HubForward(actor=photo.actor, update_id=photo.update_id,
                                 ciphertext=cipher.encrypt(photo.payload_json.encode()).decode(),
                                 expires_at=photo.expires_at))
            s.delete(photo)
        rows = s.scalars(select(HubForward).order_by(HubForward.id)).all()
        pending = []
        for row in rows:
            expires_at = row.expires_at.replace(tzinfo=timezone.utc)
            try:
                update = json.loads(cipher.decrypt(row.ciphertext.encode())) if row.ciphertext is not None else None
            except (InvalidToken, ValueError):
                if expires_at <= datetime.now(timezone.utc):
                    s.delete(row)
                else:
                    log.warning("Cannot decrypt Soft delivery %s; verify the bot token used for the outbox", row.id)
                continue
            pending.append((row.id, row.actor, update, expires_at))
        return pending



def store_private_update(bot_id: int, chat_id: int, payload: dict) -> None:
    with session() as db_session, db_session.begin():
        begin_sqlite_immediate(db_session)
        key = (bot_id, payload["update_id"])
        if db_session.get(HubPrivateUpdate, key) is not None:
            return
        ciphertext = _cipher(CFG.BOT_TOKEN).encrypt(json.dumps(payload).encode()).decode()
        db_session.add(HubPrivateUpdate(bot_id=bot_id, update_id=key[1], chat_id=chat_id, payload=ciphertext))


def recover_private_updates(bot_id: int) -> None:
    with session() as db_session, db_session.begin():
        begin_sqlite_immediate(db_session)
        db_session.execute(update(HubPrivateUpdate)
                           .where(HubPrivateUpdate.bot_id == bot_id, HubPrivateUpdate.status == "running")
                           .values(status="interrupted", payload=None))
        db_session.execute(delete(HubPrivateUpdate).where(
            HubPrivateUpdate.received_at < datetime.now(timezone.utc) - timedelta(days=7),
            HubPrivateUpdate.status == "done",
        ))


def claim_private_updates(bot_id: int, active: set[int], limit: int) -> list:
    with session() as db_session, db_session.begin():
        begin_sqlite_immediate(db_session)
        candidates = (
            select(HubPrivateUpdate.chat_id, HubPrivateUpdate.update_id)
            .where(HubPrivateUpdate.bot_id == bot_id, HubPrivateUpdate.status.in_(("pending", "interrupted")))
            .order_by(HubPrivateUpdate.update_id)
        )
        if active:
            candidates = candidates.where(HubPrivateUpdate.chat_id.not_in(active))
        from sqlalchemy import func
        heads = candidates.with_only_columns(
            HubPrivateUpdate.chat_id.label("chat_id"), func.min(HubPrivateUpdate.update_id).label("update_id")
        ).order_by(None).group_by(HubPrivateUpdate.chat_id).subquery()
        rows = db_session.scalars(select(HubPrivateUpdate).join(
            heads, (HubPrivateUpdate.chat_id == heads.c.chat_id) & (HubPrivateUpdate.update_id == heads.c.update_id),
        ).where(HubPrivateUpdate.bot_id == bot_id).order_by(HubPrivateUpdate.update_id).limit(limit)).all()
        claimed = []
        for row in rows:
            payload = None
            if row.status == "pending" and row.payload:
                try:
                    payload = json.loads(_cipher(CFG.BOT_TOKEN).decrypt(row.payload.encode()))
                except (InvalidToken, ValueError):
                    log.warning("Could not read pending Telegram update %s", row.update_id)
            claimed.append((row.chat_id, row.update_id, payload))
            row.status = "running"
        return claimed


def finish_private_update(bot_id: int, update_id: int) -> None:
    def acknowledge() -> None:
        with session() as db_session, db_session.begin():
            begin_sqlite_immediate(db_session)
            db_session.execute(update(HubPrivateUpdate).where(
                HubPrivateUpdate.bot_id == bot_id, HubPrivateUpdate.update_id == update_id,
            ).values(status="done", payload=None))

    # The handler has already run. Retry only the receipt write on contention.
    run_with_db_lock_retry(acknowledge)
