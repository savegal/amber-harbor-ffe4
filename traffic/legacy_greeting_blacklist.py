"""One-time import of the old bot's greeting blacklist text list.

ID rows are exact-ID rules. A username beside an ID is only display metadata;
the separate username list creates username-wide rules.
In Proxima Hub, the embedded lists are empty by default so clean startup seeds
no historical blacklist rows.
"""

from __future__ import annotations

import re

from sqlalchemy import func, or_, select, update

from db import (
    ChannelAdminPerson, GreetingBlacklistId, GreetingBlacklistUsername,
    GreetingEvent, Setting, session,
)


ID_TEXT = ""
USERNAME_TEXT = ""
ADDITIONAL_ID_TEXT = ""

MARKER_KEY = "legacy_greeting_blacklist_20260924_v1"
ADDITIONAL_MARKER_KEY = "legacy_greeting_blacklist_proxima_v1"
_USERNAME = re.compile(r"[A-Za-z0-9_]{1,32}\Z")
_MAX_USER_ID = (1 << 52) - 1


def _load_snapshot() -> tuple[list[tuple[int, str]], list[str]]:
    id_rows: list[tuple[int, str]] = []
    names = [name.lower() for name in USERNAME_TEXT.split()]
    for line in ID_TEXT.strip().splitlines():
        if not line.strip():
            continue
        parts = line.split()
        if len(parts) not in (1, 2):
            raise ValueError("Invalid historical blacklist ID entry")
        raw_id = parts[0]
        username = parts[1].lower() if len(parts) == 2 else ""
        if not raw_id.isascii() or not raw_id.isdecimal():
            raise ValueError("Invalid historical blacklist Telegram ID")
        user_id = int(raw_id)
        if not 0 < user_id <= _MAX_USER_ID:
            raise ValueError("Invalid historical blacklist Telegram ID")
        if username and not _USERNAME.fullmatch(username):
            raise ValueError("Invalid historical blacklist username")
        id_rows.append((user_id, username))

    ids = [user_id for user_id, _ in id_rows]
    if (len(ids) != len(set(ids))
            or len(names) != len(set(names))
            or any(not _USERNAME.fullmatch(name) for name in names)):
        raise ValueError("Historical blacklist snapshot is invalid")
    return id_rows, names


def import_once() -> tuple[int, int]:
    """Merge rules without changing confirmed admin status or newer names."""
    id_rows, names = _load_snapshot()
    if not id_rows and not names:
        return 0, 0
    ids = [user_id for user_id, _ in id_rows]
    with session() as s, s.begin():
        marker = s.scalar(select(Setting).where(Setting.key == MARKER_KEY).with_for_update())
        if marker is not None:
            return 0, 0

        confirmed_admins = {
            int(person.user_tg_id): person
            for person in (
                s.scalars(
                    select(ChannelAdminPerson).where(
                        ChannelAdminPerson.user_tg_id.in_(ids),
                        ChannelAdminPerson.confirmed_admin_ever.is_(True),
                    )
                )
                if ids
                else ()
            )
        }
        added_ids = added_names = 0
        for user_id, username in id_rows:
            person = confirmed_admins.get(user_id)
            is_admin = person is not None
            if person is not None and username and not person.username:
                person.username = username

            rule = s.get(GreetingBlacklistId, user_id)
            if rule is None:
                s.add(GreetingBlacklistId(
                    user_tg_id=user_id, username=username or None,
                    source="channel_admin" if is_admin else "legacy_import",
                ))
                added_ids += 1
            else:
                if is_admin:
                    rule.source = "channel_admin"
                elif rule.source == "username_match":
                    # The exact ID remains blocked if a username rule is removed.
                    rule.source = "legacy_import"
                if username and not rule.username:
                    rule.username = username

        for username in names:
            if s.get(GreetingBlacklistUsername, username) is None:
                s.add(GreetingBlacklistUsername(username=username))
                added_names += 1

        event_filters = []
        if ids:
            event_filters.append(GreetingEvent.user_tg_id.in_(ids))
        if names:
            event_filters.append(func.lower(GreetingEvent.username).in_(names))
        if event_filters:
            s.execute(update(GreetingEvent).where(
                GreetingEvent.status.in_(("pending", "reserved")),
                or_(*event_filters),
            ).values(status="skipped_blacklist"))
        s.add(Setting(key=MARKER_KEY, value=f"{len(ids)} IDs, {len(names)} usernames"))
        return added_ids, added_names


def _load_additional_ids() -> list[int]:
    ids: list[int] = []
    for raw_id in ADDITIONAL_ID_TEXT.split():
        if not raw_id.isascii() or not raw_id.isdecimal():
            raise ValueError("Invalid additional historical blacklist Telegram ID")
        user_id = int(raw_id)
        if not 0 < user_id <= _MAX_USER_ID:
            raise ValueError("Invalid additional historical blacklist Telegram ID")
        ids.append(user_id)
    if len(ids) != len(set(ids)):
        raise ValueError("Additional historical blacklist contains duplicate IDs")
    return ids


def import_additional_ids_once() -> int:
    """Import the second old-bot list even if the first import already ran."""
    ids = _load_additional_ids()
    if not ids:
        return 0
    with session() as s, s.begin():
        marker = s.scalar(select(Setting).where(Setting.key == ADDITIONAL_MARKER_KEY).with_for_update())
        if marker is not None:
            return 0

        existing: dict[int, GreetingBlacklistId] = {}
        admin_ids: set[int] = set()
        # Keep parameter counts safe on SQLite as well as PostgreSQL.
        for start in range(0, len(ids), 500):
            batch = ids[start:start + 500]
            existing.update({int(row.user_tg_id): row for row in s.scalars(
                select(GreetingBlacklistId).where(GreetingBlacklistId.user_tg_id.in_(batch))
            )})
            admin_ids.update(int(user_id) for user_id in s.scalars(
                select(ChannelAdminPerson.user_tg_id).where(
                    ChannelAdminPerson.user_tg_id.in_(batch),
                    ChannelAdminPerson.confirmed_admin_ever.is_(True),
                )
            ))

        added = 0
        for user_id in ids:
            rule = existing.get(user_id)
            if rule is None:
                s.add(GreetingBlacklistId(
                    user_tg_id=user_id,
                    source="channel_admin" if user_id in admin_ids else "legacy_import",
                ))
                added += 1
            elif user_id in admin_ids:
                rule.source = "channel_admin"
            elif rule.source == "username_match":
                rule.source = "legacy_import"

        for start in range(0, len(ids), 500):
            s.execute(update(GreetingEvent).where(
                GreetingEvent.user_tg_id.in_(ids[start:start + 500]),
                GreetingEvent.status.in_(("pending", "reserved")),
            ).values(status="skipped_blacklist"))
        s.add(Setting(key=ADDITIONAL_MARKER_KEY, value=str(len(ids))))
        return added
