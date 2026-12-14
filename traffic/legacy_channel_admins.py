"""One-time import of human administrator IDs supplied from the old bot.

The old export did not include channel IDs or role history. Import only the
person identity and a permanent ID exclusion; never invent a current role.
In Proxima Hub, the copied snapshot is empty by default so clean startup seeds
no historical administrators.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import delete, select, update

from db import (
    AudienceAccount, ChannelAdminPerson, GreetingBlacklistId, GreetingEvent,
    Setting, session,
)


SNAPSHOT_AT = datetime(2026, 9, 24, 18, 2, tzinfo=timezone.utc)
MARKER_KEY = "legacy_channel_admins_20260924_v1"

# (Telegram ID, display name, username). Empty in Proxima Hub baseline.
HISTORICAL_ADMINS: tuple[tuple[int, str, str], ...] = ()


def import_once() -> int:
    """Seed old human IDs before polling; preserve fresher local identities.

    Returns 0 immediately when no historical snapshot is configured.
    """
    if not HISTORICAL_ADMINS:
        return 0
    ids = [user_id for user_id, _, _ in HISTORICAL_ADMINS]
    if len(ids) != len(set(ids)):
        raise ValueError("Historical administrator snapshot contains duplicate IDs")

    with session() as s, s.begin():
        marker = s.scalar(select(Setting).where(Setting.key == MARKER_KEY).with_for_update())
        if marker is not None:
            return 0

        added = 0
        for user_id, display_name, username in HISTORICAL_ADMINS:
            person = s.get(ChannelAdminPerson, user_id)
            if person is None:
                person = ChannelAdminPerson(
                    user_tg_id=user_id, username=username, display_name=display_name,
                    is_bot=False, confirmed_admin_ever=True,
                    first_seen_at=SNAPSHOT_AT, last_seen_at=SNAPSHOT_AT,
                )
                s.add(person)
                added += 1
            else:
                person.confirmed_admin_ever = True
                if person.is_bot is None:
                    person.is_bot = False
                if not person.username:
                    person.username = username
                if not person.display_name:
                    person.display_name = display_name

            rule = s.get(GreetingBlacklistId, user_id)
            if rule is None:
                s.add(GreetingBlacklistId(
                    user_tg_id=user_id, username=username or None,
                    display_name=display_name, source="channel_admin",
                ))
            else:
                rule.source = "channel_admin"
                if not rule.username:
                    rule.username = username or None
                if not rule.display_name:
                    rule.display_name = display_name

        s.execute(delete(AudienceAccount).where(AudienceAccount.user_tg_id.in_(ids)))
        s.execute(update(GreetingEvent).where(
            GreetingEvent.user_tg_id.in_(ids),
            GreetingEvent.status.in_(("pending", "reserved")),
        ).values(status="skipped_admin"))
        s.add(Setting(key=MARKER_KEY, value=str(len(ids))))
        return added
