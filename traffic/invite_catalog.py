"""Exact invite identity and observations shared by request intake and lookup."""

from dataclasses import dataclass
from datetime import datetime, timezone
import re
from urllib.parse import parse_qs, unquote, urlsplit

from sqlalchemy import func, or_, select, union_all
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from db import JoinRequestFact, LeadIngestEvent, ObservedInviteLink, Offer, Worker, WorkerOfferLink


_CODE = re.compile(r"[A-Za-z0-9_-]{3,255}\Z")
_HOSTS = {"t.me", "telegram.me", "telegram.dog"}


@dataclass(frozen=True)
class InviteQuery:
    kind: str  # invite, masked, public, invalid
    code: str = ""


def parse_invite(value: object, *, allow_code: bool = True) -> InviteQuery:
    """Parse one Telegram invite without treating arbitrary URLs as codes.

    Percent encoding is decoded once. Invite codes retain their exact case.
    A Telegram-masked code is deliberately never a catalog identity.
    """
    raw = str(value or "").strip()
    if not raw or len(raw) > 2048:
        return InviteQuery("invalid")
    if "…" in raw or "..." in raw:
        return InviteQuery("masked")
    if allow_code and _CODE.fullmatch(raw):
        return InviteQuery("invite", raw)
    if raw.startswith("@"):
        return InviteQuery("public")
    if re.match(r"(?i)^(?:t\.me|telegram\.me|telegram\.dog)/", raw):
        raw = "https://" + raw
    try:
        url = urlsplit(raw)
        if url.username or url.password or url.port or url.fragment:
            return InviteQuery("invalid")
        scheme = url.scheme.lower()
        host = (url.hostname or "").lower()
        if scheme == "tg" and host == "join" and url.path in ("", "/"):
            params = parse_qs(url.query, keep_blank_values=True)
            if set(params) != {"invite"} or len(params["invite"]) != 1:
                return InviteQuery("invalid")
            code = params["invite"][0]
        elif scheme in ("http", "https") and host in _HOSTS and not url.query:
            path = unquote(url.path, errors="strict")
            if path.endswith("/"):
                path = path[:-1]
            match = re.fullmatch(r"/(?:\+|joinchat/)([A-Za-z0-9_-]{3,255})", path, flags=re.IGNORECASE)
            if match:
                code = match.group(1)
            elif re.fullmatch(r"/[A-Za-z][A-Za-z0-9_]{4,31}", path):
                return InviteQuery("public")
            else:
                return InviteQuery("invalid")
        else:
            return InviteQuery("invalid")
    except (ValueError, UnicodeError):
        return InviteQuery("invalid")
    if not _CODE.fullmatch(code) or "%" in code:
        return InviteQuery("invalid")
    return InviteQuery("invite", code)


def _aware(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _optional_utc_datetime(value: object) -> datetime | None:
    """Accept aiogram datetimes and raw Bot API Unix timestamps."""
    if isinstance(value, datetime):
        return _aware(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    return None


def observe_join_request_link_tx(
    s,
    *,
    channel_id: int,
    invite_link: str,
    observed_at: datetime,
    metadata: dict | None = None,
) -> ObservedInviteLink | None:
    """Store a full link in the request transaction, even without an offer.

    This never assigns a worker from user-supplied text. WorkerOfferLink uses
    are resolved by the read-only lookup against the same channel and code.
    """
    parsed = parse_invite(invite_link, allow_code=False)
    if parsed.kind != "invite":
        return None
    metadata = metadata or {}
    observed_at = _aware(observed_at)
    row = s.scalar(
        select(ObservedInviteLink)
        .where(ObservedInviteLink.channel_id == int(channel_id))
        .where(ObservedInviteLink.invite_code == parsed.code)
        .order_by(ObservedInviteLink.id.asc())
        .limit(1)
    )
    if row is None:
        values = dict(
            channel_id=int(channel_id), invite_link=str(invite_link).strip(),
            invite_code=parsed.code, first_seen_at=observed_at,
            last_seen_at=observed_at,
        )
        insert = pg_insert if s.get_bind().dialect.name == "postgresql" else sqlite_insert
        s.execute(insert(ObservedInviteLink).values(**values).on_conflict_do_nothing(
            index_elements=["channel_id", "invite_link"]
        ))
        row = s.scalar(select(ObservedInviteLink).where(
            ObservedInviteLink.channel_id == int(channel_id),
            ObservedInviteLink.invite_link == str(invite_link).strip(),
        ).limit(1))
    if row is None:
        raise RuntimeError("Observed invite link was not persisted")
    is_latest_observation = observed_at >= _aware(row.last_seen_at)
    row.first_seen_at = min(_aware(row.first_seen_at), observed_at)
    row.last_seen_at = max(_aware(row.last_seen_at), observed_at)
    incoming_creator_id = metadata.get("creator_tg_id")
    creator_conflict = (
        row.creator_tg_id is not None
        and incoming_creator_id is not None
        and int(row.creator_tg_id) != int(incoming_creator_id)
    )
    for column, key in (
        ("channel_title", "channel_title"),
        ("link_name", "link_name"),
        ("creator_username", "creator_username"),
        ("creator_name", "creator_name"),
    ):
        if creator_conflict and column in ("creator_username", "creator_name"):
            continue
        value = str(metadata.get(key) or "").strip()
        if value and (is_latest_observation or not getattr(row, column)):
            setattr(row, column, value[:255 if column == "channel_title" else 128])
    if incoming_creator_id is not None and row.creator_tg_id is None:
        row.creator_tg_id = int(incoming_creator_id)
    for column in ("creator_is_bot", "creates_join_request", "link_created_at", "link_expires_at"):
        if creator_conflict and column == "creator_is_bot":
            continue
        value = metadata.get(column)
        if column in ("link_created_at", "link_expires_at"):
            value = _optional_utc_datetime(value)
        if value is not None and (is_latest_observation or getattr(row, column) is None):
            setattr(row, column, value)
    state_at = row.link_state_observed_at
    if metadata.get("is_revoked") is not None and (state_at is None or observed_at >= _aware(state_at)):
        row.is_revoked = bool(metadata["is_revoked"])
        row.link_state_observed_at = observed_at
    s.add(row)
    return row


def _url_variants(code: str) -> list[str]:
    urls = [
        f"{scheme}://{host}/{path}{code}"
        for scheme in ("http", "https")
        for host in sorted(_HOSTS)
        for path in ("+", "joinchat/")
    ]
    urls.extend(
        f"{host}/{path}{code}"
        for host in sorted(_HOSTS)
        for path in ("+", "joinchat/")
    )
    return urls + [f"tg://join?invite={code}"]


def lookup_invite_rows_tx(s, query: str):
    """Return every project use and one catalog group per physical link."""
    parsed = parse_invite(query)
    if parsed.kind != "invite":
        return [], []
    code = parsed.code
    variants = _url_variants(code) + [str(query).strip()]
    suffix = "%" + code.replace("_", "\\_")
    worker_rows = s.execute(
        select(WorkerOfferLink, Worker, Offer)
        .join(Worker, Worker.id == WorkerOfferLink.worker_id)
        .join(Offer, Offer.id == WorkerOfferLink.offer_id)
        .where(or_(WorkerOfferLink.invite_code == code,
                   WorkerOfferLink.invite_link.in_(variants),
                   WorkerOfferLink.invite_link.like(suffix, escape="\\")))
        .order_by(Offer.is_open.desc(), Offer.id.desc(), WorkerOfferLink.id.asc())
    ).all()
    worker_rows = [row for row in worker_rows if (
        parse_invite(row[0].invite_link, allow_code=False).code == code
    )]
    observed_rows = s.scalars(
        select(ObservedInviteLink)
        .where(or_(ObservedInviteLink.invite_code == code,
                   ObservedInviteLink.invite_link.in_(variants)))
        .order_by(ObservedInviteLink.last_seen_at.desc(), ObservedInviteLink.id.desc())
    ).all()
    groups: dict[tuple[int, str], list[ObservedInviteLink]] = {}
    for row in observed_rows:
        if parse_invite(row.invite_link, allow_code=False).code == code:
            groups.setdefault((int(row.channel_id), code), []).append(row)
    # Older durable requests predate catalog intake. They remain searchable
    # without mutating the database during a lookup.
    for model in (LeadIngestEvent, JoinRequestFact):
        past_links = s.execute(
            select(model.source_channel_id, model.invite_link,
                   func.min(model.event_at), func.max(model.event_at))
            .where(or_(model.invite_code == code, model.invite_link.in_(variants)))
            .group_by(model.source_channel_id, model.invite_link)
        ).all()
        for channel_id, url, first_at, last_at in past_links:
            if parse_invite(url, allow_code=False).code != code:
                continue
            key = (int(channel_id), code)
            if key not in groups:
                groups[key] = [ObservedInviteLink(
                    channel_id=int(channel_id), invite_link=str(url),
                    invite_code=code, first_seen_at=first_at, last_seen_at=last_at,
                )]
    return worker_rows, list(groups.values())


def request_counts_tx(s, *, channel_id: int, code: str, known_urls: list[str]):
    """Count the retained request history once, including archived inbox rows."""
    clauses = [model.invite_code == code for model in (LeadIngestEvent, JoinRequestFact)]
    urls = [url for url in dict.fromkeys(_url_variants(code) + known_urls) if url]
    if urls:
        clauses = [
            or_(model.invite_code == code, model.invite_link.in_(urls))
            for model in (LeadIngestEvent, JoinRequestFact)
        ]
    rows = union_all(
        select(LeadIngestEvent.ingest_key.label("key"), LeadIngestEvent.user_tg_id.label("user_id"), LeadIngestEvent.event_at.label("at"))
        .where(LeadIngestEvent.source_channel_id == int(channel_id), clauses[0]),
        select(JoinRequestFact.ingest_key.label("key"), JoinRequestFact.user_tg_id.label("user_id"), JoinRequestFact.event_at.label("at"))
        .where(JoinRequestFact.source_channel_id == int(channel_id), clauses[1]),
    ).subquery()
    return s.execute(select(
        func.count(func.distinct(rows.c.key)),
        func.count(func.distinct(rows.c.user_id)),
        func.min(rows.c.at),
        func.max(rows.c.at),
    )).one()
