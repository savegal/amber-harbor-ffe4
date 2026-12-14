"""Keep request analytics independent of delivery-queue retention."""
from sqlalchemy import select, union
from db import JoinRequestFact, LeadIngestEvent

FACT_FIELDS = ("ingest_key", "source_channel_id", "user_tg_id", "invite_link", "invite_code", "event_at")


def request_facts():
    # UNION also protects against a read during archival: the same fact can
    # never contribute twice, even if both representations are present.
    return union(*[
        select(*(getattr(model, name) for name in FACT_FIELDS))
        for model in (LeadIngestEvent, JoinRequestFact)
    ]).subquery("request_facts")


def archive_request_events_tx(s, event_ids):
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
    insert = pg_insert if s.get_bind().dialect.name == "postgresql" else sqlite_insert
    names = ("source_event_id",) + FACT_FIELDS
    stmt = insert(JoinRequestFact).from_select(names, select(
        LeadIngestEvent.id, *(getattr(LeadIngestEvent, name) for name in FACT_FIELDS)
    ).where(LeadIngestEvent.id.in_(event_ids)))
    s.execute(stmt.on_conflict_do_nothing(index_elements=["ingest_key"]))
