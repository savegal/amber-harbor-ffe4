"""Read-only product audit: reproduce open issues against an isolated database.

Exit 1 means an expected invariant is violated; production code is not changed.
"""
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main(database_url=None):
    results = []
    def record(key, actual, expected, detail=""):
        results.append(dict(id=key, passed=actual == expected, actual=actual,
                            expected=expected, detail=detail))
        print(f"{'PASS' if actual == expected else 'FAIL'} {key}: {actual!r}; expected {expected!r}", flush=True)

    with TemporaryDirectory(prefix='adminbot-audit-') as tmp:
        os.environ.update(DATABASE_URL=database_url or 'sqlite:///'+(Path(tmp)/'audit.db').as_posix(),
            APP_ENV='production' if database_url else 'development', BOT_TOKEN='123456789:'+'A'*35, ADMIN_IDS='999',
            NOTIFIER_BOT_TOKEN='', LEAD_NOTIFIER_BOT_TOKEN='', PYTHONUTF8='1')
        from sqlalchemy import select
        from sqlalchemy.orm import sessionmaker
        import db
        db.ensure_schema()
        import app
        import membership_service as member
        from billable_units_service import get_billable_summary, apply_subscriber_count_correction_tx
        from subscriber_stats import get_project_subscriber_stats
        from stats_service import _subscriber_global_snapshot
        from check_subscriber_review_regressions import START, _event, _offer_and_links
        Session = sessionmaker(bind=db.engine, expire_on_commit=False)
        app.session = db.session = Session
        with Session.begin() as s:
            worker = db.Worker(tg_id=555, display_name='Audit worker', is_approved=True)
            s.add(worker)
            s.flush()
            wid = int(worker.id)

        def offer(channel, suffix):
            return _offer_and_links(Session, channel=channel, basis='subscriber', workers=[wid], suffix=suffix)
        def event(channel, user, minute, old, new, link=''):
            return _event(Session, key=f'{channel}-{user}-{minute}-{old}-{new}', channel=channel,
                user=user, minute=minute, old=old, new=new, link=link)
        def stop(oid, minute=5):
            with Session.begin() as s:
                o=s.get(db.Offer, oid)
                o.is_open=False
                o.stop_at=START+timedelta(minutes=minute)
                return member.finalize_subscriber_offer_tx(s, o)

        # A ban of an already absent member confirms absence, without a new leave transition.
        oid, lids, urls = offer(-1008101, 'absent-event')
        event(-1008101, 1, 1, 'left', 'member', urls[0])
        event(-1008101, 1, 2, 'left', 'kicked')
        with Session() as s:
            provisional = get_billable_summary(s,wid,oid)['quantity']
        final=stop(oid)
        record('A1_known_absence_must_not_be_paid', final['quantity'], 0,
               f'Provisional={provisional}; final status={final["status"]}')

        # Eligibility is evaluated after acceptance; an intervening admin block changes past joins.
        oid, lids, urls = offer(-1008102, 'backlog')
        member.accept_membership_event(Session, event_key='backlog-accepted', channel_id=-1008102,
            affected_user_tg_id=2, actor_tg_id=2, event_at=START+timedelta(minutes=1),
            old_status='left', new_status='member', invite_link=urls[0], invite_creates_join_request=False)
        with Session.begin() as s:
            s.get(db.Worker,wid).is_blocked=True
        member.process_pending_membership_events(Session, force=True)
        with Session() as s:
            count=get_billable_summary(s,wid,oid)['quantity']
        record('A2_accepted_join_survives_later_worker_block', count, 1)
        with Session.begin() as s:
            s.get(db.Worker,wid).is_blocked=False

        oid, lids, urls = offer(-1008103, 'rate-ui')
        for uid in (3,4): event(-1008103,uid,1,'left','member',urls[0])
        stop(oid)
        with Session.begin() as s:
            s.add(db.OfferWorkerRateOverride(offer_id=oid,worker_id=wid,rate_uah=1500))
        with Session() as s:
            effective=get_billable_summary(s,wid,oid)['amount_cents']
            rows=app._subscriber_correction_link_rows_tx(s,oid,wid)[3]
            displayed=sum(r['accepted_amount_cents'] for r in rows)
        view=app._render_offer_links_admin(None,oid,wid)
        record('A3_link_correction_screen_uses_effective_rate', displayed, effective,
               view['text'])
        record('A3b_link_card_uses_effective_rate',
               f"*{app._fmt_money_cents(effective)} руб.*" in view['text'], True)

        # A second use of an idempotency key with a different financial input is not the same operation.
        oid,lids,urls=offer(-1008104,'idem')
        for uid in (5,6): event(-1008104,uid,1,'left','member',urls[0])
        stop(oid)
        params=dict(operation_key='audit-rate-key',offer_id=oid,worker_id=wid,
            worker_offer_link_id=lids[0],accepted_count=1,reason_code='bad_audience',
            comment='checked',admin_tg_id=999)
        with Session.begin() as s:
            apply_subscriber_count_correction_tx(s,**params,rate_cents=1000)
        outcome='accepted_as_duplicate'
        try:
            with Session.begin() as s:
                apply_subscriber_count_correction_tx(s,**params,rate_cents=2000)
        except Exception as exc:
            outcome=str(getattr(exc,'code',type(exc).__name__))
        record('A4_correction_key_covers_rate',outcome,'operation_key_conflict')

        # A zero result still has a requested rate; it cannot be reconstructed
        # by dividing the saved amount by the saved count.
        zero_params = dict(params, operation_key='audit-zero-rate', accepted_count=0)
        with Session.begin() as s:
            apply_subscriber_count_correction_tx(s, **zero_params, rate_cents=1000)
        outcome = 'accepted_as_duplicate'
        try:
            with Session.begin() as s:
                apply_subscriber_count_correction_tx(s, **zero_params, rate_cents=2000)
        except Exception as exc:
            outcome = str(getattr(exc, 'code', type(exc).__name__))
        record('A4b_zero_correction_key_covers_rate', outcome, 'operation_key_conflict')
        with Session.begin() as s:
            _, repeated, duplicate = apply_subscriber_count_correction_tx(
                s, **zero_params, rate_cents=1000)
        record('A4c_identical_retry_returns_committed_result',
               (duplicate, repeated.accepted_count, repeated.accepted_amount_cents), (True, 0, 0))

        with Session.begin() as s:
            apply_subscriber_count_correction_tx(s, **dict(params, operation_key='audit-restore-one'), rate_cents=1000)
            s.add(db.OfferWorkerRateOverride(offer_id=oid, worker_id=wid, rate_uah=0))
        with Session() as s:
            rows = app._subscriber_correction_link_rows_tx(s, oid, wid)[3]
            finance = get_billable_summary(s, wid, oid)
        record('A3c_zero_override_after_correction',
               (sum(r['accepted_count'] for r in rows), sum(r['accepted_amount_cents'] for r in rows), finance['amount_cents']),
               (1, 0, 0))

        if database_url:
            from concurrent.futures import ThreadPoolExecutor
            concurrent_params = dict(params, operation_key='audit-concurrent-correction')
            def repeat_correction(_):
                with Session.begin() as s:
                    return apply_subscriber_count_correction_tx(s, **concurrent_params)[2]
            with ThreadPoolExecutor(max_workers=2) as pool:
                duplicates = sorted(pool.map(repeat_correction, range(2)))
            record('A4d_concurrent_retry_applies_once', duplicates, [False, True])

        # The source form can remain open while the person's current episode changes.
        oid,lids,urls=offer(-1008105,'stale-source')
        event(-1008105,7,1,'left','member')
        with Session() as s:
            episode=s.scalar(select(db.MembershipEpisode).where(db.MembershipEpisode.offer_id==oid))
            old_episode_id=episode.id
        event(-1008105,7,2,'member','left')
        event(-1008105,7,3,'left','member')
        with Session() as s:
            participation=s.scalar(select(db.SubscriberParticipation).where(db.SubscriberParticipation.offer_id==oid))
            current_episode_id=participation.current_episode_id
        outcome='accepted_stale_episode'
        try:
            member.confirm_subscriber_source(Session,offer_id=oid,user_tg_id=7,
                membership_episode_id=old_episode_id,worker_offer_link_id=lids[0],
                decided_by_tg_id=999,comment='source selected before the return')
        except ValueError:
            outcome='rejected_stale_episode'
        record('A5_source_confirmation_rechecks_current_episode',outcome,'rejected_stale_episode',
               f'historical episode={old_episode_id}, current={current_episode_id}')

        oid,lids,urls=offer(-1008106,'unknown-exit')
        event(-1008106,8,1,'left','member',urls[0])
        event(-1008106,8,60,'left','member',urls[0])
        with Session() as s:
            aggregate=_subscriber_global_snapshot(s,start_utc=START+timedelta(minutes=59),
                end_utc=START+timedelta(minutes=61),excluded_worker_ids=set())
            observed=aggregate['leaves_by_offer'].get(oid,0)
        record('A6_no_invented_timestamp_for_missing_exit',observed,0,
               'Only two join events were delivered. The missing exit could be before this reporting window.')
        from stats_service import _subscriber_worker_period_snapshots
        window = {'audit': (START+timedelta(minutes=59), START+timedelta(minutes=61))}
        with Session() as s:
            worker_stats = _subscriber_worker_period_snapshots(s, wid, window)
        record('A6b_worker_stats_no_invented_exit', worker_stats['audit']['subscriber_leave_count'], 0)
        event(-1008106,8,60.5,'member','left')
        with Session() as s:
            worker_stats = _subscriber_worker_period_snapshots(s, wid, window)
        record('A6c_worker_stats_count_observed_exit', worker_stats['audit']['subscriber_leave_count'], 1)

        # The main handler falls back to bot_id=0 when getMe temporarily fails.
        # Telegram can redeliver an unacknowledged update after a process restart.
        oid,lids,urls=offer(-1008107,'bot-identity')
        for bot_id in (0,123456789):
            member.ingest_membership_event(Session,bot_id=bot_id,update_id=777,
                channel_id=-1008107,affected_user_tg_id=9,actor_tg_id=9,
                event_at=START+timedelta(minutes=1),old_status='left',new_status='member',
                invite_link=urls[0],invite_creates_join_request=False)
        with Session() as s:
            counted=get_project_subscriber_stats(s,oid)['join_events']
        record('A7_bot_identity_stable_across_retry',counted,1,
               'One Telegram update was delivered with the fallback ID, then with the resolved ID.')

        # Worker and offer objects returned from async handlers are detached.
        rate_offer_id, _, _ = offer(-1008108, 'detached-rate')
        with Session.begin() as s:
            s.add(db.WorkerUnitRate(worker_id=wid, billing_basis='subscriber', rate_cents=1234))
        with Session() as s:
            detached_worker = s.get(db.Worker, wid)
            detached_offer = s.get(db.Offer, rate_offer_id)
            personal_rate = s.scalar(select(db.WorkerUnitRate.rate_cents).where(
                db.WorkerUnitRate.worker_id == wid,
                db.WorkerUnitRate.billing_basis == 'subscriber',
            ))
        record('A8_detached_worker_uses_personal_subscriber_rate',
               app._worker_offer_rate_cents(detached_worker, detached_offer,
                                            subscriber_rate_cents=personal_rate), 1234)
        record('A8b_explicit_zero_rate_is_not_base_rate',
               app._worker_offer_rate_cents(detached_worker, detached_offer,
                                            subscriber_rate_cents=0), 0)
        record('A8c_missing_personal_rate_uses_offer_rate',
               app._worker_offer_rate_cents(detached_worker, detached_offer,
                                            subscriber_rate_cents=None), int(detached_offer.price_uah))
        with Session() as s:
            attached_offer = s.get(db.Offer, rate_offer_id)
            record('A8d_attached_offer_supplies_rate_for_detached_worker',
                   app._worker_offer_rate_cents(detached_worker, attached_offer), 1234)

        class WrappedDatabaseError(Exception):
            def __init__(self, original):
                self.orig = original

        class PgError(Exception):
            def __init__(self, sqlstate):
                self.sqlstate = sqlstate

        record('A9_postgres_retry_only_for_transient_sqlstates',
               tuple(app._is_retryable_db_lock_error(WrappedDatabaseError(PgError(code)))
                     for code in ('40P01', '40001', '55P03', '23505')),
               (True, True, True, False))
        record('A9b_sqlite_locked_retry',
               app._is_retryable_db_lock_error(WrappedDatabaseError('database is locked')),
               True)
        db.engine.dispose()
    suffix='.postgresql' if database_url else ''
    output=ROOT/'.runtime'/f'audit-final-edge-cases{suffix}.json'
    output.parent.mkdir(parents=True,exist_ok=True)
    output.write_text(json.dumps(results,ensure_ascii=False,indent=2),encoding='utf-8')
    print(f'Open invariant failures: {sum(not r["passed"] for r in results)} / {len(results)}',flush=True)
    return int(any(not r['passed'] for r in results))


def run():
    admin_url=os.environ.get('AUDIT_POSTGRES_ADMIN_URL','')
    if not admin_url:
        return main()
    import psycopg
    from psycopg import sql
    from sqlalchemy.engine import make_url
    from uuid import uuid4
    parsed=make_url(admin_url)
    if parsed.get_backend_name()!='postgresql':
        raise ValueError('A PostgreSQL test administrator URL is required')
    name='adminbot_audit_'+uuid4().hex[:16]
    admin_dsn=parsed.set(drivername='postgresql').render_as_string(hide_password=False)
    with psycopg.connect(admin_dsn,autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
    try:
        return main(parsed.set(drivername='postgresql+psycopg',database=name).render_as_string(hide_password=False))
    finally:
        with psycopg.connect(admin_dsn,autocommit=True) as conn:
            conn.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))


if __name__=='__main__':
    raise SystemExit(run())
