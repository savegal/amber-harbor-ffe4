"""Regression checks for the global transition-automation administrator switch."""

from __future__ import annotations

import asyncio
import inspect
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import features_ext
import transition_runtime as runtime
from db import (
    Base,
    Offer,
    Setting,
    TransitionChannel,
    TransitionJob,
    TransitionLinkHistory,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)
from keyboards import kb_profile_edit
from transition_posts import link_fingerprint, snapshot_json


OLD_LINK = "https://t.me/+admin-switch-old-link"


def _callbacks(markup) -> set[str]:
    return {
        str(button.callback_data or "")
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    }


def main() -> int:
    existing_profile = kb_profile_edit(
        has_usdt=True,
        has_transition=True,
        transition_available=False,
    )
    assert "transition:menu:profile" in _callbacks(existing_profile)
    assert "profile:edit_usdt" in _callbacks(existing_profile)
    empty_profile = kb_profile_edit(has_transition=False, transition_available=False)
    assert all(not callback.startswith("transition:menu") for callback in _callbacks(empty_profile))
    disabled_menu = _callbacks(app._transition_menu_markup(
        {"id": 1, "version": 2, "post_url": "https://t.me/test/1"},
        automation_enabled=False,
    ))
    assert "transition:unlink:1:2" in disabled_menu
    assert not any(callback.startswith("transition:toggle:") for callback in disabled_menu)
    assert not any(callback.startswith("transition:check:") for callback in disabled_menu)

    profile_source = inspect.getsource(features_ext.cb_profile_menu)
    assert "transition_available = automation_enabled()" in profile_source
    assert "if transition_available" in profile_source
    assert "transition_available=transition_available" in profile_source
    assert "_transition_worker_feature_allowed" in inspect.getsource(app.transition_bind_start)
    assert "_transition_automation_enabled" in inspect.getsource(
        app._track_transition_channel_post
    )
    settings_source = inspect.getsource(app._show_adm_settings)
    assert "transition_automation_enabled" in settings_source
    assert "существующие можно просмотреть и отвязать" in settings_source
    toggle_source = inspect.getsource(
        app.cb_adm_settings_transition_automation_toggle
    )
    assert "telegram_mutation_gate.run" in toggle_source
    assert "_schedule_worker_notification_delivery" in toggle_source

    with TemporaryDirectory(prefix="transition_admin_switch_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'switch.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = runtime.session
        original_spool_dir = runtime.TRANSITION_POST_SPOOL_DIR
        original_admin_ids = list(runtime.CFG.ADMIN_IDS)
        try:
            runtime.session = lambda: Session()
            runtime.TRANSITION_POST_SPOOL_DIR = Path(temp_dir) / "inbox"
            # An administrator must have the same transition-channel
            # capabilities as an ordinary approved worker.
            runtime.CFG.ADMIN_IDS = [991001]
            snapshot = {
                "kind": "text",
                "text": OLD_LINK,
                "entities": [],
                "reply_markup": None,
            }
            with Session.begin() as s:
                worker = Worker(
                    tg_id=991001,
                    username="admin_switch_worker",
                    display_name="Admin switch worker",
                    is_approved=True,
                    is_blocked=False,
                )
                offer = Offer(
                    title="Admin switch offer",
                    channel_id=-100991001,
                    price_uah=50_00,
                    description="",
                    is_open=True,
                )
                s.add_all([worker, offer])
                s.flush()
                worker_id = int(worker.id)
                offer_id = int(offer.id)
                link = WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    invite_link=OLD_LINK,
                    invite_code="admin-switch-old-link",
                    link_name="Switch 1",
                    is_active=True,
                )
                s.add(link)
                s.flush()
                s.add(TransitionLinkHistory(
                    worker_id=worker_id,
                    source_offer_id=offer_id,
                    source_worker_offer_link_id=int(link.id),
                    invite_link=OLD_LINK,
                    link_fingerprint=link_fingerprint(OLD_LINK),
                ))
                transition = TransitionChannel(
                    worker_id=worker_id,
                    channel_id=-100991099,
                    channel_title="Switch bridge",
                    message_id=77,
                    message_kind="text",
                    snapshot_json=snapshot_json(snapshot),
                    content_fingerprint="switch-source",
                    auto_replace_enabled=True,
                    status="active",
                    version=1,
                )
                s.add(transition)
                s.flush()
                transition_id = int(transition.id)
                s.add(TransitionJob(
                    transition_id=transition_id,
                    worker_id=worker_id,
                    offer_id=offer_id,
                    job_key="transition:admin-switch:initial",
                    priority=10,
                    status="pending",
                    attempts=0,
                ))

            assert runtime.automation_enabled()
            pre_disable_spool = runtime.spool_channel_post_update(
                channel_id=-100991099,
                message_id=77,
                snapshot=snapshot,
                ingest_sequence=runtime.new_channel_post_ingest_sequence(),
            )
            disabled = runtime.set_automation_enabled(False)
            assert disabled["changed"] is True
            assert disabled["disabled_count"] == 1
            assert len(disabled["notification_ids"]) == 1
            with Session() as s:
                assert s.scalar(
                    select(Setting.value).where(
                        Setting.key == runtime.AUTOMATION_SETTING_KEY
                    )
                ) == "0"
                transition = s.get(TransitionChannel, transition_id)
                assert not transition.auto_replace_enabled
                assert transition.disabled_reason == "awaiting_post_sync_manual_off"
                assert transition.status == "awaiting_sync"
                assert s.scalar(select(TransitionJob.status)) == "skipped"
                notices = s.scalars(
                    select(WorkerNotification)
                    .where(WorkerNotification.category.like("transition_admin_disabled:%"))
                    .order_by(WorkerNotification.id.asc())
                ).all()
                assert len(notices) == 1
                assert "меняй ссылки новых офферов вручную" in notices[0].text
                offer = s.get(Offer, offer_id)
                assert runtime.queue_offer_transition_jobs_tx(s, offer) == 0

            assert runtime.due_access_check_transition_id() is None
            assert runtime.record_channel_post(
                channel_id=-100991099,
                message_id=77,
                snapshot=snapshot,
            ) == {"tracked": False, "disabled": True}
            changed, message = runtime.set_auto_enabled(worker_id, True)
            assert not changed and "администратором" in message
            assert asyncio.run(runtime.process_due_jobs(
                bot=object(),
                total_link_limit=50,
                build_link_name=lambda *_args: "unused",
                revoke_orphan=lambda *_args: None,
                limit=1,
            )) == 0

            repeated = runtime.set_automation_enabled(False)
            assert repeated["changed"] is False
            assert repeated["disabled_count"] == 0
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(WorkerNotification.id)).where(
                        WorkerNotification.category.like("transition_admin_disabled:%")
                    )
                ) or 0) == 1

            enabled = runtime.set_automation_enabled(True)
            assert enabled["changed"] is True
            assert runtime.drain_spooled_channel_posts(limit=10) == 1
            assert not pre_disable_spool.exists()
            with Session() as s:
                transition = s.get(TransitionChannel, transition_id)
                assert not transition.auto_replace_enabled
                assert transition.disabled_reason == "awaiting_post_sync_manual_off"
                notice = s.scalar(
                    select(WorkerNotification)
                    .where(
                        WorkerNotification.category.like(
                            "transition_admin_disabled:%"
                        )
                    )
                    .limit(1)
                )
                assert "Функция снова доступна в профиле" in notice.text

            changed, message = runtime.set_auto_enabled(worker_id, True)
            assert not changed and "измени исходный пост" in message
            refreshed_snapshot = {
                **snapshot,
                "text": f"Оновлено\n{OLD_LINK}",
            }
            refreshed = runtime.record_channel_post(
                channel_id=-100991099,
                message_id=77,
                snapshot=refreshed_snapshot,
                ingest_sequence=runtime.new_channel_post_ingest_sequence(),
            )
            assert refreshed["tracked"] and refreshed["current"]
            changed, message = runtime.set_auto_enabled(worker_id, True)
            assert changed and "включена" in message
            disabled_again = runtime.set_automation_enabled(False)
            assert disabled_again["changed"] is True
            assert disabled_again["disabled_count"] == 1
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(WorkerNotification.id)).where(
                        WorkerNotification.category.like("transition_admin_disabled:%")
                    )
                ) or 0) == 2
        finally:
            runtime.session = original_session
            runtime.TRANSITION_POST_SPOOL_DIR = original_spool_dir
            runtime.CFG.ADMIN_IDS = original_admin_ids
            engine.dispose()

    print("OK: global transition switch, existing binding access and durable notices passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
