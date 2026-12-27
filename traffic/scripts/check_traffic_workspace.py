"""Verify individual traffic status cards, routing and deduplicated worker alerts offline."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app
import db
from autoresponder_models import ReplyAccount, ReplyConnection, ReplyLinkAutomation, ReplyProfile
from funnel_models import ExtraFunnel, Funnel, FunnelBot
from funnel_service import publish_runner_heartbeat
from hub_notifications import set_preference
from hub_workspace import ALERT_CATEGORY, scan_status_alerts, tool_statuses, workspace_panel
from sqlalchemy import select
from transition_runtime import transition_job_key


def _fixture():
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=70201, display_name="Traffic tester", is_approved=True)
        other = db.Worker(tg_id=70202, display_name="Other user", is_approved=True)
        disconnected = db.Worker(tg_id=70203, display_name="No tools", is_approved=True)
        alpha = db.Offer(title="Alpha <A>", channel_id=-70011, description="", is_open=True)
        beta = db.Offer(title="Beta & B", channel_id=-70012, description="", is_open=True)
        s.add_all([worker, other, disconnected, alpha, beta])
        s.flush()
        link_a = db.WorkerOfferLink(worker_id=worker.id, offer_id=alpha.id, is_active=True,
                                    invite_link="https://t.me/+workspace_alpha", invite_code="workspace_alpha",
                                    link_name="Alpha personal", expected_join_mode="approval_required")
        link_b = db.WorkerOfferLink(worker_id=worker.id, offer_id=beta.id, is_active=True,
                                    invite_link="https://t.me/+workspace_beta", invite_code="workspace_beta",
                                    link_name="Beta personal", expected_join_mode="approval_required")
        s.add_all([link_a, link_b])
        s.flush()
        active = db.TransitionChannel(
            worker_id=worker.id, channel_id=-70111, channel_title="Первый мост", message_id=1,
            current_offer_id=alpha.id, current_link_id=link_a.id, current_source_url=link_a.invite_link,
        )
        broken = db.TransitionChannel(
            worker_id=worker.id, channel_id=-70112, channel_title="Второй <мост>", message_id=1,
            current_offer_id=beta.id, current_link_id=link_b.id, current_source_url=link_b.invite_link,
            status="no_rights",
        )
        private = db.TransitionChannel(
            worker_id=other.id, channel_id=-70113, channel_title="Чужой канал", message_id=1,
            status="no_rights",
        )
        s.add_all([active, broken, private])
        account = ReplyAccount(worker_id=worker.id, tg_id=79901, name="Replies", username="workspace_replies",
                               active_connection_id="workspace_conn")
        s.add(account)
        s.flush()
        s.add_all([
            ReplyConnection(id="workspace_conn", account_id=account.tg_id, enabled=True, can_reply=True,
                            created_at=datetime.now(timezone.utc)),
            ReplyProfile(worker_id=worker.id, active_account_id=account.tg_id, enabled=True, button_url=link_b.invite_link),
            ReplyLinkAutomation(worker_id=worker.id, enabled=True, applied_offer_id=beta.id,
                                updated_at=datetime.now(timezone.utc)),
        ])
        s.add(Funnel(worker_id=worker.id, bot_id=89901, auto=False, manual_link_id=link_a.id))
        s.flush()
        s.add_all([
            ExtraFunnel(worker_id=worker.id, bot_id=89902, auto=False, manual_link_id=link_b.id),
            FunnelBot(bot_id=89901, worker_id=worker.id, username="workspace_funnel_a", status="online"),
            FunnelBot(bot_id=89902, worker_id=worker.id, username="workspace_funnel_b", status="network"),
        ])
        return worker, other, disconnected, active.id, broken.id, alpha.id, beta.id


def _notices(wid):
    with db.session() as s:
        return s.scalars(select(db.WorkerNotification).where(
            db.WorkerNotification.worker_id == wid, db.WorkerNotification.category == ALERT_CATEGORY,
        ).order_by(db.WorkerNotification.id)).all()


def _callbacks(markup):
    return [button.callback_data for row in markup.inline_keyboard for button in row]


async def checks():
    worker, other, disconnected, active, broken, alpha, beta = _fixture()
    not_started = [row for row in tool_statuses(worker) if row.incident == "runner"]
    assert not_started and not_started[0].status == "Нет сигнала от сервиса воронок"
    assert "Нет сигнала от сервиса воронок" in str(workspace_panel(not_started, kind="problems")[0])
    publish_runner_heartbeat()
    rows = tool_statuses(worker)
    states = {item.target: item for item in rows}
    assert len(rows) == 5, rows
    assert states[f"transition:menu:id:{active}"].level == "ready"
    with db.session() as s, s.begin():
        channel = s.get(db.TransitionChannel, active)
        s.add(db.TransitionJob(worker_id=worker.id, transition_id=active, offer_id=alpha,
                               job_key=transition_job_key(channel, alpha), status="pending"))
    assert next(row for row in tool_statuses(worker) if row.target == f"transition:menu:id:{active}").level == "ready"
    assert states[f"transition:menu:id:{broken}"].status == "Нет прав на изменение"
    assert states["ar:home"].status == "Отвечает" and states["ar:home"].offer == "Beta & B"
    assert "включена" in states["ar:home"].automation
    assert states["fb:home:b:89901"].offer == "Alpha <A>"
    assert states["fb:home:b:89902"].level == "warning"
    assert len(tool_statuses(other)) == 3 and all(row.name != "Чужой канал" for row in rows)
    assert all(row.level == "empty" for row in tool_statuses(disconnected))

    panel, kb = workspace_panel(rows)
    assert "Beta &amp; B" in str(panel) and "Второй &lt;мост&gt;" in panel.rich_html
    assert "Проверить 2" in str(panel) and "В работе 3" in str(panel)
    assert "TikTok" not in str(panel) and all("hub:soft" not in cb for cb in _callbacks(kb))
    assert _callbacks(kb).index(f"transition:menu:id:{broken}") < _callbacks(kb).index(f"transition:menu:id:{active}")
    problem_panel, problem_kb = workspace_panel(rows, kind="problems")
    assert f'data="transition:menu:id:{broken}"' in problem_panel.rich_html
    assert f"transition:menu:id:{broken}" not in _callbacks(problem_panel.rich_markup)
    assert f"transition:menu:id:{active}" not in _callbacks(problem_kb)
    assert "fb:home:b:89902" in _callbacks(problem_kb) and "ar:home" not in _callbacks(problem_kb)
    assert "hub:workspace:problems:0" in _callbacks(problem_kb)
    assert all(len(row) <= 2 for row in problem_kb.inline_keyboard)
    panel, kb = workspace_panel(rows, kind="funnel")
    assert "workspace_funnel_b" in panel.rich_html and "Первый мост" not in str(panel)
    assert "hub:workspace:funnel:0" in _callbacks(kb)

    cb = SimpleNamespace(data="hub:workspace:problems:0", from_user=SimpleNamespace(id=worker.tg_id),
                         message=SimpleNamespace(chat=SimpleNamespace(type="private")), bot=app.bot,
                         answer=AsyncMock())
    with (
        patch.object(app, "edit_panel", AsyncMock()) as render,
        patch.object(app, "_leave_hub_soft", AsyncMock()),
        patch.object(app, "_pause_hub_form", AsyncMock()),
        patch.object(app, "_fetch_soft_member_summary", AsyncMock()) as soft,
    ):
        await app.cb_hub_workspace(cb, None)
        soft.assert_not_awaited()
        assert f"transition:menu:id:{broken}" in _callbacks(render.call_args.args[3])
    cb.message.chat.type = "group"
    with patch.object(app, "edit_panel", AsyncMock()) as render:
        await app.cb_hub_workspace(cb, None)
        render.assert_not_awaited()

    for _ in range(7):
        with db.session() as s, s.begin():
            s.add(db.TransitionChannel(worker_id=worker.id, channel_id=-82000-_, message_id=7,
                                       channel_title=f"Новый переходник {_}", status="awaiting_link", binding_pending=True))
    paged, nav = workspace_panel(tool_statuses(worker), kind="transition", page=80)
    assert "Страница 3 из 3" in str(paged) and "hub:workspace:transition:1" in _callbacks(nav)
    assert all(len(cb.encode("utf-8")) <= 64 for cb in _callbacks(nav))
    assert app._navigation.readable("hub:workspace:problems:0") == "hub:workspace:problems:0"

    # The first scan tolerates short interruptions. A second observation sends one warning.
    cursor = scan_status_alerts(0, limit=1)
    assert cursor == worker.id and not _notices(worker.id)
    scan_status_alerts(cursor)
    scan_status_alerts(0)
    first, = _notices(worker.id)
    assert "Второй <мост>" in first.text and "workspace_funnel_b" in first.text
    assert "Чужой канал" not in first.text
    scan_status_alerts(0)
    assert len(_notices(worker.id)) == 1

    with db.session() as s, s.begin():
        s.get(db.TransitionChannel, broken).status = "active"
    sender = AsyncMock()
    with patch.object(app, "bot", SimpleNamespace(send_message=sender)):
        assert await app._deliver_worker_notification(first.id)
        args = sender.await_args
        assert args.args[0] == worker.tg_id
        assert "Второй" not in args.args[1] and "workspace_funnel_b" in args.args[1]
        assert _callbacks(args.kwargs["reply_markup"]) == ["hub:workspace:problems:0"]
    assert "Второй" not in _notices(worker.id)[-1].text
    with db.session() as s, s.begin():
        s.get(FunnelBot, 89902).status = "online"
    scan_status_alerts(0)
    with db.session() as s, s.begin():
        s.get(db.TransitionChannel, broken).status = "no_rights"
    scan_status_alerts(0)
    scan_status_alerts(0)
    reopened = _notices(worker.id)[-1]
    assert reopened.id != first.id and "Второй" in reopened.text
    with db.session() as s, s.begin():
        s.get(db.TransitionChannel, broken).status = "active"
    with patch.object(app, "bot", SimpleNamespace(send_message=sender)):
        assert not await app._deliver_worker_notification(reopened.id)
    assert _notices(worker.id)[-1].status == "superseded" and sender.await_count == 1

    scan_status_alerts(0)
    with db.session() as s, s.begin():
        s.get(FunnelBot, 89902).status = "conflict"
    scan_status_alerts(0)
    scan_status_alerts(0)
    set_preference(worker.tg_id, "traffic_tools", False)
    with patch.object(app, "bot", SimpleNamespace(send_message=sender)):
        assert not await app._deliver_worker_notification(_notices(worker.id)[-1].id)
    assert _notices(worker.id)[-1].status == "muted" and sender.await_count == 1

    set_preference(worker.tg_id, "traffic_tools", True)
    with db.session() as s, s.begin():
        s.get(FunnelBot, 89902).status = "network"
    scan_status_alerts(0)
    scan_status_alerts(0)
    queued = _notices(worker.id)[-1]

    async def another_issue_during_send(*args, **kwargs):
        with db.session() as s, s.begin():
            s.get(db.TransitionChannel, active).status = "content_error"
        scan_status_alerts(0)
        scan_status_alerts(0)

    race_sender = AsyncMock(side_effect=another_issue_during_send)
    with patch.object(app, "bot", SimpleNamespace(send_message=race_sender)):
        assert await app._deliver_worker_notification(queued.id)
    follow_up = _notices(worker.id)[-1]
    assert follow_up.id != queued.id and follow_up.status == "pending"
    assert "Первый мост" not in race_sender.await_args.args[1]
    assert "Первый мост" in follow_up.text and "workspace_funnel_b" not in follow_up.text
    race_sender.side_effect = None
    with patch.object(app, "bot", SimpleNamespace(send_message=race_sender)):
        assert await app._deliver_worker_notification(follow_up.id)
    assert "Первый мост" in race_sender.await_args.args[1]
    with db.session() as s, s.begin():
        s.get(db.TransitionChannel, active).status = "active"
        s.get(db.Offer, beta).is_open = False
    rows = {item.target: item for item in tool_statuses(worker)}
    assert "закрыт" in rows[f"transition:menu:id:{broken}"].offer
    assert "К установке" not in rows[f"transition:menu:id:{broken}"].offer
    target = f"transition:menu:id:{broken}"
    assert "→ Alpha <A>" in rows[target].offer
    assert rows[target].status == "Новая ссылка ещё не установлена"
    with db.session() as s, s.begin():
        channel = s.get(db.TransitionChannel, broken)
        job = db.TransitionJob(worker_id=worker.id, transition_id=broken, offer_id=alpha,
                               job_key=transition_job_key(channel, alpha), status="pending")
        s.add(job)
    assert next(row for row in tool_statuses(worker) if row.target == target).status == "Замена ссылки в очереди"
    with db.session() as s, s.begin():
        s.get(db.TransitionJob, job.id).status = "failed"
    assert next(row for row in tool_statuses(worker) if row.target == target).status == "Замена ссылки не удалась"
    with db.session() as s, s.begin():
        s.get(db.TransitionJob, job.id).status = "pending"
        s.get(db.TransitionChannel, broken).version += 1
    assert next(row for row in tool_statuses(worker) if row.target == target).status == "Новая ссылка ещё не установлена"
    assert rows["ar:home"].level == "error"
    with db.session() as s, s.begin():
        s.get(db.Offer, alpha).is_open = False
    assert any(row.status == "Нет открытых офферов" for row in tool_statuses(worker))
    assert "hub:workspace" in _callbacks(app._main_menu_view(worker)[1])
    with patch("funnel_service.utcnow", return_value=datetime.fromtimestamp(
        datetime.now(timezone.utc).timestamp() + 150, timezone.utc,
    )):
        offline = [row for row in tool_statuses(worker) if row.incident == "runner"]
        assert offline and offline[0].status == "Сервис воронок не отвечает"
    publish_runner_heartbeat()
    assert not any(row.incident == "runner" for row in tool_statuses(worker))
    await db.async_engine.dispose()
    print("PASS: per-tool dashboard, worker isolation, pagination, real navigation handlers, and alert lifecycle")


if __name__ == "__main__":
    asyncio.run(checks())
