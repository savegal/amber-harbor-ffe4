"""Authenticated internal HTTP client from Traffic to Proxima Soft."""
from __future__ import annotations

import asyncio
from collections.abc import Collection
from contextlib import asynccontextmanager
import hmac
import logging
import os
from typing import Any

import aiohttp
from aiohttp import web

from config import CFG
from hub_features import worker_can_enter
from platform_access import policy

log = logging.getLogger(__name__)
_http: aiohttp.ClientSession | None = None


def validate_hub_config() -> None:
    if not CFG.HUB_SOFT_URL:
        return
    if len(CFG.HUB_INTERNAL_TOKEN) < 32 or CFG.HUB_INTERNAL_TOKEN.upper().startswith(("PUT_", "CHANGE_ME")):
        raise ValueError("Set PROXIMA_HUB_INTERNAL_TOKEN to at least 32 random characters")
    if (len(CFG.ADMIN_IDS) != 1 or not CFG.HUB_SOFT_OWNER_ID.isascii()
            or not CFG.HUB_SOFT_OWNER_ID.isdigit() or CFG.ADMIN_IDS[0] != int(CFG.HUB_SOFT_OWNER_ID)):
        raise ValueError("ADMIN_IDS and SOFT_OWNER_ID must identify the same single Hub owner")


def _member_profile(worker: Any) -> dict:
    return {
        "first_name": str(getattr(worker, "display_name", "") or ""),
        "last_name": "",
        "username": str(getattr(worker, "username", "") or ""),
    }


def access_web_app(token: str, owner_ids: Collection[int]) -> web.Application:
    from db import Worker, session
    from sqlalchemy import select

    def require_auth(request: web.Request) -> None:
        supplied = request.headers.get("X-Hub-Token", "")
        if not token or not hmac.compare_digest(supplied.encode(), token.encode()):
            raise web.HTTPUnauthorized()

    def lookup(tg_id: int) -> dict:
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
            claim = build_hub_access_claim(worker, tg_id=tg_id, owner_ids=owner_ids)
            if worker and tg_id not in owner_ids and not policy(s, worker.id).mode.soft:
                claim.update(allowed=False, soft_access=False)
            return {
                **claim,
                **_member_profile(worker),
                "soft_access_revision": int(worker.soft_access_revision) if worker else 0,
            }

    async def access(request: web.Request) -> web.Response:
        require_auth(request)
        raw_id = request.match_info["tg_id"]
        if not raw_id.isascii() or not raw_id.isdigit() or len(raw_id) > 19 or not 0 < int(raw_id) < 2**63:
            raise web.HTTPBadRequest()
        return web.json_response(await asyncio.to_thread(lookup, int(raw_id)))

    def list_members() -> list[dict]:
        with session() as s:
            rows = s.scalars(select(Worker).where(
                Worker.soft_access.is_(True), Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
                Worker.tg_id.not_in(owner_ids),
            ).order_by(Worker.display_name, Worker.tg_id))
            return [{"user_id": worker.tg_id, **_member_profile(worker)} for worker in rows
                    if policy(s, worker.id).mode.soft]

    async def members(request: web.Request) -> web.Response:
        require_auth(request)
        return web.json_response({"members": await asyncio.to_thread(list_members)})

    async def notification_policy(request: web.Request) -> web.Response:
        require_auth(request)
        raw_id = request.match_info["tg_id"]
        if not raw_id.isascii() or not raw_id.isdigit() or len(raw_id) > 19 or not 0 < int(raw_id) < 2**63:
            raise web.HTTPBadRequest()
        from hub_notifications import policy_for

        uid = int(raw_id)
        result = await asyncio.to_thread(policy_for, uid)
        result["soft_visible"] = (await asyncio.to_thread(lookup, uid))["allowed"]
        return web.json_response(result)

    async def navigation_delivery(request: web.Request) -> web.Response:
        require_auth(request)
        from hub_navigation import acknowledge_delivery
        try:
            data = await request.json()
        except ValueError:
            raise web.HTTPBadRequest() from None
        fields = ("tg_id", "update_id", "message_id")
        if not isinstance(data, dict) or any(
            type(data.get(field)) is not int or not 0 < data[field] < 2**63 for field in fields
        ):
            raise web.HTTPBadRequest()
        await asyncio.to_thread(acknowledge_delivery, *(data[field] for field in fields))
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_post("/internal/hub/navigation-delivery", navigation_delivery)
    app.router.add_get("/internal/hub/access/{tg_id}", access)
    app.router.add_get("/internal/hub/notification-policy/{tg_id}", notification_policy)
    app.router.add_get("/internal/hub/members", members)
    return app


async def start_access_server() -> web.AppRunner | None:
    if not CFG.HUB_SOFT_URL:
        return None
    runner = web.AppRunner(access_web_app(CFG.HUB_INTERNAL_TOKEN, CFG.ADMIN_IDS), access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, CFG.HUB_ACCESS_HOST, CFG.HUB_ACCESS_PORT).start()
    except BaseException:
        await runner.cleanup()
        raise
    return runner


async def close_bridge_session() -> None:
    global _http
    if _http is not None:
        await _http.close()
        _http = None


@asynccontextmanager
async def bridge_session():
    if _http is not None:
        yield _http
    else:
        async with aiohttp.ClientSession() as temporary:
            yield temporary


def start_bridge_session() -> None:
    global _http
    _http = aiohttp.ClientSession()



def _soft_bridge_settings() -> tuple[str, str, float]:
    env_url = os.getenv("PROXIMA_HUB_SOFT_URL")
    base_url = (env_url if env_url is not None else CFG.HUB_SOFT_URL).strip().rstrip("/")
    env_token = os.getenv("PROXIMA_HUB_INTERNAL_TOKEN")
    token = (env_token if env_token is not None else CFG.HUB_INTERNAL_TOKEN).strip()
    if len(token) < 32 or token.upper().startswith(("PUT_", "CHANGE_ME")):
        token = ""
    return base_url, token, float(getattr(CFG, "HUB_BRIDGE_TIMEOUT_SECONDS", 5) or 5)


def build_hub_access_claim(
    worker: Any,
    *,
    tg_id: int,
    owner_ids: Collection[int] = (),
) -> dict[str, Any]:
    """Construct the trusted per-user Hub entitlement claim forwarded to Soft."""
    uid = int(tg_id)
    normalized_owners = {int(x) for x in owner_ids}
    is_owner_user = uid in normalized_owners
    if worker is not None and getattr(worker, "tg_id", None) != uid:
        raise ValueError("Hub claim actor does not match Worker")
    allowed = is_owner_user or worker_can_enter(worker, "soft", owner_ids=normalized_owners)
    return {
        "tg_id": uid,
        "allowed": bool(allowed),
        "soft_access": bool(is_owner_user or (worker is not None and bool(getattr(worker, "soft_access", False)))),
        "is_approved": bool(is_owner_user or (worker is not None and bool(getattr(worker, "is_approved", False)))),
        "is_blocked": bool(not is_owner_user and (worker is None or bool(getattr(worker, "is_blocked", False)))),
    }


async def _request_json(
    method: str,
    path: str,
    *,
    json_body: dict[str, Any] | None = None,
    timeout_seconds: float | None = None,
) -> tuple[int, dict[str, Any] | None, str | None]:
    base_url, token, default_timeout = _soft_bridge_settings()
    if not base_url or not token:
        return 0, None, "unconfigured"
    total = float(timeout_seconds if timeout_seconds is not None else default_timeout)
    timeout = aiohttp.ClientTimeout(total=total, connect=min(2.0, total))
    headers = {"X-Hub-Token": token}
    try:
        async with bridge_session() as http:
            async with http.request(method, f"{base_url}{path}", headers=headers, json=json_body, timeout=timeout) as resp:
                try:
                    data = await resp.json()
                except Exception:
                    data = None
                payload = data if isinstance(data, dict) else None
                if resp.status == 200:
                    return 200, payload, None
                return int(resp.status), payload, f"http_{resp.status}"
    except (aiohttp.ClientError, TimeoutError) as exc:
        log.warning("[hub-bridge] Internal Soft %s %s failed: %s", method, path, type(exc).__name__)
        return 0, None, "unreachable"


async def check_soft_health(*, timeout_seconds: float = 1.5) -> bool:
    status, payload, _err = await _request_json(
        "GET", "/internal/hub/health", timeout_seconds=timeout_seconds
    )
    return status == 200 and bool(payload and payload.get("ok"))


async def fetch_soft_member_summary(
    tg_id: int,
    *,
    timeout_seconds: float = 1.5,
    workspace_status: bool = False,
) -> dict[str, Any] | None:
    """Query Soft's read-only member summary for ``adm_worker_card``."""
    if int(tg_id) <= 0:
        return None
    route = f"/internal/hub/member/{int(tg_id)}" + ("?view=workspace" if workspace_status else "")
    status, payload, _err = await _request_json("GET", route, timeout_seconds=timeout_seconds)
    return payload if status == 200 else None


async def fetch_traffic_link_subscriptions() -> dict[str, int] | None:
    status, payload, _ = await _request_json(
        "GET", "/internal/hub/traffic-link-subscriptions", timeout_seconds=5
    )
    subscriptions = (payload or {}).get("subscriptions")
    if status == 200 and isinstance(subscriptions, dict) and all(
        key.isascii() and key.isdecimal() and type(expiry) is int and expiry > 0
        for key, expiry in subscriptions.items()
    ):
        return subscriptions
    return None


async def forward_update_to_soft(
    update_dict: dict[str, Any],
    hub_access: dict[str, Any],
    *,
    timeout_seconds: float | None = None,
) -> tuple[bool, str | None]:
    """Forward one private Telegram update to Soft's durable intake endpoint."""
    sanitized = {k: v for k, v in dict(update_dict).items() if k != "_hub_access"}
    sanitized["_hub_access"] = dict(hub_access)
    status, payload, err = await _request_json(
        "POST",
        "/internal/hub/update",
        json_body={"update": sanitized},
        timeout_seconds=timeout_seconds,
    )
    if status == 200 and payload and payload.get("ok"):
        return True, None
    return False, err or "soft_error"


async def dispatch_soft_action(
    action: str,
    payload: dict[str, Any],
    *,
    timeout_seconds: float | None = None,
    result: dict[str, Any] | None = None,
) -> tuple[bool, str | None]:
    """Invoke a synchronous Soft UI action across the internal Hub bridge."""
    body = {"action": str(action), **payload}
    status, resp, err = await _request_json(
        "POST",
        "/internal/hub/action",
        json_body=body,
        timeout_seconds=timeout_seconds,
    )
    if status == 200 and resp and resp.get("ok"):
        if result is not None:
            result.update(resp)
        return True, None
    return False, (resp or {}).get("error") or err or "soft_error"


async def open_soft_member_profile(
    *,
    owner_tg_id: int,
    target_tg_id: int,
    timeout_seconds: float | None = None,
) -> bool:
    """Ask Soft to render the owner's Soft user profile card for ``target_tg_id``."""
    if int(owner_tg_id) <= 0 or int(target_tg_id) <= 0:
        return False
    ok, _err = await dispatch_soft_action(
        "open_member_profile",
        {"owner_tg_id": int(owner_tg_id), "target_tg_id": int(target_tg_id), "install_bottom_keyboard": True},
        timeout_seconds=timeout_seconds,
    )
    return ok



async def fetch_soft_notifications(
    tg_id: int, *, page=0, notice_id=None, mark=False, offset=None, through_id=None,
) -> dict | None:
    uri = f"/internal/hub/notifications/{int(tg_id)}"
    if mark:
        status, payload, _ = await _request_json("POST", uri, json_body={"read": True}, timeout_seconds=2)
    elif notice_id is not None:
        status, payload, _ = await _request_json("GET", f"{uri}?id={int(notice_id)}", timeout_seconds=2)
    else:
        query = f"page={int(page)}" if offset is None else f"offset={int(offset)}"
        if through_id is not None:
            query += f"&through_id={int(through_id)}"
        status, payload, _ = await _request_json("GET", f"{uri}?{query}", timeout_seconds=2)
    return payload if status == 200 else None



async def fetch_soft_owner_summary() -> dict | None:
    status, payload, _ = await _request_json("GET", "/internal/hub/health", timeout_seconds=1.5)
    return payload if status == 200 else None


async def fetch_soft_delivery_summary() -> dict | None:
    status, payload, _ = await _request_json("GET", "/internal/hub/health", timeout_seconds=1.5)
    return payload.get("delivery") if status == 200 and payload else None



async def grant_soft_subscription(*, owner_tg_id: int, tg_id: int, revision: int, workspace: str,
                                  days: int) -> tuple[dict | None, str | None]:
    status, payload, error = await _request_json("POST", "/internal/hub/action", json_body={
        "action": "grant_subscription", "owner_tg_id": owner_tg_id, "tg_id": tg_id,
        "revision": revision, "workspace": workspace, "days": days,
    }, timeout_seconds=9)
    return (payload, None) if status == 200 and payload and payload.get("ok") else (None, error)
