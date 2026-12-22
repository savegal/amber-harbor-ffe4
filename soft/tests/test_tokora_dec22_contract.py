"""Regression cases for the December 22 contract and safety boundary."""
import asyncio
from contextlib import closing

import pytest

from import_inventory_fake import with_inventory
from proxima_bot.api import ApiError, Tokora
from proxima_bot.db import Store
from proxima_bot.imports import import_and_assign
from proxima_bot.operations import operation_plan
from proxima_bot.provider_alerts import ProviderAlerts
from proxima_bot.proxy_traffic import personal_binding_ready, verify_tokora_accounts


@pytest.mark.parametrize("failure,expected", [
    (None, "assigned"), ("account_exists", "conflicts"),
    ("account_folder_conflict", "conflicts"), ("uid_unresolved", "unverified"),
    ("isolation_unavailable", "rejected"),
])
def test_unknown_uid_can_only_use_guarded_create_only(monkeypatch, failure, expected):
    async def run():
        async def source(*args, **kwargs):
            return (), {}
        monkeypatch.setattr("proxima_bot.imports.member_account_proxies", source)
        seen = []
        class API:
            @with_inventory
            async def call(self, method, path, **kwargs):
                if path.endswith("/check"):
                    return {"exists": None, "accountId": None, "uid": None, "hidden": False}
                assert path == "/v1/accounts/import"
                body = kwargs["payload"]
                assert body["folderGuard"] == "strict"
                assert body["mode"] == "createOnly"
                assert body["proxySource"] == "tokora"
                assert body["folderId"] == "01234567"
                assert "proxy" not in body and "proxyId" not in body
                seen.append(body)
                if failure:
                    raise ApiError(failure, 422 if failure=="uid_unresolved" else 409)
                return {"account": {"accountId": "new", "folderId": "01234567",
                                    "proxySource": "tokora", "proxyPolicy": "shop"},
                        "created": True, "ready": True}
        with closing(Store(":memory:")) as db:
            db.paid_tokora_only = True
            db.assign(8, "foreign")
            summary = await import_and_assign(API(), db, 7, [
                {"cookies": [{"name": "sessionid", "value": "synthetic"}],
                 "folderId": "01234567", "proxyId": "untrusted", "mode": "update"}
            ], self_service=True)
            assert len(seen) == 1
            assert getattr(summary, expected) == 1
            assert db.account_ids(8) == ["foreign"]
            assert db.account_ids(7) == (["new"] if failure is None else [])
    asyncio.run(run())


def test_wire_exact_ids_and_legacy_replay_have_separate_contracts():
    async def run():
        api=Tokora(None, "https://example.invalid", "synthetic")
        writes=[]
        async def capture(method, path, **kwargs):
            writes.append(kwargs["payload"])
            return {"id":"synthetic"}
        api.call=capture
        legacy={"accountFolder":"01234567","assets":{"accountIds":["acc_a"],"replyTexts":["test"]}}
        await api.start(legacy)
        await api.start({**legacy,"accountIds":["acc_a"]})
        assert "accountIds" not in writes[0]
        assert writes[1]["accountIds"] == ["acc_a"]
        assert writes[1]["assets"]=={"replyTexts":["test"]}
        with pytest.raises(ApiError, match="invalid_accounts"):
            await api.start({**legacy,"accountIds":["acc_b"]})
        assert len(writes)==2
    asyncio.run(run())


def test_mixed_cabinet_rejects_unrestricted_proxy_policies():
    async def run():
        assert not personal_binding_ready({"proxyId":"mine","proxySource":"own","proxyPolicy":"any"},{"mine"})
        assert personal_binding_ready({"proxyId":"mine","proxySource":"own","proxyPolicy":"pinned"},{"mine"})
        class API:
            async def call(self, method, path, **kwargs):
                if path=="/v1/proxies":
                    return {"items":[{"address":"example.invalid:8080"}],"ownOnly":False}
                assert path=="/v1/proxies/balance"
                return {"hasPackage":True,"status":"ok","remainingBytes":1000}
        api=API()
        row={"accountId":"a","proxySource":"tokora"}
        assert await verify_tokora_accounts(api,["a"],accounts={"a":row})=="purchased_proxy_policy_required"
        assert await verify_tokora_accounts(api,["a"],accounts={"a":{**row,"proxyPolicy":"shop"}})==""
    asyncio.run(run())


def test_slots_outage_is_one_notice_and_bad_link_is_not_admin_incident():
    alerts=ProviderAlerts(None,99)
    for status in (502,530,502):
        alerts.request("Cabinet","GET","/v1/tasks/slots",
                       ApiError("upstream_error",status,from_provider=True),workspace="main")
    alerts.request("Cabinet","POST","/v1/links/resolve",
                   ApiError("short_link_unresolved",400,from_provider=True),workspace="main")
    assert alerts.pending.qsize()==1
    alerts.request("Cabinet","GET","/v1/tasks/slots",
                   ApiError("api_scope_denied",403,from_provider=True),workspace="main")
    alerts.request("Another","GET","/v1/tasks/slots",
                   ApiError("upstream_error",530,from_provider=True),workspace="other")
    assert alerts.pending.qsize()==3


@pytest.mark.parametrize("operation", [
    "postAccountsProxySource", "putProxiesOwnOnly", "postAccountsIdentify",
    "postTasksByIdAccountsProxies", "putTasksByIdTrafficLimit",
])
def test_new_mutations_cannot_bypass_managed_routes(operation):
    with pytest.raises(ValueError):
        operation_plan(operation, {}, local=True)
