"""Comprehensive S-Grade test suite for standalone brianhu/data_catalog 1.0.0."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

from catalog_engine.tools_dispatch import (
    invoke_admin,
    invoke_lookup,
    invoke_query,
    invoke_schema,
    invoke_unique_guard,
)
from catalog_engine.unique_guard import IssueUniqueGuard
from endpoints.catalog_api import DataCatalogApiEndpoint

ROOT = Path(__file__).resolve().parents[1]


class CountingStorage:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.gets = 0
        self.sets = 0

    def exist(self, key: str) -> bool:
        return key in self.data

    def get(self, key: str) -> bytes:
        self.gets += 1
        return self.data[key]

    def set(self, key: str, val: bytes) -> None:
        self.sets += 1
        self.data[key] = (
            bytes(val)
            if isinstance(val, (bytes, bytearray))
            else str(val).encode("utf-8")
        )

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


def _seed_master_tables(st: CountingStorage) -> dict[str, str]:
    scene_intent = {
        "schema": "data-catalog.table/v1",
        "table": "scene_intent",
        "description": "场景与意图关系表",
        "primary_key": ["scene_id"],
        "columns": {
            "scene_id": {"type": "string", "required": True},
            "scene_name": {"type": "string", "required": True},
            "intent": {"type": "string", "required": True},
            "product_code": {"type": "string", "required": True},
            "role": {"type": "string", "required": True},
        },
        "rows": [
            {
                "scene_id": "M_P_04_01_01",
                "scene_name": "乘客物品遗失寻找",
                "intent": "LOST_PROPERTY_SEARCH",
                "product_code": "EXPRESS",
                "role": "P",
            },
            {
                "scene_id": "M_P_01_02_01",
                "scene_name": "乘客费用多收申诉",
                "intent": "FEE_DISPUTE",
                "product_code": "PREMIER",
                "role": "P",
            },
        ],
    }

    product_mode = {
        "schema": "data-catalog.table/v1",
        "table": "product_business_mode",
        "description": "品类与业务模式关系表",
        "primary_key": ["product_code"],
        "columns": {
            "product_code": {"type": "string", "required": True},
            "product_name": {"type": "string", "required": True},
            "business_mode": {"type": "string", "required": True},
        },
        "rows": [
            {"product_code": "EXPRESS", "product_name": "快车", "business_mode": "M"},
            {"product_code": "PREMIER", "product_name": "专车", "business_mode": "M"},
            {"product_code": "FREIGHT", "product_name": "货运", "business_mode": "HY"},
        ],
    }

    mode_channel = {
        "schema": "data-catalog.table/v1",
        "table": "mode_service_channel",
        "description": "业务模式与服务渠道关系表",
        "primary_key": ["business_mode", "role", "channel_code"],
        "unique_indexes": [["channel_code"]],
        "columns": {
            "business_mode": {"type": "string", "required": True},
            "role": {"type": "string", "required": True},
            "channel_code": {"type": "string", "required": True},
            "channel_name": {"type": "string", "required": True},
            "enabled": {"type": "boolean", "required": True},
        },
        "rows": [
            {
                "business_mode": "M",
                "role": "P",
                "channel_code": "M_P_Live_Chat",
                "channel_name": "出行乘客在线客服",
                "enabled": True,
            },
            {
                "business_mode": "M",
                "role": "D",
                "channel_code": "M_D_Voice_Line",
                "channel_name": "出行司机语音专线",
                "enabled": True,
            },
            {
                "business_mode": "HY",
                "role": "P",
                "channel_code": "HY_P_Live_Chat",
                "channel_name": "货运货主在线客服",
                "enabled": False,
            },
        ],
    }

    cap_catalog = {
        "schema": "data-catalog.table/v1",
        "table": "capability_catalog",
        "description": "能力与原值字典表",
        "primary_key": ["capability_id"],
        "columns": {
            "capability_id": {"type": "string", "required": True},
            "domain": {"type": "string", "required": True},
            "infos": {"type": "array", "required": True},
        },
        "rows": [
            {
                "capability_id": "sop.lost.order_detail",
                "domain": "LOST_PROPERTY",
                "infos": ["订单.结束时间", "订单.隐私号有效"],
            },
            {
                "capability_id": "user.confirm.lost_item",
                "domain": "INTERACTION",
                "infos": ["物品.特征描述", "沟通.是否已联系司机", "费用.是否接受邮费"],
            },
        ],
    }

    issue_rules = {
        "schema": "data-catalog.table/v1",
        "table": "issue_identity_rules",
        "description": "各场景 Issue 唯一性口径与去重窗口定义表",
        "primary_key": ["scene_id"],
        "columns": {
            "scene_id": {"type": "string", "required": True},
            "unique_fields": {"type": "array", "required": True},
            "dedup_window_hours": {"type": "integer", "required": True},
            "on_duplicate": {"type": "string", "required": True},
        },
        "rows": [
            {
                "scene_id": "M_P_04_01_01",
                "unique_fields": ["order_id", "scene_id", "issue_type"],
                "dedup_window_hours": 72,
                "on_duplicate": "MERGE_EXISTING",
            }
        ],
    }

    bundles = {}
    for doc in (scene_intent, product_mode, mode_channel, cap_catalog, issue_rules):
        r = invoke_admin(
            st,
            {"op": "TABLE_UPSERT", "actor_id": "brianhu", "payload_json": {"doc": doc}},
        )
        assert r["status"] == "SUCCEEDED", r
        bundles[doc["table"]] = r["result"]["bundle_id"]
    return bundles


def test_relational_master_data_lookup_filter_and_readonly_sqlite_join():
    st = CountingStorage()
    _seed_master_tables(st)

    # 1. O(1) primary-key lookup on M_P_Live_Chat
    lk = invoke_lookup(
        st,
        {
            "table": "mode_service_channel",
            "key_json": {
                "business_mode": "M",
                "role": "P",
                "channel_code": "M_P_Live_Chat",
            },
        },
    )
    assert lk["status"] == "SUCCEEDED" and lk["found"] is True
    assert lk["row"]["channel_name"] == "出行乘客在线客服"

    # 2. Structured FILTER query
    fq = invoke_query(
        st,
        {
            "mode": "FILTER",
            "table": "mode_service_channel",
            "where_json": {"business_mode": "M", "enabled": True},
            "order_by": "channel_code",
        },
    )
    assert fq["status"] == "SUCCEEDED" and fq["count"] == 2
    assert [r["channel_code"] for r in fq["rows"]] == [
        "M_D_Voice_Line",
        "M_P_Live_Chat",
    ]

    # 3. 3-table read-only SQLite JOIN query (scene_intent -> product_business_mode -> mode_service_channel)
    jq = invoke_query(
        st,
        {
            "mode": "SQL",
            "sql": """
                SELECT s.scene_id, s.intent, m.business_mode, c.channel_code, c.channel_name
                FROM scene_intent s
                JOIN product_business_mode m ON s.product_code = m.product_code
                JOIN mode_service_channel c ON m.business_mode = c.business_mode AND s.role = c.role
                WHERE s.scene_id = :sid AND c.enabled = 1
            """,
            "sql_params_json": {"sid": "M_P_04_01_01"},
        },
    )
    assert jq["status"] == "SUCCEEDED" and jq["count"] == 1
    assert jq["rows"][0]["channel_code"] == "M_P_Live_Chat"
    assert jq["rows"][0]["intent"] == "LOST_PROPERTY_SEARCH"

    # 4. Write / destructive SQL statements are deterministically blocked!
    for bad_sql in (
        "DROP TABLE mode_service_channel",
        "DELETE FROM mode_service_channel",
        "INSERT INTO mode_service_channel VALUES ('X','P','C','N',1)",
        "PRAGMA table_info(mode_service_channel)",
        "SELECT * FROM mode_service_channel; DROP TABLE scene_intent",
    ):
        res = invoke_query(st, {"mode": "SQL", "sql": bad_sql})
        assert res["status"] == "FAILED", bad_sql


def test_unique_constraints_atomic_row_upsert_rollback_and_backup():
    st = CountingStorage()
    bundles = _seed_master_tables(st)

    # Duplicate unique_index (channel_code) is rejected before mutating STABLE!
    bad_upsert = invoke_admin(
        st,
        {
            "op": "ROW_UPSERT",
            "actor_id": "brianhu",
            "payload_json": {
                "table": "mode_service_channel",
                "rows": [
                    {
                        "business_mode": "HY",
                        "role": "D",
                        "channel_code": "M_P_Live_Chat",  # collides with unique_index!
                        "channel_name": "重复渠道",
                        "enabled": True,
                    }
                ],
            },
        },
    )
    assert (
        bad_upsert["status"] == "FAILED"
        and bad_upsert["error"]["code"] == "UNIQUE_INDEX_CONFLICT"
    )

    # Valid row upsert adds a new channel & advances bundle
    snap_before = invoke_admin(st, {"op": "STATUS"})["result"]["stable"]["bundle_id"]
    up = invoke_admin(
        st,
        {
            "op": "ROW_UPSERT",
            "actor_id": "brianhu",
            "payload_json": {
                "table": "mode_service_channel",
                "rows": [
                    {
                        "business_mode": "M",
                        "role": "P",
                        "channel_code": "M_P_Lost_VIP",
                        "channel_name": "物品遗失VIP通道",
                        "enabled": True,
                    }
                ],
            },
        },
    )
    assert up["status"] == "SUCCEEDED" and up["result"]["inserted"] == 1
    assert (
        invoke_lookup(
            st,
            {
                "table": "mode_service_channel",
                "key_json": {
                    "business_mode": "M",
                    "role": "P",
                    "channel_code": "M_P_Lost_VIP",
                },
            },
        )["found"]
        is True
    )

    # 1-second atomic rollback reverts M_P_Lost_VIP instantly
    rb = invoke_admin(
        st,
        {
            "op": "ROLLBACK",
            "actor_id": "brianhu",
            "payload_json": {
                "target_bundle_id": snap_before,
                "reason": "revert channel",
            },
        },
    )
    assert rb["status"] == "SUCCEEDED" and rb["result"]["rolled_back"] is True
    assert (
        invoke_lookup(
            st,
            {
                "table": "mode_service_channel",
                "key_json": {
                    "business_mode": "M",
                    "role": "P",
                    "channel_code": "M_P_Lost_VIP",
                },
            },
        )["found"]
        is False
    )

    # Backup EXPORT_SNAPSHOT -> clean storage IMPORT_SNAPSHOT roundtrip
    exp = invoke_admin(st, {"op": "EXPORT_SNAPSHOT"})["result"]
    st2 = CountingStorage()
    imp = invoke_admin(
        st2,
        {
            "op": "IMPORT_SNAPSHOT",
            "actor_id": "restore",
            "payload_json": {"export": exp},
        },
    )
    assert imp["status"] == "SUCCEEDED"
    assert (
        invoke_lookup(
            st2,
            {
                "table": "mode_service_channel",
                "key_json": {
                    "business_mode": "M",
                    "role": "P",
                    "channel_code": "M_P_Live_Chat",
                },
            },
        )["found"]
        is True
    )
    assert bundles["issue_identity_rules"]


def test_issue_unique_guard_ttl_and_idempotency():
    st = CountingStorage()
    guard = IssueUniqueGuard(st)
    key = {
        "order_id": "ORD-LOST-001",
        "scene_id": "M_P_04_01_01",
        "issue_type": "COMPLAINT",
    }

    # Initially absent
    c0 = guard.check("issue", key, now_ts=1000.0)
    assert (
        c0["exists"] is False
        and c0["consistency_level"] == "BEST_EFFORT_KV_IDEMPOTENCY"
    )

    # First claim succeeds
    cl1 = guard.claim(
        "issue",
        key,
        owner_id="ISS-20261205-001",
        ttl_seconds=3600,
        metadata={"channel": "M_P_Live_Chat"},
        now_ts=1000.0,
    )
    assert cl1["claimed"] is True and cl1["duplicate"] is False

    # Second claim within TTL window detects duplicate and returns original issue_id!
    cl2 = guard.claim(
        "issue", key, owner_id="ISS-20261205-002", ttl_seconds=3600, now_ts=2000.0
    )
    assert cl2["claimed"] is False and cl2["duplicate"] is True
    assert cl2["existing_record"]["owner_id"] == "ISS-20261205-001"

    # After TTL window expires (1000 + 3600 < 5000), a new issue can be claimed cleanly
    cl3 = guard.claim(
        "issue", key, owner_id="ISS-20261205-003", ttl_seconds=3600, now_ts=5000.0
    )
    assert (
        cl3["claimed"] is True
        and cl3["duplicate"] is False
        and cl3["record"]["owner_id"] == "ISS-20261205-003"
    )

    # Explicit release clears the active key via dispatcher
    rel = invoke_unique_guard(
        st, {"op": "RELEASE", "namespace": "issue", "unique_key_json": key}
    )
    assert rel["status"] == "SUCCEEDED" and rel["released"] is True


def test_reference_snapshot_and_http_endpoint_service():
    st = CountingStorage()
    _seed_master_tables(st)

    # Export reference_snapshot for brianhu/dmn_core 1.0.0 weak cross-check
    snap = invoke_schema(st, {"op": "REFERENCE_SNAPSHOT"})
    assert snap["status"] == "SUCCEEDED"
    rs = snap["reference_snapshot"]
    assert "sop.lost.order_detail" in rs["capabilities"]
    assert "M_P_04_01_01" in rs["scenes"]

    # Exercise Dify HTTP Endpoint directly with Bearer token auth
    ep = DataCatalogApiEndpoint.__new__(DataCatalogApiEndpoint)
    ep.session = SimpleNamespace(storage=st)
    settings = {"api_token": "secret-catalog-token"}

    # Missing Bearer token -> 401
    req_unauth = Request(EnvironBuilder(path="/v1/tables", method="GET").get_environ())
    assert ep._invoke(req_unauth, {}, settings).status_code == 401

    # Valid Bearer token -> GET /v1/tables
    req_tables = Request(
        EnvironBuilder(
            path="/v1/tables",
            method="GET",
            headers={"Authorization": "Bearer secret-catalog-token"},
        ).get_environ()
    )
    resp_tables = ep._invoke(req_tables, {}, settings)
    assert resp_tables.status_code == 200
    assert len(json.loads(resp_tables.get_data(as_text=True))["tables"]) == 5

    # Valid Bearer token -> POST /v1/query (JOIN)
    req_query = Request(
        EnvironBuilder(
            path="/v1/query",
            method="POST",
            headers={"Authorization": "Bearer secret-catalog-token"},
            json={
                "mode": "SQL",
                "sql": "SELECT channel_code FROM mode_service_channel WHERE business_mode='M' AND role='P'",
            },
        ).get_environ()
    )
    resp_q = ep._invoke(req_query, {}, settings)
    assert resp_q.status_code == 200
    assert json.loads(resp_q.get_data(as_text=True))["rows"] == [
        {"channel_code": "M_P_Live_Chat"}
    ]


def test_dify_sdk_registers_brianhu_data_catalog_v1():
    code = """
from dify_plugin import DifyPluginEnv
from dify_plugin.core.plugin_registration import PluginRegistration
from provider.data_catalog import DataCatalogProvider
from dify_plugin.errors.tool import ToolProviderCredentialValidationError

r = PluginRegistration(DifyPluginEnv())
assert r.configuration.author == "brianhu", r.configuration.author
assert r.configuration.name == "data_catalog", r.configuration.name
assert r.configuration.version == "1.2.1", r.configuration.version
c = r.tools_configuration[0]
assert [t.identity.name for t in c.tools] == [
    "catalog_lookup",
    "catalog_query",
    "catalog_schema",
    "catalog_unique_guard",
    "catalog_admin",
    "fact_fabric_query",
]
# Admin & FactFabric tools lock ALL parameters to form (never llm)
admin = next(t for t in c.tools if t.identity.name == "catalog_admin")
assert all(p.form.value == "form" for p in admin.parameters)
ff_tool = next(t for t in c.tools if t.identity.name == "fact_fabric_query")
assert {p.name for p in ff_tool.parameters if p.form.value == "form"} == {"bundle_id"}
assert "request_json" in {p.name for p in ff_tool.parameters if p.form.value == "llm"}
# Endpoint registered cleanly
assert len(r.endpoints_configuration) == 1
assert len(r.endpoints_configuration[0].endpoints) == 14
# Optional credentials check
DataCatalogProvider().validate_credentials({})
DataCatalogProvider().validate_credentials({"maintenance_app_id": "00000000-0000-4000-8000-000000000001"})
try:
    DataCatalogProvider().validate_credentials({"maintenance_app_id": "BAD"})
    raise SystemExit("bad uuid must fail")
except ToolProviderCredentialValidationError:
    pass
"""
    subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, check=True, capture_output=True
    )


def test_gc_plan_apply_sql_budget_and_endpoint_validation():
    st = CountingStorage()
    _seed_master_tables(st)

    # GC preview -> apply keeps active STABLE bundle intact while reclaiming older unreferenced bundles
    plan = invoke_admin(st, {"op": "GC_PLAN", "payload_json": {"keep_bundles": 1}})
    assert plan["status"] == "SUCCEEDED" and len(plan["result"]["reclaim_bundles"]) >= 1
    ap = invoke_admin(
        st,
        {
            "op": "GC_APPLY",
            "payload_json": {
                "keep_bundles": 1,
                "plan_sha256": plan["result"]["plan_sha256"],
            },
        },
    )
    assert ap["status"] == "SUCCEEDED" and ap["result"]["deleted_bundles"] >= 1
    assert (
        invoke_lookup(
            st,
            {
                "table": "mode_service_channel",
                "key_json": {
                    "business_mode": "M",
                    "role": "P",
                    "channel_code": "M_P_Live_Chat",
                },
            },
        )["found"]
        is True
    )

    # Runaway recursive CTE hits SQL VM step budget instead of hanging
    runaway = invoke_query(
        st,
        {
            "mode": "SQL",
            "sql": "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT max(x) FROM c",
        },
    )
    assert (
        runaway["status"] == "FAILED"
        and runaway["error"]["code"] == "SQL_BUDGET_EXCEEDED"
    )

    # Non-dict JSON body on Endpoint returns 400 INVALID_JSON_BODY
    ep = DataCatalogApiEndpoint.__new__(DataCatalogApiEndpoint)
    ep.session = SimpleNamespace(storage=st)
    bad_req = Request(
        EnvironBuilder(path="/v1/query", method="POST", json=[1, 2, 3]).get_environ()
    )
    assert ep._invoke(bad_req, {}, {}).status_code == 400


def test_http_endpoint_full_crud_delete_rollback_and_unique_guard():
    st = CountingStorage()
    ep = DataCatalogApiEndpoint.__new__(DataCatalogApiEndpoint)
    ep.session = SimpleNamespace(storage=st)

    # 1. Fail-closed 403 when write_api_token is not configured
    r_no_cfg = Request(
        EnvironBuilder(
            path="/v1/tables/upsert",
            method="POST",
            json={"doc": {"table": "x"}},
        ).get_environ()
    )
    resp_403 = ep._invoke(r_no_cfg, {}, {})
    assert resp_403.status_code == 403
    assert (
        json.loads(resp_403.get_data(as_text=True))["error"]["code"]
        == "WRITE_TOKEN_NOT_CONFIGURED"
    )

    settings = {
        "api_token": "read-only-tok",
        "write_api_token": "write-admin-tok",
    }
    w_hdr = {"Authorization": "Bearer write-admin-tok"}
    r_hdr = {"Authorization": "Bearer read-only-tok"}

    # 2. Read-only token is rejected (401) on write/delete routes
    r_forbid = Request(
        EnvironBuilder(
            path="/v1/tables/delete",
            method="POST",
            headers=r_hdr,
            json={"table": "demo_dict"},
        ).get_environ()
    )
    assert ep._invoke(r_forbid, {}, settings).status_code == 401

    # 3. Create table via POST /v1/tables/upsert with write_api_token
    demo_doc = {
        "schema": "data-catalog.table/v1",
        "table": "demo_dict",
        "description": "HTTP CRUD 测试表",
        "primary_key": ["code"],
        "columns": {
            "code": {"type": "string", "required": True},
            "label": {"type": "string", "required": True},
        },
        "rows": [{"code": "A", "label": "Alpha"}],
    }
    resp_create = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/tables/upsert",
                method="POST",
                headers=w_hdr,
                json={"doc": demo_doc, "actor_id": "brianhu", "summary": "init"},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_create.status_code == 200
    bundle_v1 = json.loads(resp_create.get_data(as_text=True))["result"]["bundle_id"]

    # 4. Upsert multiple rows via POST /v1/rows/upsert
    resp_up = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/rows/upsert",
                method="POST",
                headers=w_hdr,
                json={
                    "table": "demo_dict",
                    "actor_id": "brianhu",
                    "rows": [
                        {"code": "A", "label": "Alpha-Updated"},
                        {"code": "B", "label": "Beta"},
                        {"code": "C", "label": "Gamma"},
                    ],
                },
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_up.status_code == 200
    up_body = json.loads(resp_up.get_data(as_text=True))["result"]
    assert up_body["updated"] == 1 and up_body["inserted"] == 2

    # 5. Describe & lookup via clean REST aliases (write_api_token also passes read auth)
    resp_desc = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/tables/describe",
                query_string={"table": "demo_dict"},
                method="GET",
                headers=w_hdr,
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_desc.status_code == 200
    assert json.loads(resp_desc.get_data(as_text=True))["row_count"] == 3

    resp_lk = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/lookup",
                method="POST",
                headers=r_hdr,
                json={"table": "demo_dict", "key": {"code": "A"}},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_lk.status_code == 200
    assert json.loads(resp_lk.get_data(as_text=True))["row"]["label"] == "Alpha-Updated"

    # 6. Batch delete 2 rows via POST /v1/rows/delete (keys list)
    resp_del = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/rows/delete",
                method="POST",
                headers=w_hdr,
                json={
                    "table": "demo_dict",
                    "keys": [{"code": "B"}, {"code": "C"}],
                },
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_del.status_code == 200
    assert json.loads(resp_del.get_data(as_text=True))["result"]["deleted"] == 2

    # 7. Delete table via POST /v1/tables/delete, then 1-second rollback via POST /v1/rollback!
    resp_tdel = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/tables/delete",
                method="POST",
                headers=w_hdr,
                json={"table": "demo_dict"},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_tdel.status_code == 200

    resp_rb = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/rollback",
                method="POST",
                headers=w_hdr,
                json={"target_bundle_id": bundle_v1, "reason": "restore demo_dict"},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_rb.status_code == 200
    assert json.loads(resp_rb.get_data(as_text=True))["result"]["rolled_back"] is True

    resp_hist = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/history",
                query_string={"limit": "5"},
                method="GET",
                headers=r_hdr,
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_hist.status_code == 200
    assert len(json.loads(resp_hist.get_data(as_text=True))["result"]["history"]) >= 4

    # 8. POST /v1/unique-guard: CHECK works with read token; CLAIM/RELEASE require write_api_token
    ug_key = {"order_id": "ORD-999", "scene_id": "M_P_04_01_01"}
    assert (
        ep._invoke(
            Request(
                EnvironBuilder(
                    path="/v1/unique-guard",
                    method="POST",
                    headers=r_hdr,
                    json={"op": "CHECK", "unique_key": ug_key},
                ).get_environ()
            ),
            {},
            settings,
        ).status_code
        == 200
    )
    assert (
        ep._invoke(
            Request(
                EnvironBuilder(
                    path="/v1/unique-guard",
                    method="POST",
                    headers=r_hdr,
                    json={"op": "CLAIM", "unique_key": ug_key, "owner_id": "ISS-999"},
                ).get_environ()
            ),
            {},
            settings,
        ).status_code
        == 401
    )
    resp_claim = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/unique-guard",
                method="POST",
                headers=w_hdr,
                json={"op": "CLAIM", "unique_key": ug_key, "owner_id": "ISS-999"},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_claim.status_code == 200
    assert json.loads(resp_claim.get_data(as_text=True))["claimed"] is True

    resp_rel = ep._invoke(
        Request(
            EnvironBuilder(
                path="/v1/unique-guard",
                method="POST",
                headers=w_hdr,
                json={"op": "RELEASE", "unique_key": ug_key},
            ).get_environ()
        ),
        {},
        settings,
    )
    assert resp_rel.status_code == 200
    assert json.loads(resp_rel.get_data(as_text=True))["released"] is True


def test_v111_per_request_storage_wrappers_hit_cache_and_mocks_stay_isolated():
    from catalog_engine.query import lookup_row
    from catalog_engine.store import CatalogStore, _CatalogCache

    backing: dict[str, bytes] = {}
    kv_gets = 0

    class Wrapper:
        def __init__(self, s: dict[str, bytes], tenant_id: str = "t1") -> None:
            self._s = s
            self.session = SimpleNamespace(tenant_id=tenant_id)

        def exist(self, key: str) -> bool:
            return key in self._s

        def get(self, key: str) -> bytes:
            nonlocal kv_gets
            kv_gets += 1
            return self._s[key]

        def set(self, key: str, val: bytes) -> None:
            self._s[key] = (
                bytes(val)
                if isinstance(val, (bytes, bytearray))
                else str(val).encode("utf-8")
            )

        def delete(self, key: str) -> None:
            self._s.pop(key, None)

    cache = _CatalogCache()
    seed = CatalogStore(Wrapper(backing, "t1"), cache=cache)
    seed.table_upsert(
        {
            "schema": "data-catalog.table/v1",
            "table": "cache_probe",
            "primary_key": ["k"],
            "columns": {
                "k": {"type": "string", "required": True},
                "v": {"type": "string", "required": True},
            },
            "rows": [{"k": "K1", "v": "V1"}],
        },
        actor="ops",
    )

    cache.clear()
    cache.pointer_hits = cache.pointer_misses = 0
    cache.object_hits = cache.object_misses = 0
    cache.bundle_hits = cache.bundle_misses = 0
    kv_gets = 0
    for _ in range(20):
        s = CatalogStore(Wrapper(backing, "t1"), cache=cache)
        res = lookup_row(s, "cache_probe", {"k": "K1"})
        assert res["found"] is True and res["row"]["v"] == "V1"

    stats = cache.stats()
    assert stats["pointer_hits"] >= 19, stats
    assert stats["cached_bundles"] == 1, stats
    assert kv_gets == 3

    # Real dify_plugin StorageInvocation pattern (fresh Session per request, shared reader, no tenant_id)
    shared_reader = object()

    class DaemonStorageWrapper(Wrapper):
        __module__ = "dify_plugin.invocations.storage"

        def __init__(self, s: dict[str, bytes], req_idx: int) -> None:
            self._s = s
            self.session = SimpleNamespace(
                session_id=f"sess-{req_idx}", reader=shared_reader
            )

    d_cache = _CatalogCache()
    for i in range(20):
        ds = CatalogStore(DaemonStorageWrapper(backing, i), cache=d_cache)
        res = lookup_row(ds, "cache_probe", {"k": "K1"})
        assert res["found"] is True and res["row"]["v"] == "V1"
    d_stats = d_cache.stats()
    assert d_stats["pointer_hits"] >= 19, d_stats
    assert d_stats["cached_bundles"] == 1, d_stats

    # Two distinct CountingStorage mocks without tenant_id remain completely isolated
    iso_cache = _CatalogCache()
    m1, m2 = CountingStorage(), CountingStorage()
    s1 = CatalogStore(m1, cache=iso_cache)
    s2 = CatalogStore(m2, cache=iso_cache)
    for st_inst, val in ((s1, "ONE"), (s2, "TWO")):
        st_inst.table_upsert(
            {
                "schema": "data-catalog.table/v1",
                "table": "iso_tbl",
                "primary_key": ["k"],
                "columns": {
                    "k": {"type": "string", "required": True},
                    "v": {"type": "string", "required": True},
                },
                "rows": [{"k": "K", "v": val}],
            }
        )
    assert lookup_row(s1, "iso_tbl", {"k": "K"})["row"]["v"] == "ONE"
    assert lookup_row(s2, "iso_tbl", {"k": "K"})["row"]["v"] == "TWO"

    # Eviction: excess _bundles (>8) are evicted before hot _objects
    ev_cache = _CatalogCache(max_bytes=4096, max_bundles_soft=8)
    ev_cache.put_table(
        "b" * 64,
        {"primary_key": ["k"], "rows": [{"k": "1"}]},
        500,
    )
    for idx in range(12):
        ev_cache.put_bundle("tenant:t1", f"cat_{idx:06d}_00000000", {"seq": idx}, 400)
    assert ev_cache.get_table("b" * 64) is not None
    assert ev_cache.stats()["cached_bytes"] <= 4096


def test_v111_unique_guard_opportunistic_and_explicit_purge_and_export_cap():
    from tools.catalog_admin import CatalogAdminTool

    st = CountingStorage()
    guard = IssueUniqueGuard(st)

    # Claim 20 short-TTL keys at t=100, plus 1 long-TTL active key
    for i in range(20):
        guard.claim(
            "issue", f"exp-{i}", owner_id=f"ISS-{i}", ttl_seconds=10, now_ts=100.0
        )
    guard.claim(
        "issue", "active-keep", owner_id="ISS-KEEP", ttl_seconds=3600, now_ts=100.0
    )
    uniq_before = [k for k in st.data if k.startswith("cat:v1:uniq:issue:")]
    assert len(uniq_before) == 21

    # At t=200, claiming one new key opportunistically prunes up to 16 expired keys automatically!
    cl = guard.claim(
        "issue", "fresh-1", owner_id="ISS-FRESH", ttl_seconds=3600, now_ts=200.0
    )
    assert cl["opportunistically_purged"] == 16
    uniq_mid = [k for k in st.data if k.startswith("cat:v1:uniq:issue:")]
    assert len(uniq_mid) == 6  # 4 remaining expired + active-keep + fresh-1

    # Explicit PURGE_EXPIRED reclaims the remaining 4 expired keys while preserving the 2 active keys
    purged = guard.purge_expired("issue", now_ts=200.0)
    assert purged["purged"] == 4 and purged["remaining_tracked"] == 2
    assert guard.check("issue", "active-keep", now_ts=200.0)["exists"] is True
    assert guard.check("issue", "fresh-1", now_ts=200.0)["exists"] is True

    # Dispatcher & HTTP Endpoint wiring for PURGE_EXPIRED + ROLLBACK CAS + large EXPORT_SNAPSHOT cap
    assert invoke_unique_guard(st, {"op": "PURGE_EXPIRED"})["status"] == "SUCCEEDED"
    assert invoke_admin(st, {"op": "PURGE_EXPIRED"})["status"] == "SUCCEEDED"

    big_st = CountingStorage()
    pad = "y" * 220_000
    b1 = None
    for idx in range(8):
        r = invoke_admin(
            big_st,
            {
                "op": "TABLE_UPSERT",
                "payload_json": {
                    "doc": {
                        "schema": "data-catalog.table/v1",
                        "table": f"big_tbl_{idx}",
                        "primary_key": ["k"],
                        "columns": {
                            "k": {"type": "string", "required": True},
                            "blob": {"type": "string", "required": True},
                        },
                        "rows": [{"k": "1", "blob": f"{idx}:{pad}"}],
                    }
                },
            },
        )
        assert r["status"] == "SUCCEEDED"
        if b1 is None:
            b1 = r["result"]["bundle_id"]

    stale_rb = invoke_admin(
        big_st,
        {
            "op": "ROLLBACK",
            "expected_seq": 999,
            "payload_json": {"target_bundle_id": b1, "reason": "stale"},
        },
    )
    assert stale_rb["status"] == "FAILED" and stale_rb["status_code"] == 409

    tool = CatalogAdminTool.__new__(CatalogAdminTool)
    tool.runtime = SimpleNamespace(credentials={})
    tool.session = SimpleNamespace(storage=big_st, app_id=None)
    tool.create_json_message = lambda d: ("json", d)
    tool.create_variable_message = lambda k, v: ("var", k, v)
    msgs = dict(
        ("json_msg", m[1]) if m[0] == "json" else (m[1], m[2])
        for m in tool._invoke({"op": "EXPORT_SNAPSHOT"})
    )
    assert msgs["results"]["omitted_inline_objects"] is True
    assert msgs["results"]["object_count"] == 8
    assert len(msgs["result_json"]) > 1_536 * 1024


def test_handle_capability_catalog_gaia_and_optimus_sop_invariants():
    sys.path.insert(0, str(ROOT / "scripts"))
    from seed_handle_capability_catalog import (
        build_dmn_capability_catalog_doc,
        build_handle_capability_catalog,
        validate_handle_capability_invariants,
    )

    seed = json.loads(
        (ROOT / "seeds" / "master_catalog_v1.json").read_text(encoding="utf-8")
    )
    assert seed["table_count"] == 14
    tmap = {t["table"]: t for t in seed["tables"]}
    assert "capability_catalog" in tmap and "handle_capability_catalog" in tmap

    hdoc = build_handle_capability_catalog()
    summary = validate_handle_capability_invariants(hdoc, tmap["capability_catalog"])
    assert summary["total_rows"] == 54
    assert summary["solution_scope_rows"] == 36
    assert summary["non_solution_scope_rows"] == 18
    assert summary["gaia_used_rows"] == 44
    assert summary["optimus_used_rows"] == 47
    assert summary["callable_true_rows"] == 0

    dmn_doc = build_dmn_capability_catalog_doc()
    assert dmn_doc["schema"] == "dmn-json.capability-catalog/v1"
    assert dmn_doc["table"] == "handle.capability.catalog"
    assert len(dmn_doc["capabilities"]) == 54

    st = CountingStorage()
    for t in (tmap["capability_catalog"], hdoc):
        res = invoke_admin(
            st,
            {"op": "TABLE_UPSERT", "actor_id": "brianhu", "payload_json": {"doc": t}},
        )
        assert res["status"] == "SUCCEEDED"

    # Query reference_snapshot stays isolated to query capabilities
    snap = invoke_schema(st, {"op": "REFERENCE_SNAPSHOT"})
    assert snap["status"] == "SUCCEEDED"
    assert len(snap["reference_snapshot"]["capabilities"]) == len(
        tmap["capability_catalog"]["rows"]
    )

    # Read-only SQLite verifies zero capability_id overlap between query & disposal tables
    overlap_q = invoke_query(
        st,
        {
            "mode": "SQL",
            "sql": """
                SELECT q.capability_id
                FROM capability_catalog q
                JOIN handle_capability_catalog h ON q.capability_id = h.capability_id
            """,
        },
    )
    assert overlap_q["status"] == "SUCCEEDED" and overlap_q["count"] == 0


def test_all_13_master_tables_readme_manifest_seed_agreement():
    import yaml

    seed = json.loads(
        (ROOT / "seeds" / "master_catalog_v1.json").read_text(encoding="utf-8")
    )
    manifest = yaml.safe_load((ROOT / "manifest.yaml").read_text(encoding="utf-8"))
    readme = (ROOT / "README.md").read_text(encoding="utf-8")

    assert str(manifest["version"]) == "1.2.1"
    assert seed["table_count"] == 14
    assert len(seed["tables"]) == 14

    expected_14 = {
        "capability_catalog",
        "city_pricing_opening_catalog",
        "handle_capability_catalog",
        "intent_type_dict",
        "issue_identity_rules",
        "mode_service_channel",
        "product_business_mode",
        "resource_targets",
        "scene_intent",
        "service_channel_catalog",
        "sub_product_catalog",
        "supplement_requirements",
        "user_tag_catalog",
        "user_tag_enum_values",
    }
    seed_names = {t["table"] for t in seed["tables"]}
    assert seed_names == expected_14

    for tname in expected_14:
        assert f"`{tname}`" in readme, f"README.md missing `{tname}`"
        assert tname in manifest["description"]["en_US"], (
            f"manifest.yaml missing {tname}"
        )

    st = CountingStorage()
    for tdoc in seed["tables"]:
        r = invoke_admin(
            st,
            {
                "op": "TABLE_UPSERT",
                "actor_id": "brianhu",
                "payload_json": {"doc": tdoc},
            },
        )
        assert r["status"] == "SUCCEEDED", (tdoc["table"], r)
    listed = invoke_schema(st, {"op": "LIST_TABLES"})
    assert listed["status"] == "SUCCEEDED" and len(listed["tables"]) == 14


def test_g43_unique_guard_5000_unexpired_locks_never_evicted_and_sqlite_query_cache():
    from concurrent.futures import ThreadPoolExecutor

    from catalog_engine.query import SQLITE_CACHE_STATS, clear_sqlite_cache, sql_query
    from catalog_engine.store import CatalogStore
    from catalog_engine.unique_guard import MAX_INDEX_ENTRIES, UNEXPIRED_EVICTION_GUARD

    assert UNEXPIRED_EVICTION_GUARD is True
    assert MAX_INDEX_ENTRIES >= 65536

    # 1. Seed expired keys first, then claim 5,000 unexpired active locks (> 4,096 old cap)
    st = CountingStorage()
    guard = IssueUniqueGuard(st)
    for i in range(32):
        guard.claim(
            "issue", f"expired-{i}", owner_id=f"EXP-{i}", ttl_seconds=5, now_ts=100.0
        )

    for i in range(5000):
        res = guard.claim(
            "issue",
            f"active-lock-{i}",
            owner_id=f"ISS-ACTIVE-{i}",
            ttl_seconds=7200,
            now_ts=1000.0,
        )
        assert res["claimed"] is True and res["duplicate"] is False

    # Verify 100% of all 5,000 unexpired locks are retained without silent eviction
    retained = sum(
        1
        for i in range(5000)
        if guard.check("issue", f"active-lock-{i}", now_ts=1500.0)["exists"]
    )
    assert retained == 5000
    dup_first = guard.claim(
        "issue", "active-lock-0", owner_id="DUP", ttl_seconds=7200, now_ts=1500.0
    )
    dup_last = guard.claim(
        "issue", "active-lock-4999", owner_id="DUP", ttl_seconds=7200, now_ts=1500.0
    )
    assert (
        dup_first["duplicate"] is True
        and dup_first["existing_record"]["owner_id"] == "ISS-ACTIVE-0"
    )
    assert (
        dup_last["duplicate"] is True
        and dup_last["existing_record"]["owner_id"] == "ISS-ACTIVE-4999"
    )

    # 2. Verify read-only SQLite cache keyed by (bundle_id, table_revisions_digest)
    q_st = CountingStorage()
    _seed_master_tables(q_st)
    store = CatalogStore(q_st)
    clear_sqlite_cache()

    q_sql = """
        SELECT s.scene_id, m.business_mode, c.channel_code
        FROM scene_intent s
        JOIN product_business_mode m ON s.product_code = m.product_code
        JOIN mode_service_channel c ON m.business_mode = c.business_mode AND s.role = c.role
        WHERE s.scene_id = :sid AND c.enabled = 1
    """
    first_res = sql_query(store, q_sql, params={"sid": "M_P_04_01_01"})
    assert first_res["status"] == "SUCCEEDED" and first_res["count"] == 1
    assert SQLITE_CACHE_STATS["builds"] == 1 and SQLITE_CACHE_STATS["hits"] == 0

    def _worker(idx: int) -> str:
        out = sql_query(store, q_sql, params={"sid": "M_P_04_01_01"})
        assert out["status"] == "SUCCEEDED" and out["count"] == 1
        return out["rows"][0]["channel_code"]

    with ThreadPoolExecutor(max_workers=6) as pool:
        channels = list(pool.map(_worker, range(24)))
    assert channels == ["M_P_Live_Chat"] * 24
    assert SQLITE_CACHE_STATS["builds"] == 1
    assert SQLITE_CACHE_STATS["hits"] == 24

    # Mutating a referenced table advances (bundle_id, table_revisions_digest) and rebuilds cleanly
    invoke_admin(
        q_st,
        {
            "op": "ROW_UPSERT",
            "actor_id": "brianhu",
            "payload_json": {
                "table": "mode_service_channel",
                "rows": [
                    {
                        "business_mode": "M",
                        "role": "P",
                        "channel_code": "M_P_Priority_Chat",
                        "channel_name": "出行高优在线客服",
                        "enabled": True,
                    }
                ],
            },
        },
    )
    after_mut = sql_query(store, q_sql, params={"sid": "M_P_04_01_01"})
    assert after_mut["count"] == 2
    assert SQLITE_CACHE_STATS["builds"] == 2


def test_coupon_provenance_infos_registered_for_sidebar_source_column():
    """Brian 12-06「如果不是活动领取的券，应该是来源，有购买得来的」: both coupon reads carry the gocoupon provenance fields,
    named so the sidebar's open-read projection (coupon.<x> -> <x>) feeds its 来源 classifier (source / channel)."""
    seed = json.loads((ROOT / "seeds" / "master_catalog_v1.json").read_text(encoding="utf-8"))
    cap = next(t for t in seed["tables"] if t["table"] == "capability_catalog")
    rows = {r["capability_id"]: r for r in cap["rows"]}
    want = {"coupon.source": "coupon_source", "coupon.source_render": "coupon_source_render", "coupon.channel": "channel_get",
            "coupon.activity_id": "activityid", "coupon.batch_name": "batch_name"}
    for cid, prefix in (("coupon.detail", "info."), ("passenger.coupons.list", "")):
        defs = {d["info_id"]: d["field"] for d in rows[cid]["info_defs"]}
        for iid, field in want.items():
            assert defs.get(iid) == prefix + field, (cid, iid, defs.get(iid))
            assert iid in rows[cid]["infos"], (cid, iid)
        assert len(defs) == len(rows[cid]["info_defs"]), f"{cid}: duplicate info_id"

    up_src = (ROOT / "scripts" / "upgrade_capability_catalog_calls.py").read_text(encoding="utf-8")
    assert '"passenger.coupons.list"' in up_src and '"info.coupon_source"' in up_src and '"coupon_source"' in up_src


class StrictDifyStdioMockStorage:
    """Enforces Dify's hex-encoded stdio JSON frame cap (<= 4 MiB hex) on every set() call."""

    HEX_CAP = 4 * 1024 * 1024

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.max_raw_bytes = 0
        self.max_hex_bytes = 0
        self.sets = 0
        self.gets = 0
        self.deletes = 0
        self.fail_on_prefix: str | None = None

    def exist(self, key: str) -> bool:
        return key in self.data

    def get(self, key: str) -> bytes:
        self.gets += 1
        return self.data[key]

    def set(self, key: str, val: bytes) -> None:
        raw = (
            bytes(val)
            if isinstance(val, (bytes, bytearray))
            else str(val).encode("utf-8")
        )
        hex_str = raw.hex()
        assert len(hex_str) <= self.HEX_CAP, (
            f"Dify stdio hex frame cap exceeded for {key}: {len(hex_str)} > {self.HEX_CAP}"
        )
        if self.fail_on_prefix and key.startswith(self.fail_on_prefix):
            raise RuntimeError(f"Simulated Dify StorageInvocationError on {key}")
        self.sets += 1
        if len(raw) > self.max_raw_bytes:
            self.max_raw_bytes = len(raw)
        if len(hex_str) > self.max_hex_bytes:
            self.max_hex_bytes = len(hex_str)
        self.data[key] = raw

    def delete(self, key: str) -> None:
        self.deletes += 1
        self.data.pop(key, None)


def test_v112_unique_guard_30000_locks_stdio_frame_cap_bucket_capacity_purge_and_legacy_migration():
    import time

    import pytest

    from catalog_engine.store import CatalogError, canonical_bytes
    from catalog_engine.unique_guard import (
        MAX_BUCKET_ENTRIES,
        MAX_INDEX_ENTRIES,
        NUM_BUCKETS,
        UNIQ_BUCKET_PREFIX,
        UNIQ_INDEX_KEY,
        UNIQ_META_KEY,
        UNIQ_PREFIX,
        _key_hash,
        clear_unique_guard_cache,
    )

    assert NUM_BUCKETS == 256 and MAX_BUCKET_ENTRIES == 512
    assert MAX_INDEX_ENTRIES == 131072
    clear_unique_guard_cache()

    base_now = round(time.time(), 1)

    # 1. Claim 30,000 unexpired locks under StrictDifyStdioMockStorage -> 100% succeed, max value < 100 KB raw!
    st_30k = StrictDifyStdioMockStorage()
    guard_30k = IssueUniqueGuard(st_30k)
    for i in range(30_000):
        res = guard_30k.claim(
            "issue",
            f"bulk-lock-{i}",
            owner_id=f"ISS-{i}",
            ttl_seconds=3600,
            now_ts=base_now,
        )
        assert res["claimed"] is True and res["duplicate"] is False

    assert st_30k.max_raw_bytes < 100 * 1024, (
        f"Expected max KV raw value < 100 KB, got {st_30k.max_raw_bytes}"
    )
    st_stats = guard_30k.stats(now_ts=base_now)
    assert st_stats["tracked_entries"] == 30_000
    assert st_stats["nonempty_buckets"] == 256
    assert guard_30k.check("issue", "bulk-lock-0", now_ts=base_now + 200.0)["exists"] is True
    assert guard_30k.check("issue", "bulk-lock-29999", now_ts=base_now + 200.0)["exists"] is True

    # 3 (on 30k): Advance clock past TTL and call purge_expired -> all 30,000 keys & 256 buckets cleaned to 0!
    purged_30k = guard_30k.purge_expired(limit=MAX_INDEX_ENTRIES, now_ts=base_now + 5000.0)
    assert purged_30k["purged"] == 30_000
    assert purged_30k["remaining_tracked"] == 0
    assert [k for k in st_30k.data if k.startswith("cat:v1:uniq")] == []

    # 2. Fill a single bucket ("00") to MAX_BUCKET_ENTRIES (512 colliding keys) -> 513th rejected cleanly!
    colliding_keys: list[str] = []
    probe = 0
    while len(colliding_keys) < MAX_BUCKET_ENTRIES + 1:
        cand = f"collide-{probe}"
        if _key_hash(cand)[:2] == "00":
            colliding_keys.append(cand)
        probe += 1

    st_bkt = StrictDifyStdioMockStorage()
    guard_bkt = IssueUniqueGuard(st_bkt)
    for idx, ck in enumerate(colliding_keys[:MAX_BUCKET_ENTRIES]):
        r = guard_bkt.claim(
            "issue", ck, owner_id=f"COL-{idx}", ttl_seconds=3600, now_ts=base_now
        )
        assert r["claimed"] is True and r["bucket"] == "00"

    assert st_bkt.max_raw_bytes < 100 * 1024
    overflow_key = colliding_keys[MAX_BUCKET_ENTRIES]
    overflow_skey, _ = IssueUniqueGuard._storage_key("issue", overflow_key)

    with pytest.raises(CatalogError) as exc_info:
        guard_bkt.claim(
            "issue", overflow_key, owner_id="OVERFLOW", ttl_seconds=3600, now_ts=base_now
        )
    assert exc_info.value.code == "UNIQUE_GUARD_CAPACITY"

    # Dispatcher also returns clean FAILED envelope without uncaught crash
    disp_err = invoke_unique_guard(
        st_bkt,
        {
            "op": "CLAIM",
            "namespace": "issue",
            "unique_key": overflow_key,
            "ttl_seconds": 3600,
        },
    )
    assert (
        disp_err["status"] == "FAILED"
        and disp_err["error"]["code"] == "UNIQUE_GUARD_CAPACITY"
    )

    # Zero untracked orphan skey written to storage, and zero evicted unexpired locks!
    assert overflow_skey not in st_bkt.data
    active_lock_keys = [k for k in st_bkt.data if k.startswith(UNIQ_PREFIX)]
    assert len(active_lock_keys) == MAX_BUCKET_ENTRIES
    assert all(
        guard_bkt.check("issue", ck, now_ts=base_now)["exists"] is True
        for ck in colliding_keys[:MAX_BUCKET_ENTRIES]
    )

    # Verify rollback if bucket save throws mid-claim: zero orphan skey left behind!
    st_fail = StrictDifyStdioMockStorage()
    guard_fail = IssueUniqueGuard(st_fail)
    st_fail.fail_on_prefix = UNIQ_BUCKET_PREFIX
    fail_skey, _ = IssueUniqueGuard._storage_key("issue", "rollback-me")
    with pytest.raises(CatalogError) as fail_exc:
        guard_fail.claim("issue", "rollback-me", ttl_seconds=3600, now_ts=base_now)
    assert fail_exc.value.code == "STORE_IO_ERROR"
    assert fail_skey not in st_fail.data

    # Clean full-bucket storage past TTL as well -> zero orphan keys left
    purged_bkt = guard_bkt.purge_expired(limit=MAX_INDEX_ENTRIES, now_ts=base_now + 5000.0)
    assert (
        purged_bkt["purged"] == MAX_BUCKET_ENTRIES
        and purged_bkt["remaining_tracked"] == 0
    )
    assert len(st_bkt.data) == 0

    # 4. Seed legacy monolithic cat:v1:uniq_idx -> verify seamless lazy migration & deletion of legacy key!
    st_leg = StrictDifyStdioMockStorage()
    legacy_idx: dict[str, float] = {}
    for i in range(15):
        ukey = f"legacy-key-{i}"
        skey, kh = IssueUniqueGuard._storage_key("issue", ukey)
        exp_ts = 900.0 if i < 5 else 3600.0  # 5 expired + 10 unexpired at t=1000
        rec = {
            "namespace": "issue",
            "key_sha256": kh,
            "owner_id": f"LEG-{i}",
            "metadata": {},
            "created_at": "2026-12-06T00:00:00Z",
            "created_at_ts": 500.0,
            "expires_at_ts": exp_ts,
            "ttl_seconds": int(exp_ts - 500.0),
        }
        st_leg.set(skey, canonical_bytes(rec))
        legacy_idx[skey] = exp_ts
    st_leg.set(UNIQ_INDEX_KEY, json.dumps(legacy_idx).encode("utf-8"))
    assert UNIQ_INDEX_KEY in st_leg.data

    guard_leg = IssueUniqueGuard(st_leg)
    leg_stats = guard_leg.stats(now_ts=1000.0)
    assert UNIQ_INDEX_KEY not in st_leg.data
    assert UNIQ_META_KEY in st_leg.data
    assert any(k.startswith(UNIQ_BUCKET_PREFIX) for k in st_leg.data)
    assert leg_stats["tracked_entries"] == 15

    # Active legacy locks remain protected; expired legacy locks purge cleanly!
    assert guard_leg.check("issue", "legacy-key-10", now_ts=1000.0)["exists"] is True
    dup_leg = guard_leg.claim("issue", "legacy-key-10", owner_id="NEW", now_ts=1000.0)
    assert (
        dup_leg["duplicate"] is True
        and dup_leg["existing_record"]["owner_id"] == "LEG-10"
    )
    assert dup_leg["opportunistically_purged"] == 5
    assert guard_leg.stats(now_ts=1000.0)["tracked_entries"] == 10
    assert guard_leg.release("issue", "legacy-key-10")["released"] is True
    assert guard_leg.stats(now_ts=1000.0)["tracked_entries"] == 9


def test_v112_sql_query_comma_join_uppercase_table_names_and_sha_map_backfill():
    from catalog_engine.query import (
        _get_or_build_sqlite_db,
        clear_sqlite_cache,
        sql_query,
    )
    from catalog_engine.store import CatalogStore

    clear_sqlite_cache()
    st = CountingStorage()
    for tname, col_name, rows in (
        ("t_a", "v", [{"id": "1", "v": "alpha"}, {"id": "2", "v": "beta"}]),
        ("t_b", "w", [{"id": "1", "w": "one"}, {"id": "2", "w": "two"}]),
        ("t_unused", "z", [{"id": "1", "z": "skip"}]),
    ):
        r = invoke_admin(
            st,
            {
                "op": "TABLE_UPSERT",
                "actor_id": "brianhu",
                "payload_json": {
                    "doc": {
                        "schema": "data-catalog.table/v1",
                        "table": tname,
                        "primary_key": ["id"],
                        "columns": {
                            "id": {"type": "string", "required": True},
                            col_name: {"type": "string", "required": True},
                        },
                        "rows": rows,
                    }
                },
            },
        )
        assert r["status"] == "SUCCEEDED", r

    store = CatalogStore(st)

    # 1. Comma-join `FROM t_a a, t_b b` loads ONLY t_a and t_b (not t_unused)
    comma_res = sql_query(
        store,
        "SELECT a.v, b.w FROM t_a a, t_b b WHERE a.id = b.id ORDER BY a.id",
    )
    assert comma_res["status"] == "SUCCEEDED" and comma_res["count"] == 2
    assert comma_res["rows"] == [
        {"v": "alpha", "w": "one"},
        {"v": "beta", "w": "two"},
    ]
    assert set(comma_res["receipt"]["tables_loaded"]) == {"t_a", "t_b"}

    # 2. Uppercase table reference `JOIN T_B` resolves case-insensitively to t_b
    upper_res = sql_query(
        store,
        "SELECT a.v, b.w FROM t_a a JOIN T_B b ON a.id = b.id WHERE a.id = :id",
        params={"id": "2"},
    )
    assert upper_res["status"] == "SUCCEEDED" and upper_res["rows"] == [
        {"v": "beta", "w": "two"}
    ]
    assert set(upper_res["receipt"]["tables_loaded"]) == {"t_a", "t_b"}

    # 3. Direct `_get_or_build_sqlite_db` with missing/empty `table_sha_map` backfills digests without KeyError
    listing = store.list_tables()
    partial_sha_map: dict[str, str] = {}
    db_entry = _get_or_build_sqlite_db(
        store, ["t_a", "t_b"], listing["bundle_id"], partial_sha_map
    )
    assert set(partial_sha_map) == {"t_a", "t_b"}
    assert all(len(sha) == 64 for sha in partial_sha_map.values())
    assert db_entry.loaded_receipts == partial_sha_map


def test_coupon_detail_uses_getCoupon_by_cid_not_getCouponByOid() -> None:
    seed_path = Path(__file__).resolve().parents[1] / "seeds" / "master_catalog_v1.json"
    seed = json.loads(seed_path.read_text(encoding="utf-8"))
    caps = {
        r["capability_id"]: r
        for r in next(t["rows"] for t in seed["tables"] if t["table"] == "capability_catalog")
    }
    cd = caps["coupon.detail"]
    call = cd["service"]["call"]
    assert call["host_path"].endswith("/couponinterface/getCoupon"), call["host_path"]
    assert call["request"]["query"].get("cid") == "$couponId"
    assert call["request"]["query"].get("pid") == "$passengerId"
    assert cd["service"]["channels"].get("SOLUTION") == "WIRED"
    cb = caps["coupon_batch.detail"]
    assert cb["service"]["call"]["request"]["query"].get("lang") == "zh-CN"
    assert cb["service"]["channels"].get("SOLUTION") == "WIRED"
    assert caps["order.detail"]["service"]["channels"].get("SOLUTION") == "WIRED"

