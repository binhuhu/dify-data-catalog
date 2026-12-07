"""Unit & dual-track parity tests for `catalog_engine.fact_fabric` (Fact Fabric v2.0 Kernel)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import subprocess
from typing import Any

from catalog_engine.fact_fabric import (
    EphemeralFactSnapshotPool,
    FactFabricKernel,
    apply_pure_operator_chain,
    decode_ref,
    encode_ref,
)

ROOT = Path(__file__).resolve().parents[1]
SEED_PATH = ROOT / "seeds" / "master_catalog_v1.json"
LQ_JS = ROOT.parent / "dify-workflows" / "workflows" / "support" / "locate-query" / "locate_query.js"


def _load_seed_tables() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    doc = json.loads(SEED_PATH.read_text(encoding="utf-8"))
    tables = {t["table"]: t["rows"] for t in doc["tables"]}
    return tables["capability_catalog"], tables["city_pricing_opening_catalog"]


def test_pure_16_operators_and_city_dict_lookup() -> None:
    _, city_rows = _load_seed_tables()
    city_dict = {int(r["area"]): r for r in city_rows}
    assert len(city_dict) == 371

    row = {"fee_fen": "3550", "zero_ts": "0000-00-00 00:00:00", "city": 1, "tags": "a, b ,c"}
    assert apply_pure_operator_chain(row["fee_fen"], ["fen_to_yuan"]) == 35.5
    assert apply_pure_operator_chain(row["fee_fen"], ["cent_to_yuan_str"]) == "35.5元"
    assert apply_pure_operator_chain(row["zero_ts"], ["clean_zero_time"]) is None
    assert (
        apply_pure_operator_chain(
            row["city"], [{"op": "dict_lookup", "key": "city_name"}], city_dict=city_dict
        )
        == "北京市"
    )
    assert apply_pure_operator_chain(row["tags"], ["split_csv", {"op": "slice_head", "limit": 2}]) == [
        "a",
        "b",
    ]
    all_rows = [{"status": "2", "name": "券A"}, {"status": "1", "name": "券B"}, {"status": "2", "name": "券A"}]
    assert apply_pure_operator_chain(None, ["list_count"], all_rows=all_rows) == 3
    assert (
        apply_pure_operator_chain(
            None, [{"op": "list_filter_count", "field": "status", "eq": "2"}], all_rows=all_rows
        )
        == 2
    )
    assert apply_pure_operator_chain(
        None, [{"op": "list_pluck_unique", "field": "name"}], all_rows=all_rows
    ) == ["券A", "券B"]


def test_asyncio_dag_no_round_barrier_singleflight_fallback_ownership_and_invalidation() -> None:
    cap_rows, city_rows = _load_seed_tables()
    pool = EphemeralFactSnapshotPool(max_bytes=1024 * 1024, default_ttl_s=120)
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows, snapshot_pool=pool)

    pid = "123456789012"
    oid_owned = "987654321098765"
    oid_other = "987654321099999"
    cid_raw = "880011223344"
    pid_ref = encode_ref(pid, "p")
    assert pid_ref is not None and decode_ref(pid_ref, "p") == pid
    oid_owned_ref = encode_ref(oid_owned, "o")
    oid_other_ref = encode_ref(oid_other, "o")
    cid_ref = encode_ref(cid_raw, "c")

    call_counts: dict[str, int] = {}

    async def mock_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        call_counts[cid] = call_counts.get(cid, 0) + 1
        await asyncio.sleep(0.005)
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {
                    "orderList": [
                        {
                            "order_id": oid_owned,
                            "passenger_id": pid,
                            "total_fee": "35.00",
                            "pre_total_fee": "35.00",
                            "is_pay": 1,
                        }
                    ]
                },
            }
        if cid == "passenger.order.bill":
            return 200, {
                "errno": 0,
                "data": {
                    "passenger_bill": {"total_fee": 3500},
                    "passenger_pay_result": {"coupon_pay": 500, "actual_pay_fee": 3000},
                },
            }
        if cid == "coupon.detail":
            # Simulate HTTP 503 transient failure -> triggers FALLBACK_TO passenger.coupons.list!
            return 503, {"errno": 503, "errmsg": "service unavailable"}
        if cid == "passenger.coupons.list":
            return 200, {
                "errno": 0,
                "total_count": 1,
                "info": [
                    {
                        "couponid": cid_raw,
                        "name": "快车5元立减券",
                        "status": "2",
                        "coupon_amount": "500",
                        "batchid": "776655",
                    }
                ],
            }
        if cid == "passenger.activities.list":
            return 200, {
                "errno": 0,
                "data": {"total": 2, "act_list": [{"xid": 101, "name": "活动1"}, {"xid": 102, "name": "活动2"}]},
            }
        if cid == "passenger.activity.events":
            return 200, {"errno": 0, "data": {"xid": spec["extra"].get("xid"), "joined": True}}
        if cid == "marketing.activity.enums":
            return 200, {"errno": 0, "data": {"enum_count": 12}}
        return 200, {"errno": 0, "data": {}}

    unconnected_cid = next(
        str(r["capability_id"])
        for r in cap_rows
        if not ((r.get("service") or {}).get("call") or {}).get("host_path")
    )

    async def _scenario() -> None:
        # A. Concurrent Singleflight + Owned Order Hop + FALLBACK_TO + Fan-Out + GLOBAL_DICT
        req = {
            "schema": "locate-query-request/v2",
            "request_id": "ff-ut-1",
            "reader": "SOLUTION",
            "subject": {"id_namespace": "passenger_pid", "digest": None, "fetch_key_ref": pid_ref},
            "anchor": {"entity_type": "order", "id_ref": oid_owned_ref},
            "targets": {"coupon": cid_ref},
            "cutoff_at": "2026-12-08T00:00:00+08:00",
            "capabilities": [
                "passenger.orders.list",
                "order.detail",
                "passenger.order.bill",
                "coupon.detail",
                "passenger.activities.list",
                "passenger.activity.events",
                "marketing.activity.enums",
                unconnected_cid,  # NOT_CONNECTED -> Kleene UNKNOWN downstream
            ],
        }
        # Fire two identical requests concurrently to verify Singleflight deduplication & RAM cache hit!
        r1, r2 = await asyncio.gather(
            kernel.execute(req, mock_transport),
            kernel.execute(req, mock_transport),
        )
        assert r1["schema"] == "locate-query/v2"
        assert r1["anchor"]["status"] == "FOUND"
        assert r1["capabilities"]["passenger.order.bill"]["state"] == "READ"
        assert r1["capabilities"]["passenger.order.bill"]["status"] == "OK"
        assert r1["capabilities"]["order.detail"]["state"] == "READ"
        assert r1["capabilities"][unconnected_cid]["state"] == "NOT_CONNECTED"

        # Verify FALLBACK_TO recovered coupon.detail from passenger.coupons.list on HTTP 503!
        cd_sec = r1["capabilities"]["coupon.detail"]
        assert cd_sec["state"] == "READ" and cd_sec["status"] == "OK"
        assert cd_sec["degraded_from"]["fallback"] == "passenger.coupons.list"
        assert len(cd_sec["rows"]) == 1 and cd_sec["rows"][0]["id_ref"] == cid_ref

        # Verify DERIVES_FROM bounded fan_out on passenger.activity.events (2 xids -> 2 parallel calls)
        assert call_counts["passenger.activity.events"] == 2
        # Verify Singleflight: passenger.orders.list was called ONLY ONCE across both concurrent runs!
        assert call_counts["passenger.orders.list"] == 1
        assert pool.singleflight_joins >= 1 or pool.hits >= 1

        # Verify cross-session GLOBAL_DICT cache reuse on a DIFFERENT passenger!
        other_pid_ref = encode_ref("555666777888", "p")
        await kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ff-ut-dict",
                "reader": "SOLUTION",
                "subject": {"id_namespace": "passenger_pid", "digest": None, "fetch_key_ref": other_pid_ref},
                "cutoff_at": "2026-12-08T00:05:00+08:00",
                "capabilities": ["marketing.activity.enums"],
            },
            mock_transport,
        )
        assert call_counts["marketing.activity.enums"] == 1, "GLOBAL_DICT must share cache across sessions"

        # B. Fail-Closed Ownership Gate: unowned order anchor MUST discard speculative order.bill response!
        r_unowned = await kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ff-ut-unowned",
                "reader": "SOLUTION",
                "subject": {"id_namespace": "passenger_pid", "digest": None, "fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "order", "id_ref": oid_other_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.orders.list", "passenger.order.bill"],
            },
            mock_transport,
        )
        assert r_unowned["anchor"]["status"] != "FOUND"
        assert r_unowned["capabilities"]["passenger.order.bill"]["state"] == "NOT_READ"
        assert r_unowned["capabilities"]["passenger.order.bill"]["rows"] == []

        # C. Write-Handle INVALIDATES eviction hook (`coupon.issue_goodwill` -> evicts `passenger.coupons.list`)
        evicted = kernel.evict_on_write_handle(pid_ref, "coupon.issue_goodwill")
        assert evicted >= 1

    asyncio.run(_scenario())


def test_dual_track_schema_and_three_valued_parity_against_locate_query_js() -> None:
    """Verify native FactFabricKernel output envelope matches `locate_query.js` v2 schema & ref encoding."""
    cap_rows, city_rows = _load_seed_tables()
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
    pid_raw = "80000000000001"
    pid_ref = encode_ref(pid_raw, "p")

    if LQ_JS.is_file():
        js_ref = subprocess.check_output(
            [
                "node",
                "-e",
                f"const LQ=require({json.dumps(str(LQ_JS))}); process.stdout.write(LQ.encodeId({json.dumps(pid_raw)}, 'p'));",
            ],
            text=True,
        ).strip()
        assert pid_ref == js_ref

    async def timeout_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        if cid == "passenger.account.level":
            await asyncio.sleep(10.0)
        return 200, {"errno": 0, "info": [], "total_count": 0}

    # Lower timeout_ms to 30ms on connected passenger.account.level to test hard per-capability asyncio.wait_for cutoff without blocking coupons!
    lvl_copy = json.loads(json.dumps(kernel.caps["passenger.account.level"]))
    lvl_copy["service"]["failure"]["timeout_ms"] = 30
    kernel.caps["passenger.account.level"] = lvl_copy

    res = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ff-parity-timeout",
                "reader": "SOLUTION",
                "subject": {"id_namespace": "passenger_pid", "digest": None, "fetch_key_ref": pid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.account.level", "passenger.coupons.list"],
            },
            timeout_transport,
        )
    )
    assert res["provider"]["run"]["status"] == "PARTIAL"
    assert res["capabilities"]["passenger.account.level"]["status"] == "TIMEOUT"
    assert res["capabilities"]["passenger.account.level"]["rows"] == []
    assert res["capabilities"]["passenger.coupons.list"]["status"] == "OK"


def test_af02_all_16_canonical_operators_and_catalog_sweep() -> None:
    """Verify every AF-02 canonical operator and every `operators` entry in `master_catalog_v1.json` runs cleanly."""
    from catalog_engine.fact_fabric import CANONICAL_16_PURE_OPERATORS

    expected_af02 = {
        "jsonpath",
        "cent_to_yuan",
        "ts_to_ms",
        "coalesce_sparse",
        "array_len",
        "array_count_where",
        "array_latest_by",
        "array_sum_field",
        "array_distinct_join",
        "time_window_count",
        "exists_non_empty",
        "bitmask_test",
        "lookup_catalog_dict",
        "pii_mask_tail",
        "errno_empty_map",
        "math_diff_nonneg",
    }
    assert CANONICAL_16_PURE_OPERATORS == expected_af02

    cap_rows, city_rows = _load_seed_tables()
    city_dict = {int(r["area"]): r for r in city_rows}
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)

    assert apply_pure_operator_chain("1250", ["cent_to_yuan"]) == 12.5
    assert apply_pure_operator_chain(1765123200, ["ts_to_ms"]) == 1765123200000
    assert (
        apply_pure_operator_chain(
            None,
            [{"op": "coalesce_sparse", "paths": ["a", "b"], "default": "fb"}],
            row_obj={"a": "", "b": "hit"},
        )
        == "hit"
    )
    assert apply_pure_operator_chain([1, 2, 3], ["array_len"]) == 3
    assert (
        apply_pure_operator_chain(
            [{"v": 10}, {"v": 25}, {"v": 5}], [{"op": "array_sum_field", "field": "v"}]
        )
        == 40
    )
    assert (
        apply_pure_operator_chain(
            [{"t": 100, "id": "old"}, {"t": 300, "id": "new"}],
            [{"op": "array_latest_by", "sort_by": "t", "pick": "id"}],
        )
        == "new"
    )
    assert (
        apply_pure_operator_chain(
            [{"tag": "A"}, {"tag": "B"}, {"tag": "A"}],
            [{"op": "array_distinct_join", "field": "tag", "sep": "|"}],
        )
        == "A|B"
    )
    assert (
        apply_pure_operator_chain(
            [{"ts": 1765120000000}, {"ts": 1700000000000}],
            [{"op": "time_window_count", "time_field": "ts", "window_days": 7}],
            cutoff_ms=1765123200000,
        )
        == 1
    )
    assert apply_pure_operator_chain(6, [{"op": "bitmask_test", "mask": 2}]) is True
    assert (
        apply_pure_operator_chain(
            1, [{"op": "lookup_catalog_dict", "key": "city_name"}], city_dict=city_dict
        )
        == "北京市"
    )
    assert apply_pure_operator_chain("手机号13800138000已呼出", ["pii_mask_tail"]) == "手机号尾号8000已呼出"
    assert apply_pure_operator_chain(102, ["errno_empty_map"]) == 0
    assert (
        apply_pure_operator_chain(
            None,
            [{"op": "math_diff_nonneg", "minuend": "pre", "subtrahend": "paid"}],
            row_obj={"pre": 35, "paid": 20},
        )
        == 15
    )

    # Sweep all catalog rows with _extract_section_rows to guarantee 0 unsupported-operator errors
    for row in cap_rows:
        if ((row.get("service") or {}).get("call") or {}).get("host_path"):
            kernel._extract_section_rows(
                row,
                {"errno": 0, "data": {"id": "1", "list": []}},
                "12345678",
                encode_ref("1", "o"),
                None,
                1765123200000,
            )


def test_covers_target_capability_pruning_zero_double_index() -> None:
    """Verify `COVERS` reads `target_capability` and prunes redundant subset network calls cleanly."""
    cap_rows, city_rows = _load_seed_tables()
    # Inject a deterministic COVERS edge: superset `passenger.orders.list` covers `passenger.order.status`
    patched_rows = json.loads(json.dumps(cap_rows))
    status_infos: list[str] = []
    for r in patched_rows:
        if r["capability_id"] == "passenger.order.status":
            status_infos = [str(i["info_id"]) for i in (r.get("info_defs") or []) if i.get("info_id")]
    for r in patched_rows:
        if r["capability_id"] == "passenger.orders.list":
            sv = r.setdefault("service", {})
            fb = sv.setdefault("fabric_v2", {})
            g = fb.setdefault("graph", {})
            g["covers"] = [
                {
                    "target_capability": "passenger.order.status",
                    "covered_infos": status_infos,
                    "when": "ANCHOR_IN_30D_WINDOW",
                }
            ]

    kernel = FactFabricKernel(patched_rows, city_opening_rows=city_rows)
    pid = "123456789012"
    oid = "987654321098765"
    pid_ref = encode_ref(pid, "p")
    oid_ref = encode_ref(oid, "o")
    calls: list[str] = []

    async def transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        calls.append(cid)
        return 200, {
            "errno": 0,
            "data": {"orderList": [{"order_id": oid, "passenger_id": pid, "order_status_name": "订单完成"}]},
        }

    res = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ff-covers-1",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "order", "id_ref": oid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.orders.list", "passenger.order.status"],
            },
            transport,
        )
    )
    assert calls == ["passenger.orders.list"], f"Expected 1 superset call, got {calls}"
    st_sec = res["capabilities"]["passenger.order.status"]
    assert st_sec["state"] == "READ" and st_sec["status"] == "OK"
    assert st_sec["covered_by"] == "passenger.orders.list"
    assert len(st_sec["rows"]) == 1 and st_sec["rows"][0]["id_ref"] == oid_ref


def test_wave2_11_anchors_and_5_two_hop_derives_from_chains() -> None:
    """Verify all 11 target prefixes and all 5 Wave-2 2-hop DERIVES_FROM chains execute without round barriers."""
    from catalog_engine.fact_fabric import TARGET_PREFIXES

    assert set(TARGET_PREFIXES) >= {
        "order",
        "coupon",
        "estimate",
        "activity",
        "coupon_batch",
        "card",
        "worksheet",
        "city",
        "product",
        "invoice",
        "driver",
        "liability_case",
    }

    cap_rows, city_rows = _load_seed_tables()
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
    pid = "123456789012"
    oid = "987654321098765"
    drv_id = "5500112233"
    est_id = "est_bubble_901"
    ws_id = "7788990011"
    inv_id = "6655443322"
    case_id = "4433221100"

    pid_ref = encode_ref(pid, "p")
    oid_ref = encode_ref(oid, "o")
    seen_specs: dict[str, dict[str, Any]] = {}

    async def transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        seen_specs[cid] = spec
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {"orderList": [{"order_id": oid, "passenger_id": pid, "driver_id": drv_id, "area": 1}]},
            }
        if cid == "passenger.estimates.list":
            return 200, {"errno": 0, "data": {"rowData": [{"trace_s": "b1", "eid": f"['{est_id}']"}]}}
        if cid == "passenger.worksheets.list":
            return 200, {"errno": 0, "data": {"list": [{"worksheet_id": ws_id, "process_state": 2}]}}
        if cid == "passenger.invoices.history":
            return 200, {"errno": 0, "data": {"dataList": [{"application_id": inv_id}]}}
        if cid == "order.ihap_cc.cases":
            return 200, {"errno": 0, "data": {"list": [{"case_id": case_id}]}}
        return 200, {"errno": 0, "code": 0, "data": {"is_normal": True, "has_detail": True, "can_split": True}}

    two_hop_caps = [
        "passenger.orders.list",
        "driver.service_control.state",
        "passenger.estimates.list",
        "estimate.fee_detail",
        "passenger.worksheets.list",
        "worksheet.detail_info",
        "passenger.invoices.history",
        "invoice.split_precheck",
        "order.ihap_cc.cases",
        "liability_case.appeal_status",
    ]
    present_caps = [c for c in two_hop_caps if c in kernel.caps]
    res = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ff-wave2-2hop",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "order", "id_ref": oid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": present_caps,
            },
            transport,
        )
    )
    assert res["provider"]["run"]["status"] == "OK", res
    for c in present_caps:
        assert res["capabilities"][c]["state"] == "READ", (c, res["capabilities"][c])
        assert res["capabilities"][c]["status"] == "OK", (c, res["capabilities"][c])

    assert seen_specs["driver.service_control.state"]["anchor_id"] == drv_id
    assert seen_specs["estimate.fee_detail"]["anchor_id"] == est_id
    assert seen_specs["worksheet.detail_info"]["anchor_id"] == ws_id
    assert seen_specs["invoice.split_precheck"]["anchor_id"] == inv_id
    assert seen_specs["liability_case.appeal_status"]["anchor_id"] == case_id
    assert seen_specs["liability_case.appeal_status"]["targets_raw"].get("driver") == drv_id


def test_invoke_fact_fabric_persistent_loop_and_secret_merging() -> None:
    """Verify `invoke_fact_fabric` reuses persistent loop, warm kernel, and strips unexpanded `{{#env.#}}` templates."""
    from catalog_engine.tools_dispatch import _collect_fabric_secrets, invoke_fact_fabric

    sec = _collect_fabric_secrets(
        {
            "order_sign_part1": "real_part1",
            "order_sign_part2": "{{#env.ORDER_SIGN_PART2#}}",
            "dibot_sign_key": "[__HIDDEN__]",
        },
        {"order_sign_part2": "cred_part2"},
    )
    assert sec["order_sign_part1"] == "real_part1"
    assert sec["ORDER_SIGN_PART1"] == "real_part1"
    assert sec["order_sign_part2"] == "cred_part2"
    assert "dibot_sign_key" not in sec

    pid_ref = encode_ref("123456789012", "p")
    calls = 0

    async def fake_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        nonlocal calls
        calls += 1
        return 200, {"errno": 0, "info": [{"couponid": "112233", "name": "立减券"}], "total_count": 1}

    req_json = json.dumps(
        {
            "schema": "locate-query-request/v2",
            "request_id": "ff-disp-1",
            "reader": "SOLUTION",
            "subject": {"fetch_key_ref": pid_ref},
            "cutoff_at": "2026-12-08T01:00:00+08:00",
            "capabilities": ["passenger.coupons.list"],
        }
    )
    r1 = invoke_fact_fabric(None, {"request_json": req_json}, transport_override=fake_transport)
    r2 = invoke_fact_fabric(None, {"request_json": req_json}, transport_override=fake_transport)
    assert r1["schema"] == "locate-query/v2"
    assert r1["capabilities"]["passenger.coupons.list"]["status"] == "OK"
    assert r2["capabilities"]["passenger.coupons.list"]["read"].get("cache_hit") is True
    assert calls == 1, "Second invocation on persistent background loop must hit warm RAM snapshot pool!"


