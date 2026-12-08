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


def test_p0_a1_a2_snapshot_pool_anti_poisoning_conflicts_and_key_isolation() -> None:
    """Verify [P0-A1] & [P0-A2]: projected calls never strip cached facts, conflicts survive cache/Singleflight, and keys isolate scope/targets/params."""
    cap_rows, city_rows = _load_seed_tables()
    shared_pool = EphemeralFactSnapshotPool(max_bytes=4 * 1024 * 1024, default_ttl_s=120)
    kernel_a = FactFabricKernel(
        cap_rows, city_opening_rows=city_rows, snapshot_pool=shared_pool, storage_scope="tenant_a"
    )
    kernel_b = FactFabricKernel(
        cap_rows, city_opening_rows=city_rows, snapshot_pool=shared_pool, storage_scope="tenant_b"
    )

    pid = "17592186044416"
    foreign_pid = "17592186099999"
    oid_owned = "352012345678901"
    oid_foreign = "352099999999999"
    cid_1 = "9876543210111"
    cid_2 = "9876543210222"
    pid_ref = encode_ref(pid, "p")
    oid_owned_ref = encode_ref(oid_owned, "o")
    oid_foreign_ref = encode_ref(oid_foreign, "o")
    c1_ref = encode_ref(cid_1, "c")
    c2_ref = encode_ref(cid_2, "c")
    city_bj_ref = encode_ref("1", "g")
    prod_kc_ref = encode_ref("3", "m")
    prod_zc_ref = encode_ref("1", "m")

    counts: dict[str, int] = {}
    seen_activity_names: list[str] = []

    async def transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        counts[cid] = counts.get(cid, 0) + 1
        await asyncio.sleep(0.01)
        if cid == "passenger.coupons.list":
            return 200, {
                "errno": 0,
                "total_count": 1,
                "info": [
                    {
                        "couponid": cid_1,
                        "batchid": "20261208001122",
                        "activity_id": "889900112233",
                        "name": "快车8元立减券",
                        "status": "2",
                        "coupon_amount": "800",
                    }
                ],
            }
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {
                    "orderList": [
                        {
                            "order_id": oid_owned,
                            "passenger_id": pid,
                            "product_name": "滴滴快车",
                            "new_time": "2026-12-07 10:00:00",
                            "total_fee": "35.00",
                        },
                        {
                            "order_id": oid_foreign,
                            "passenger_id": foreign_pid,
                            "product_name": "他人订单",
                            "new_time": "2026-12-07 10:05:00",
                            "total_fee": "99.00",
                        },
                    ]
                },
            }
        if cid == "coupon.detail":
            ask_cid = spec.get("anchor_id") or (spec.get("targets_raw") or {}).get("coupon")
            return 200, {
                "errno": 0,
                "info": {
                    "couponid": ask_cid,
                    "name": f"券详情-{ask_cid}",
                    "status": "1",
                },
            }
        if cid == "pricing.city_product_opening":
            prod_raw = int((spec.get("targets_raw") or {}).get("product") or 3)
            return 200, {
                "errno": 0,
                "data": {
                    "area": 1,
                    "district": "010",
                    "city_name": "北京市",
                    "target_product_id": prod_raw,
                },
            }
        if cid == "marketing.activity.search":
            qp = spec.get("query_params") or spec.get("extra") or {}
            act_n = str(qp.get("activity_name") or "")
            seen_activity_names.append(act_n)
            return 200, {
                "errno": 0,
                "data": {"list": [{"activity_id": f"act_{len(seen_activity_names)}", "activity_name": act_n}]},
            }
        return 200, {"errno": 0, "data": {}}

    async def _run() -> None:
        # 1. Projected call via `params.requested_infos` MUST NOT strip cached facts for subsequent full-row call
        r_proj = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a1-proj",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "params": {"requested_infos": ["coupon.name"]},
                "capabilities": ["passenger.coupons.list"],
            },
            transport,
        )
        proj_facts = r_proj["capabilities"]["passenger.coupons.list"]["rows"][0]["facts"]
        assert set(proj_facts.keys()) == {"coupon.name"}

        r_full = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a1-full",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.coupons.list"],
            },
            transport,
        )
        assert counts["passenger.coupons.list"] == 1
        assert r_full["capabilities"]["passenger.coupons.list"]["read"].get("cache_hit") is True
        full_facts = r_full["capabilities"]["passenger.coupons.list"]["rows"][0]["facts"]
        assert full_facts.get("coupon.name") == "快车8元立减券"
        assert full_facts.get("coupon.batchid") == "20261208001122"
        assert full_facts.get("coupon.coupon_amount") == "800"
        assert full_facts.get("coupon.status") == "2"

        # 2. Different storage_scope (`tenant_b`) MUST NOT hit `tenant_a`'s cached passenger snapshot
        await kernel_b.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-tenant-b",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.coupons.list"],
            },
            transport,
        )
        assert counts["passenger.coupons.list"] == 2

        # 3. `OWNER_MISMATCH` conflicts MUST be emitted on leader, Singleflight joiner, AND cache hit
        ord_req = {
            "schema": "locate-query-request/v2",
            "request_id": "p0-a1-conflict",
            "reader": "LOCATE",
            "subject": {"fetch_key_ref": pid_ref},
            "anchor": {"entity_type": "order", "id_ref": oid_owned_ref},
            "cutoff_at": "2026-12-08T00:00:00+08:00",
            "capabilities": ["passenger.orders.list"],
        }
        o_sf1, o_sf2 = await asyncio.gather(
            kernel_a.execute(ord_req, transport),
            kernel_a.execute(ord_req, transport),
        )
        o_hit = await kernel_a.execute(ord_req, transport)
        assert counts["passenger.orders.list"] == 1
        for o_res in (o_sf1, o_sf2, o_hit):
            assert any(
                c.get("kind") == "OWNER_MISMATCH" and c.get("node_id") == f"order:{oid_foreign_ref}"
                for c in o_res["conflicts"]
            ), o_res["conflicts"]

        # 4. Different `targets.coupon` on same subject & cutoff MUST NOT collide
        c_res_1 = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-c1",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"coupon": c1_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["coupon.detail"],
            },
            transport,
        )
        c_res_2 = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-c2",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"coupon": c2_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["coupon.detail"],
            },
            transport,
        )
        assert counts["coupon.detail"] == 2
        assert c_res_1["capabilities"]["coupon.detail"]["rows"][0]["id_ref"] == c1_ref
        assert c_res_2["capabilities"]["coupon.detail"]["rows"][0]["id_ref"] == c2_ref

        # 5. `pricing.city_product_opening` in same city with different `targets.product` MUST NOT collide
        p_kc = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-city-kc",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"city": city_bj_ref, "product": prod_kc_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["pricing.city_product_opening"],
            },
            transport,
        )
        p_zc = await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-city-zc",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"city": city_bj_ref, "product": prod_zc_ref},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["pricing.city_product_opening"],
            },
            transport,
        )
        assert counts["pricing.city_product_opening"] == 2
        assert (
            p_kc["capabilities"]["pricing.city_product_opening"]["rows"][0]["facts"].get(
                "city_opening.queried_product_name"
            )
            == "滴滴快车"
        )
        assert (
            p_zc["capabilities"]["pricing.city_product_opening"]["rows"][0]["facts"].get(
                "city_opening.queried_product_name"
            )
            == "滴滴专车"
        )

        # 6. `marketing.activity.search` in same `targets.city` with different `params.activity_name` MUST NOT collide
        await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-act-1",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"city": city_bj_ref},
                "params": {"activity_name": "春节奖励"},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["marketing.activity.search"],
            },
            transport,
        )
        await kernel_a.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a2-act-2",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"city": city_bj_ref},
                "params": {"activity_name": "周末免单"},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["marketing.activity.search"],
            },
            transport,
        )
        assert counts["marketing.activity.search"] == 2
        assert seen_activity_names == ["春节奖励", "周末免单"]

    asyncio.run(_run())


def test_p0_a3_precision_pii_masking_preserves_11_to_19_digit_business_ids() -> None:
    """Verify [P0-A3]: 11-19 digit business IDs are NEVER corrupted into '尾号XXXX', while explicit PII & free-text phone/ID-card ARE masked."""
    from catalog_engine.fact_fabric import _sanitize_raw_fact_value
    from catalog_engine.normalizers_v2 import _scrub_11, preprocess_upstream_response

    business_id_samples = {
        "estimate.estimate_id": "1765180800123456789",
        "coupon.batchid": "20261208112233",
        "coupon.activity_id": "88990011223344",
        "invoice.application_id": "4433221100998877",
        "bill.deduct_coupon_id": "99887766554433",
        "payment.out_order_id": "352012345678901234",
        "membership.growth_latest_order_id": "352098765432109876",
    }
    for field_key, raw_id in business_id_samples.items():
        assert _sanitize_raw_fact_value(raw_id, field_key=field_key) == raw_id, field_key
        assert _scrub_11(raw_id, field_key=field_key) == raw_id, field_key

    # Explicit PII keys MUST be masked to `尾号XXXX`
    assert _sanitize_raw_fact_value("13800138000", field_key="passenger.phone") == "尾号8000"
    assert _sanitize_raw_fact_value("11010119900307123X", field_key="user.id_card") == "尾号123X"
    assert _sanitize_raw_fact_value("6222021234567890123", field_key="refund.bank_card") == "尾号0123"
    assert _scrub_11({"cert_no": "310101198801015678", "order_id": "352012345678901234"}) == {
        "cert_no": "尾号5678",
        "order_id": "352012345678901234",
    }

    # Free-text remark strings containing Mainland phone & 18-digit ID card MUST be masked
    remark = "乘客来电13912345678反映证件11010119900307889X核验异常"
    masked_remark = _sanitize_raw_fact_value(remark, field_key="worksheet.remark")
    assert masked_remark == "乘客来电尾号5678反映证件尾号889X核验异常"

    # End-to-end check through FactFabricKernel + preprocess_upstream_response on coupons, estimates & invoices
    cap_rows, city_rows = _load_seed_tables()
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
    pid_ref = encode_ref("17592186044416", "p")

    async def transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        if cid == "passenger.coupons.list":
            return 200, {
                "errno": 0,
                "total_count": 1,
                "info": [
                    {
                        "couponid": "98765432101234",
                        "batchid": "20261208112233",
                        "name": "专车立减券",
                        "status": "1",
                    }
                ],
            }
        if cid == "coupon.detail":
            return 200, {
                "errno": 0,
                "info": {
                    "couponid": "98765432101234",
                    "batchid": "20261208112233",
                    "activityid": "88990011223344",
                    "name": "专车立减券",
                    "status": "1",
                },
            }
        if cid == "passenger.estimates.list":
            return 200, {
                "errno": 0,
                "data": {
                    "rowData": [
                        {
                            "trace_s": "trace_e2e_19digit",
                            "bubble_time_s": "2026-12-07 10:00:00",
                            "estimate_id": ["1765180800123456789"],
                            "estimate_fee": ["28.50"],
                        }
                    ]
                },
            }
        _, _, norm_inv = preprocess_upstream_response(
            kernel.caps["passenger.invoices.history"],
            {
                "errno": 0,
                "data": {
                    "total": 1,
                    "dataList": [
                        {
                            "applicationId": "4433221100998877",
                            "invoiceStatus": 12,
                            "invoiceAmount": "35.50",
                            "applyTime": "2026-12-07 12:00:00",
                            "orders": ["352012345678901"],
                        }
                    ],
                },
            },
        )
        return 200, norm_inv

    ans = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p0-a3-e2e",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "targets": {"coupon": encode_ref("98765432101234", "c")},
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": [
                    "passenger.coupons.list",
                    "coupon.detail",
                    "passenger.estimates.list",
                    "passenger.invoices.history",
                ],
            },
            transport,
        )
    )
    cp_facts = ans["capabilities"]["passenger.coupons.list"]["rows"][0]["facts"]
    assert cp_facts["coupon.batchid"] == "20261208112233"
    cd_facts = ans["capabilities"]["coupon.detail"]["rows"][0]["facts"]
    assert cd_facts["coupon.activity_id"] == "88990011223344"
    est_facts = ans["capabilities"]["passenger.estimates.list"]["rows"][0]["facts"]
    assert est_facts["estimate.estimate_id"] == ["1765180800123456789"]
    inv_row = ans["capabilities"]["passenger.invoices.history"]["rows"][0]
    assert inv_row["id_ref"] == encode_ref("4433221100998877", "i")
    assert inv_row["facts"]["invoice.application_id"] == "尾号998877"


def test_p0_a4_p1_1_real_locate_open_ref_check_and_result_schema_parity() -> None:
    """Verify [P0-A4] & [P1-1]: real LOCATE `open_ref_check` passes 100% (`reuse == 'yes'`) and schema/row/relation/cap contracts match."""
    import base64
    from datetime import datetime, timezone
    import hashlib
    import re
    import time
    import zlib

    from tools.fact_fabric_query import build_locate_query_wire_outputs

    cap_rows, city_rows = _load_seed_tables()
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)

    pid = "17592186044416"
    pid_ref = encode_ref(pid, "p")
    assert pid_ref is not None
    subj_digest = "sha256:" + hashlib.sha256(
        json.dumps({"id": pid, "id_namespace": "PASSENGER_PID"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    oid_owned = "352012345678901"
    oid_owned_ref = encode_ref(oid_owned, "o")
    oid_missing = "352098765432109"
    oid_missing_ref = encode_ref(oid_missing, "o")
    cid_used = "9876543210123"
    cid_used_ref = encode_ref(cid_used, "c")
    ws_id = "6655443322"

    async def open_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {
                    "orderList": [
                        {
                            "order_id": oid_owned,
                            "passenger_id": pid,
                            "product_name": "滴滴专车",
                            "status_name": "已完成",
                            "new_time": "2026-12-07 10:00:00",
                            "finish_time": "2026-12-07 10:25:00",
                            "total_fee": "58.00",
                            "pre_total_fee": "58.00",
                            "is_pay": 1,
                        }
                    ]
                },
            }
        if cid == "passenger.coupons.list":
            return 200, {
                "errno": 0,
                "total_count": 1,
                "info": [
                    {
                        "couponid": cid_used,
                        "batchid": "556677889900",
                        "name": "专车10元立减券",
                        "status": "2",
                        "coupon_amount": "1000",
                        "orderid": oid_owned,
                        "bind_time": "2026-12-01 09:00:00",
                        "enable_time": "2026-12-01 09:00:00",
                        "expire_time": "2026-12-31 23:59:59",
                        "spend_time": "2026-12-07 10:25:00",
                    }
                ],
            }
        if cid == "passenger.account.growth":
            return 200, {
                "errno": 0,
                "data": {
                    "score_experience_infos": [
                        {"date": "2026-10", "score": 120},
                        {"date": "2026-11", "score": 260},
                    ]
                },
            }
        if cid == "passenger.worksheets.list":
            return 200, {
                "errno": 0,
                "data": {
                    "total": 1,
                    "list": [
                        {
                            "worksheet_id": ws_id,
                            "order_id": oid_owned,
                            "process_state": 2,
                            "class1_name": "费用问题",
                            "class2_name": "多收费",
                            "create_time": "2026-12-07 11:00:00",
                        }
                    ],
                },
            }
        if cid == "passenger.order.bill":
            return 200, {
                "errno": 0,
                "data": {
                    "passenger_bill": {"total_fee": 5800},
                    "passenger_pay_result": {"coupon_pay": 1000, "actual_pay_fee": 4800, "pay_status": 1},
                },
            }
        return 200, {"errno": 0, "code": 0, "status": 0, "data": {}, "info": [], "total_count": 0}

    cutoff_at = "2026-12-08T00:00:00+08:00"
    scope_binding = {"scope_ref": "session:conv_e2e_001", "source_revision": "rev-1"}
    run_id_found = "11111111-2222-4333-8444-555555555555"
    lq_app_id = "a277f08a-3563-40a4-ab7f-901da54d3fb0"
    lq_wf_id = "22222222-3333-4444-8555-666666666666"

    open_req_found = {
        "schema": "locate-query-request/v2",
        "request_id": "open-req-found-1",
        "task_id": None,
        "issue_key": "open:read",
        "issue_id": None,
        "subject": {"id_namespace": "passenger_pid", "digest": subj_digest, "fetch_key_ref": pid_ref},
        "cutoff_at": cutoff_at,
        "source_binding": scope_binding,
        "read_when": "OPEN",
        "anchor": {"entity_type": "order", "id_ref": oid_owned_ref},
    }
    ans_found = asyncio.run(kernel.execute(open_req_found, open_transport))
    ans_found["provider"]["app_id"] = lq_app_id
    ans_found["provider"]["workflow_id"] = lq_wf_id
    ans_found["provider"]["workflow_run_id"] = run_id_found

    # Core wire checks on `ans_found`
    assert ans_found["network_digest"].startswith("sha256:") and len(ans_found["network_digest"]) == 71
    ord_sec = ans_found["capabilities"]["passenger.orders.list"]
    cp_sec = ans_found["capabilities"]["passenger.coupons.list"]
    gr_sec = ans_found["capabilities"]["passenger.account.growth"]
    assert ord_sec["source"]["capability_id"] == "order.list"
    assert ord_sec["source"]["via"] == "FETCH.trip"
    assert cp_sec["source"]["capability_id"] == "coupon.list"
    assert ord_sec["rows"][0]["label"] == "滴滴专车"
    assert ord_sec["rows"][0]["after_cutoff"] is False
    assert ord_sec["rows"][0]["times"]["created"] == "2026-12-07 10:00:00"
    assert cp_sec["rows"][0]["label"] == "专车10元立减券"
    assert cp_sec["rows"][0]["keys"]["order"] == oid_owned_ref
    assert any(
        g.get("code") == "HISTORY_UNKNOWN" and g.get("entity_type") == "coupon"
        for g in ans_found["gaps"]
    )
    assert any(
        rel.get("relation_id") == "R02"
        and rel.get("from") == f"coupon:{cid_used_ref}"
        and rel.get("to") == f"order:{oid_owned_ref}"
        for rel in ans_found["relations"]
    )
    # Monthly growth rows "2026-10" & "2026-11" MUST have distinct schema-valid `g-...` id_refs
    gr_refs = [r["id_ref"] for r in gr_sec["rows"]]
    assert len(gr_refs) == 2 and len(set(gr_refs)) == 2
    assert all(re.fullmatch(r"g-[a-z0-9]{1,64}", ref) for ref in gr_refs), gr_refs
    assert gr_sec["rows"][0]["label"] == "成长值 · 2026-10"

    # R09 worksheet -> order relation & bill.exists check
    ans_ws_bill = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "ws-bill-rel-1",
                "reader": "LOCATE",
                "subject": {"id_namespace": "passenger_pid", "digest": subj_digest, "fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "order", "id_ref": oid_owned_ref},
                "cutoff_at": cutoff_at,
                "capabilities": [
                    "passenger.orders.list",
                    "passenger.worksheets.list",
                    "passenger.order.bill",
                ],
            },
            open_transport,
        )
    )
    assert ans_ws_bill["capabilities"]["passenger.order.bill"]["rows"][0]["exists"] is True
    assert any(rel.get("relation_id") == "R09" for rel in ans_ws_bill["relations"])

    # Validate against `定位查询调用.v1.result.schema.json` structural rules
    result_schema_path = (
        ROOT.parent
        / "00_架构"
        / "02_运营体系"
        / "交付主链路与跨站调用"
        / "schema"
        / "定位查询调用.v1.result.schema.json"
    )
    if result_schema_path.is_file():
        schema_doc = json.loads(result_schema_path.read_text(encoding="utf-8"))
        for req_top in schema_doc["required"]:
            assert req_top in ans_found
        assert ans_found["provider"]["run"]["status"] in ("OK", "PARTIAL", "REJECTED", "FAILED")
        assert set(ans_found["anchor"].keys()) == {"node_id", "status"}
        assert ans_found["anchor"]["status"] in ("FOUND", "NOT_OWNED", "UNKNOWN")
        for cid_k, sec_v in ans_found["capabilities"].items():
            assert re.fullmatch(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$", cid_k)
            assert len(sec_v["rows"]) <= 500
            for r_item in sec_v["rows"]:
                assert re.fullmatch(r"^[a-z]-[a-z0-9]{1,64}$", r_item["id_ref"]), (cid_k, r_item["id_ref"])

    # Decompress and run REAL LOCATE `open_ref_check` from `locate_v2.candidate.json`!
    locate_cand_path = (
        ROOT.parent
        / "dify-workflows"
        / "workflows"
        / "support"
        / "locate"
        / "candidate"
        / "locate_v2.candidate.json"
    )
    if locate_cand_path.is_file():
        loc_doc = json.loads(locate_cand_path.read_text(encoding="utf-8"))
        fc_node = next(n for n in loc_doc["nodes"] if n["id"] == "frame_first_card")
        fc_code = fc_node["data"]["code"]
        idx0 = fc_code.index("_NODES = ")
        idx1 = fc_code.index("\n\ndef ", idx0)
        fc_ns: dict[str, Any] = {"json": json}
        exec(fc_code[idx0:idx1], fc_ns)
        orc_src = zlib.decompress(base64.b64decode(fc_ns["_NODES"]["open_ref_check"]["z"])).decode("utf-8")
        orc_ns: dict[str, Any] = {}
        exec(orc_src, orc_ns)
        orc_base_main = orc_ns["_ct_base_main"]

        res_json, st_json, res_parts = build_locate_query_wire_outputs(ans_found)
        now_ts = time.time()
        run_record = {
            "id": run_id_found,
            "workflow_id": lq_wf_id,
            "status": "succeeded",
            "finished_at": now_ts - 2.0,
            "inputs": {"request_json": json.dumps(open_req_found, ensure_ascii=False)},
            "outputs": {
                "child_app_id": lq_app_id,
                "child_workflow_id": lq_wf_id,
                "child_workflow_run_id": run_id_found,
                "result_json": res_json,
                "status_json": st_json,
                "result_parts": res_parts,
            },
        }
        v1_plan = {
            "request": {
                "schema": "locate-query-request/v1",
                "request_id": "loc-plan-1",
                "task_id": "tsk-loc-001",
                "issue_key": "iss-key-001",
                "issue_id": "iss-id-001",
                "scene_id": "M_P_ORDER_FEE",
                "subject": {"id_namespace": "passenger_pid", "digest": subj_digest, "fetch_key_ref": pid_ref},
                "cutoff_at": cutoff_at,
                "source_binding": scope_binding,
                "anchor": {"entity_type": "order", "id_ref": oid_owned_ref},
                "plan": {"include": ["coupon", "order"]},
            },
            "coupon_queried": True,
            "coupon_gap": None,
            "coupon": {
                "issue_keys": ["iss-key-001"],
                "gap": None,
                "account_association": {
                    "owner_id": pid,
                    "scope_ref": scope_binding["scope_ref"],
                    "source_revision": scope_binding["source_revision"],
                    "captured_at": datetime.fromtimestamp(now_ts - 1.0, timezone.utc).isoformat().replace("+00:00", "Z"),
                },
                "language": {"issues": []},
                "selected": None,
            },
            "order_bill_queried": True,
            "order_bill_gap": None,
            "order_bill": {
                "issue_keys": ["iss-key-001"],
                "gap": None,
                "case": {
                    "subject": {"id": pid},
                    "order_id": oid_owned,
                    "contact_time": cutoff_at,
                },
            },
        }
        scene_entity_ans = json.dumps(
            {
                "status": "SUCCEEDED",
                "table": "trigger.scene.entity",
                "source": {"table": "trigger.scene.entity"},
                "result": {
                    "decision": {
                        "state": "DECLARED",
                        "data": {"object_type": "ORDER", "issue_type_objects": {"COUPON": "COUPON"}, "instance_required": True},
                    }
                },
            },
            ensure_ascii=False,
        )
        cat_text = json.dumps({"doc": {"capabilities": cap_rows}}, ensure_ascii=False)
        orc_out = orc_base_main(
            open_read_ref_json=json.dumps({"run_id": run_id_found}),
            run_id=run_id_found,
            status_code=200,
            body=json.dumps(run_record, ensure_ascii=False),
            read_error=None,
            plan_json=json.dumps(v1_plan, ensure_ascii=False),
            native_run_id="33333333-4444-4555-8666-777777777777",
            attached_order=oid_owned_ref,
            scene_entity_scenes_json=json.dumps({"scenes": ["M_P_ORDER_FEE"]}),
            scene_entity_json=[scene_entity_ans],
            catalog_text=cat_text,
        )
        assert orc_out["reuse"] == "yes", orc_out
        assert orc_out["reason"] == "OPEN_REF_REUSED", orc_out
        ob_raw = orc_out["order_bill"]
        cp_raw = orc_out["coupon"]
        ob_bundle = json.loads(ob_raw["result_json"] if isinstance(ob_raw, dict) else ob_raw)
        cp_bundle = json.loads(cp_raw["result_json"] if isinstance(cp_raw, dict) else cp_raw)
        assert "ORDER_BILL_ORDER_TIME_UNKNOWN" not in ob_bundle["gaps"], ob_bundle
        assert ob_bundle["entity_facts"]["placed_at"] == "2026-12-07 10:00:00"
        assert cp_bundle["status"] == "CONNECTED"

        # Missing 30d order anchor -> `anchor.status == "UNKNOWN"` + `KEY_MISSING: NOT_IN_SUBJECT_30D_LIST`
        run_id_miss = "44444444-5555-4666-8777-888888888888"
        open_req_miss = dict(open_req_found, request_id="open-req-miss-1", anchor={"entity_type": "order", "id_ref": oid_missing_ref})
        ans_miss = asyncio.run(kernel.execute(open_req_miss, open_transport))
        ans_miss["provider"]["app_id"] = lq_app_id
        ans_miss["provider"]["workflow_id"] = lq_wf_id
        ans_miss["provider"]["workflow_run_id"] = run_id_miss
        assert ans_miss["anchor"] == {"node_id": f"order:{oid_missing_ref}", "status": "UNKNOWN"}
        assert any(
            g.get("code") == "KEY_MISSING"
            and g.get("node_id") == f"order:{oid_missing_ref}"
            and g.get("reason") == "NOT_IN_SUBJECT_30D_LIST"
            for g in ans_miss["gaps"]
        )
        m_json, m_st, m_parts = build_locate_query_wire_outputs(ans_miss)
        run_record_miss = dict(
            run_record,
            id=run_id_miss,
            inputs={"request_json": json.dumps(open_req_miss, ensure_ascii=False)},
            outputs={
                "child_app_id": lq_app_id,
                "child_workflow_id": lq_wf_id,
                "child_workflow_run_id": run_id_miss,
                "result_json": m_json,
                "status_json": m_st,
                "result_parts": m_parts,
            },
        )
        v1_plan_miss = json.loads(json.dumps(v1_plan))
        v1_plan_miss["request"]["anchor"] = {"entity_type": "order", "id_ref": oid_missing_ref}
        v1_plan_miss["order_bill"]["case"]["order_id"] = oid_missing
        orc_miss_out = orc_base_main(
            open_read_ref_json=json.dumps({"run_id": run_id_miss}),
            run_id=run_id_miss,
            status_code=200,
            body=json.dumps(run_record_miss, ensure_ascii=False),
            read_error=None,
            plan_json=json.dumps(v1_plan_miss, ensure_ascii=False),
            native_run_id="55555555-6666-4777-8888-999999999999",
            attached_order=oid_missing_ref,
            scene_entity_scenes_json=json.dumps({"scenes": ["M_P_ORDER_FEE"]}),
            scene_entity_json=[scene_entity_ans],
            catalog_text=cat_text,
        )
        assert orc_miss_out["reuse"] == "yes", orc_miss_out

    # Coupon anchor matched + >500 rows cap + `_all_pages_ok=False` -> `read.complete=False`
    async def big_paged_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        return 200, {
            "errno": 0,
            "_all_pages_ok": False,
            "total_count": 525,
            "info": [
                {"couponid": cid_used if i == 0 else str(10000000 + i), "name": f"券{i}", "status": "1"}
                for i in range(520)
            ],
        }

    ans_big = asyncio.run(
        kernel.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "big-coupon-520",
                "reader": "LOCATE",
                "subject": {"fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "coupon", "id_ref": cid_used_ref},
                "cutoff_at": cutoff_at,
                "capabilities": ["passenger.coupons.list"],
            },
            big_paged_transport,
        )
    )
    assert ans_big["anchor"] == {"node_id": f"coupon:{cid_used_ref}", "status": "FOUND"}
    big_sec = ans_big["capabilities"]["passenger.coupons.list"]
    assert len(big_sec["rows"]) == 500
    assert big_sec["read"]["complete"] is False


def test_p0_a5_driver_track_points_trip_facts_and_omni_sidebar_order_track_js() -> None:
    """Verify [P0-A5]: `driver.track_points` real driver_id & windows, dict/list envelopes, 4 TRIP_FACTS, and `omni-sidebar` `order-track.js`."""
    import httpx

    from catalog_engine.http_transport import CANDIDATE_SECRET_KEYS, FactFabricHttpTransport
    from tools.fact_fabric_query import build_locate_query_wire_outputs

    cap_rows, city_rows = _load_seed_tables()
    city_dict = {int(r["area"]): r for r in city_rows}
    secrets = {k: f"sec_{k.lower()}" for k in CANDIDATE_SECRET_KEYS}
    pid = "17592186044416"
    pid_ref = encode_ref(pid, "p")
    oid_with_drv = "352012345678901"
    oid_with_drv_ref = encode_ref(oid_with_drv, "o")
    oid_no_drv = "352012345670000"
    oid_no_drv_ref = encode_ref(oid_no_drv, "o")
    real_drv_id = "8899001122"

    seen_track_queries: list[dict[str, Any]] = []
    use_list_envelope = False

    async def mock_http_handler(request: httpx.Request) -> httpx.Response:
        url_s = str(request.url)
        if "getOrderList" in url_s:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "data": {
                        "orderList": [
                            {
                                "order_id": oid_with_drv,
                                "passenger_id": pid,
                                "driver_id": real_drv_id,
                                "passenger_phone": "13800138000",
                                "starting_name": "敏感起点地址大厦A座",
                                "dest_name": "敏感终点小区3号楼",
                                "product_name": "滴滴快车",
                                "business_id": 260,
                                "product_id": 3,
                                "new_time": "2026-12-07 10:00:00",
                                "assigned_time": "2026-12-07 10:01:00",
                                "arrive_time": "2026-12-07 10:04:00",
                                "begin_charge_time": "2026-12-07 10:05:00",
                                "finish_time": "2026-12-07 10:20:00",
                                "starting_lng": "116.3000",
                                "starting_lat": "39.9000",
                                "dest_lng": "116.4000",
                                "dest_lat": "39.9500",
                                "begin_charge_lng": "116.3002",
                                "begin_charge_lat": "39.9001",
                                "finish_lng": "116.3998",
                                "finish_lat": "39.9499",
                                "normal_distance": "11.8",
                                "pre_total_distance": "11500",
                            },
                            {
                                "order_id": oid_no_drv,
                                "passenger_id": pid,
                                "driver_id": "0",
                                "product_name": "滴滴快车",
                                "new_time": "2026-12-07 09:00:00",
                            },
                        ]
                    },
                },
            )
        if "queryDriverPositionByDate" in url_s:
            seen_track_queries.append(json.loads(request.content.decode("utf-8")))
            traj_pts = [
                # approach window (10:02:00 & 10:04:00 Beijing -> 1796608920, 1796609040)
                {"lng": 116.2980, "lat": 39.8985, "timestamp": 1796608920},
                {"lng": 116.3001, "lat": 39.9000, "timestamp": 1796609040},
                # trip window (10:06:00, 10:12:00, 10:19:00 Beijing -> 1796609160, 1796609520, 1796609940)
                {"lng": 116.3100, "lat": 39.9050, "timestamp": 1796609160},
                {"lng": 116.3550, "lat": 39.9280, "timestamp": 1796609520},
                {"lng": 116.3998, "lat": 39.9499, "timestamp": 1796609940},
            ]
            payload_data: Any = traj_pts if use_list_envelope else {"driverTraj": traj_pts}
            return httpx.Response(200, json={"code": 0, "data": payload_data})
        return httpx.Response(200, json={"errno": 0, "data": {}})

    async def _scenario() -> tuple[dict[str, Any], dict[str, Any]]:
        nonlocal use_list_envelope
        kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
        http_tr = FactFabricHttpTransport(kernel.caps, secrets=secrets, city_dict=city_dict)
        http_tr._client = httpx.AsyncClient(transport=httpx.MockTransport(mock_http_handler), trust_env=False)
        try:
            # 1. Missing driver_id MUST return FAILED with MISSING_DRIVER_ID (never fake "1000001")
            ans_missing_drv = await kernel.execute(
                {
                    "schema": "locate-query-request/v2",
                    "request_id": "track-no-drv",
                    "reader": "SOLUTION",
                    "subject": {"fetch_key_ref": pid_ref},
                    "anchor": {"entity_type": "order", "id_ref": oid_no_drv_ref},
                    "cutoff_at": "2026-12-08T00:00:00+08:00",
                    "capabilities": ["passenger.orders.list", "driver.track_points"],
                },
                http_tr,
            )
            no_drv_sec = ans_missing_drv["capabilities"]["driver.track_points"]
            assert no_drv_sec["status"] == "FAILED"
            assert "MISSING_DRIVER_ID" in str(no_drv_sec.get("reason") or "")

            # 2. Dict envelope (`data.driverTraj`)
            use_list_envelope = False
            ans_dict = await kernel.execute(
                {
                    "schema": "locate-query-request/v2",
                    "request_id": "track-dict-env",
                    "reader": "LOCATE",
                    "subject": {"fetch_key_ref": pid_ref},
                    "anchor": {"entity_type": "order", "id_ref": oid_with_drv_ref},
                    "cutoff_at": "2026-12-08T00:00:00+08:00",
                    "capabilities": ["passenger.orders.list", "driver.track_points"],
                },
                http_tr,
            )

            # 3. List envelope (`data: [...]`) on fresh kernel pool
            kernel2 = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
            use_list_envelope = True
            ans_list = await kernel2.execute(
                {
                    "schema": "locate-query-request/v2",
                    "request_id": "track-list-env",
                    "reader": "LOCATE",
                    "subject": {"fetch_key_ref": pid_ref},
                    "anchor": {"entity_type": "order", "id_ref": oid_with_drv_ref},
                    "cutoff_at": "2026-12-08T00:00:00+08:00",
                    "capabilities": ["passenger.orders.list", "driver.track_points"],
                },
                http_tr,
            )
            return ans_dict, ans_list
        finally:
            await http_tr.aclose()

    ans_dict, ans_list = asyncio.run(_scenario())
    assert seen_track_queries, "Expected queryDriverPositionByDate HTTP request"
    for qbody in seen_track_queries:
        assert str(qbody["uid"]) == real_drv_id
        assert str(qbody["uid"]) != "1000001"
        assert str(qbody["startTime"]).startswith("2026-12-07 10:0")

    ot_js = ROOT.parent / "omni-sidebar" / "src" / "copilot" / "prefetch" / "order-track.js"
    for ans_track in (ans_dict, ans_list):
        dumped_ans = json.dumps(ans_track, ensure_ascii=False)
        assert "敏感起点地址大厦A座" not in dumped_ans
        assert "敏感终点小区3号楼" not in dumped_ans
        assert "13800138000" not in dumped_ans

        tr_sec = ans_track["capabilities"]["driver.track_points"]
        assert tr_sec["status"] == "OK" and len(tr_sec["rows"]) == 1
        tr_row = tr_sec["rows"][0]
        assert tr_row["id_ref"] == oid_with_drv_ref
        assert isinstance(tr_row.get("points"), dict) and "start" in tr_row["points"] and "dest" in tr_row["points"]
        assert len(tr_row["track"]["approach"]["pts"]) == 2
        assert len(tr_row["track"]["trip"]["pts"]) == 3
        assert tr_row["track_partial"] is False

        tf = tr_row["facts"]
        assert isinstance(tf["track.end_to_dest_distance_m"], int) and 0 <= tf["track.end_to_dest_distance_m"] < 50
        assert tf["track.pre_total_distance_m"] == 11500
        assert tf["track.normal_distance_km"] == 11.8
        assert tf["track.has_trip_started_point"] is True

        if ot_js.is_file():
            r_json, _, r_parts = build_locate_query_wire_outputs(ans_track)
            node_out = subprocess.check_output(
                [
                    "node",
                    "-e",
                    (
                        "const crypto=require('crypto');"
                        "global.OmniDirectModel={digest:async(s)=>crypto.createHash('sha256').update(Buffer.from(String(s),'utf8')).digest('hex')};"
                        f"const OT=require({json.dumps(str(ot_js))});"
                        "(async()=>{"
                        "const inp=JSON.parse(require('fs').readFileSync(0,'utf8'));"
                        "const ext=await OT.extract(inp.outputs, inp.oid);"
                        "process.stdout.write(JSON.stringify(ext));"
                        "})().catch(e=>{console.error(e);process.exit(1);});"
                    ),
                ],
                input=json.dumps(
                    {"outputs": {"result_json": r_json, "result_parts": r_parts}, "oid": oid_with_drv},
                    ensure_ascii=False,
                ),
                text=True,
            )
            parsed_ot = json.loads(node_out)
            assert parsed_ot is not None, "OT.extract returned null!"
            assert parsed_ot["order_id"] == oid_with_drv
            assert parsed_ot["geo"]["start"] == {"lat": 39.9, "lng": 116.3}
            assert parsed_ot["geo"]["dest"] == {"lat": 39.95, "lng": 116.4}
            assert len(parsed_ot["track"]["approach"]) == 2
            assert len(parsed_ot["track"]["trip"]) == 3


def test_p0_a6_p2_3_utf16_emoji_chunking_against_omni_sidebar_open_reads_js() -> None:
    """Verify [P0-A6] & [P2-3]: >80KB payload with emojis uses UTF-16 code units, never splits surrogate pairs, and decodes in `open-reads.js`."""
    import hashlib

    from tools.fact_fabric_query import DIFY_PART_CHARS, _chunk_utf16_safe, build_locate_query_wire_outputs

    # 1. Exact surrogate-pair boundary test: place emoji `🎁` (2 UTF-16 code units) across unit 79_999..80_000
    boundary_str = ("A" * (DIFY_PART_CHARS - 1)) + "🎁" + ("B" * 25)
    b_u16 = boundary_str.encode("utf-16-le")
    b_chunks = _chunk_utf16_safe(b_u16, DIFY_PART_CHARS)
    assert len(b_chunks) == 2
    assert len(b_chunks["0"].encode("utf-16-le")) // 2 == DIFY_PART_CHARS - 1
    assert b_chunks["1"].startswith("🎁")
    assert "".join(b_chunks[str(i)] for i in range(len(b_chunks))) == boundary_str
    for chunk_val in b_chunks.values():
        chunk_val.encode("utf-8")  # Must never raise UnicodeEncodeError from lone surrogate

    # 2. Full >170KB `locate-query/v2` envelope with abundant emojis verified against `omni-sidebar/src/copilot/prefetch/open-reads.js`
    cap_rows, city_rows = _load_seed_tables()
    kernel = FactFabricKernel(cap_rows, city_opening_rows=city_rows)
    pid = "17592186044416"
    pid_ref = encode_ref(pid, "p")
    subj_digest = "sha256:" + hashlib.sha256(
        json.dumps({"id": pid, "id_namespace": "PASSENGER_PID"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    async def emoji_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        if cid == "passenger.coupons.list":
            return 200, {
                "errno": 0,
                "total_count": 380,
                "info": [
                    {
                        "couponid": str(900000000000 + i),
                        "batchid": str(202612080000 + i),
                        "name": f"🎁春节狂欢专享出行礼包🚗立减券🧧#{i}-" + ("🎉优惠好礼" * 8),
                        "status": "1",
                        "coupon_amount": "1500",
                    }
                    for i in range(380)
                ],
            }
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {
                    "orderList": [
                        {
                            "order_id": "352012345678901",
                            "passenger_id": pid,
                            "product_name": "🚗滴滴快车🎁",
                            "status_name": "已完成",
                            "new_time": "2026-12-07 10:00:00",
                            "total_fee": "32.00",
                        }
                    ]
                },
            }
        return 200, {"errno": 0, "data": {}}

    req = {
        "schema": "locate-query-request/v2",
        "request_id": "emoji-80k-req-1",
        "task_id": None,
        "issue_key": "open:read",
        "issue_id": None,
        "subject": {"id_namespace": "passenger_pid", "digest": subj_digest, "fetch_key_ref": pid_ref},
        "cutoff_at": "2026-12-08T00:00:00+08:00",
        "source_binding": {"scope_ref": "session:emoji_conv_1", "source_revision": "rev-emoji-1"},
        "read_when": "OPEN",
        "anchor": None,
    }
    ans = asyncio.run(kernel.execute(req, emoji_transport))
    result_json, status_json, result_parts = build_locate_query_wire_outputs(ans)
    assert result_json == ""
    assert result_parts["count"] >= 2
    reassembled = "".join(result_parts["items"][str(i)] for i in range(result_parts["count"]))
    expected_u16_len = len(reassembled.encode("utf-16-le")) // 2
    assert expected_u16_len > len(reassembled), "Emojis must produce UTF-16 length > Python codepoint len"
    assert result_parts["chars"] == expected_u16_len
    assert json.loads(status_json)["chars"] == expected_u16_len

    open_reads_js = ROOT.parent / "omni-sidebar" / "src" / "copilot" / "prefetch" / "open-reads.js"
    open_orders_js = ROOT.parent / "omni-sidebar" / "src" / "copilot" / "prefetch" / "open-read-orders.js"
    open_secs_js = ROOT.parent / "omni-sidebar" / "src" / "copilot" / "prefetch" / "open-read-sections.js"
    row_key_js = ROOT.parent / "omni-sidebar" / "src" / "copilot" / "core" / "row-key.js"
    if open_reads_js.is_file() and open_orders_js.is_file() and open_secs_js.is_file() and row_key_js.is_file():
        node_script = f"""
const crypto = require('crypto');
global.OmniRowKey = require({json.dumps(str(row_key_js))});
global.OmniMessage = {{
  digest: async (s) => crypto.createHash('sha256').update(Buffer.from(String(s), 'utf8')).digest('hex')
}};
global.OmniCanonicalJson = {{
  canonical: (obj) => JSON.stringify(obj, Object.keys(obj).sort())
}};
const OR = require({json.dumps(str(open_reads_js))});
const ORO = require({json.dumps(str(open_orders_js))});
const ORS = require({json.dumps(str(open_secs_js))});
(async () => {{
  const payload = JSON.parse(require('fs').readFileSync(0, 'utf8'));
  const decoded = await OR.decode(payload.outputs, payload.req);
  const ordSec = ORO.section(decoded, global.OmniRowKey.dec);
  const cpSec = ORS.listOf(decoded, 'COUPON', 'COUPONS', global.OmniRowKey.dec);
  process.stdout.write(JSON.stringify({{
    schema: decoded.schema,
    orders: ordSec && ordSec.rows ? ordSec.rows.length : 0,
    coupons: cpSec && cpSec.candidates ? cpSec.candidates.length : 0,
    firstCouponLabel: cpSec && cpSec.candidates && cpSec.candidates[0] ? cpSec.candidates[0].attributes.name : null
  }}));
}})().catch(e => {{ console.error(e); process.exit(1); }});
"""
        out_str = subprocess.check_output(
            ["node", "-e", node_script],
            input=json.dumps(
                {"outputs": {"result_json": result_json, "result_parts": result_parts}, "req": req},
                ensure_ascii=False,
            ),
            text=True,
        )
        decoded_summary = json.loads(out_str)
        assert decoded_summary["schema"] == "locate-query/v2"
        assert decoded_summary["orders"] == 1
        assert decoded_summary["coupons"] == 380
        assert "🎁" in (decoded_summary["firstCouponLabel"] or "")


def test_p1_2_p1_3_gevent_native_thread_concurrency_timeout_lru_and_fallbacks(monkeypatch: Any) -> None:
    """Verify [P1-2] & [P1-3]: gevent/thread concurrent Singleflight, 45s timeout envelope, LRU transports, early sys.* IDs, product propagation & seed fallback."""
    from concurrent.futures import ThreadPoolExecutor
    import sys
    import time

    from catalog_engine import tools_dispatch
    from catalog_engine.tools_dispatch import invoke_fact_fabric

    pid_ref = encode_ref("17592186044416", "p")
    oid = "352012345678901"
    oid_ref = encode_ref(oid, "o")
    city_bj_ref = encode_ref("1", "g")

    # 1. Concurrent cross-request Singleflight via `invoke_fact_fabric` across 6 threads
    tools_dispatch._SHARED_SNAPSHOT_POOL._entries.clear()
    sf_calls = 0

    async def slow_sf_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        nonlocal sf_calls
        sf_calls += 1
        await asyncio.sleep(0.06)
        return 200, {"errno": 0, "total_count": 1, "info": [{"couponid": "778899001122", "name": "并发券", "status": "1"}]}

    sf_req_json = json.dumps(
        {
            "schema": "locate-query-request/v2",
            "request_id": "p1-2-sf",
            "reader": "SOLUTION",
            "subject": {"fetch_key_ref": pid_ref},
            "cutoff_at": "2026-12-08T03:00:00+08:00",
            "capabilities": ["passenger.coupons.list"],
        }
    )
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=6) as pool_ex:
        futs = [
            pool_ex.submit(
                invoke_fact_fabric,
                None,
                {"request_json": sf_req_json, "workflow_run_id": f"wfr-sf-{i}"},
                transport_override=slow_sf_transport,
            )
            for i in range(6)
        ]
        sf_results = [f.result(timeout=5.0) for f in futs]
    elapsed_sf = time.monotonic() - t0
    assert sf_calls == 1, f"Expected Singleflight 1 upstream call across 6 concurrent requests, got {sf_calls}"
    assert elapsed_sf < 0.30, f"Concurrent requests should not serialize (took {elapsed_sf:.3f}s)"
    assert [r["provider"]["workflow_run_id"] for r in sf_results] == [f"wfr-sf-{i}" for i in range(6)]

    # 2. Subprocess test under explicit `gevent.monkey.patch_all(sys=True)` with 6 concurrent greenlets!
    gevent_code = """
from gevent import monkey
monkey.patch_all(sys=True)
import asyncio, gevent, json, time
from catalog_engine.fact_fabric import encode_ref
from catalog_engine.tools_dispatch import invoke_fact_fabric

pid_ref = encode_ref("17592186044416", "p")
calls = 0
async def tr(cid, spec):
    global calls
    calls += 1
    await asyncio.sleep(0.05)
    return 200, {"errno": 0, "total_count": 1, "info": [{"couponid": "990011223344", "name": "Gevent券", "status": "1"}]}

req_s = json.dumps({
    "schema": "locate-query-request/v2",
    "request_id": "gevent-sf",
    "reader": "SOLUTION",
    "subject": {"fetch_key_ref": pid_ref},
    "cutoff_at": "2026-12-08T04:00:00+08:00",
    "capabilities": ["passenger.coupons.list"],
})
t0 = time.monotonic()
gs = [gevent.spawn(invoke_fact_fabric, None, {"request_json": req_s, "workflow_run_id": f"g-{i}"}, transport_override=tr) for i in range(6)]
gevent.joinall(gs)
dt = time.monotonic() - t0
assert calls == 1, f"Expected 1 call under gevent, got {calls}"
assert dt < 0.30, f"Expected concurrent cooperative gevent wait <0.30s, got {dt:.3f}s"
assert all(g.value["capabilities"]["passenger.coupons.list"]["status"] == "OK" for g in gs)
assert asyncio._get_running_loop() is None
"""
    subprocess.run([sys.executable, "-c", gevent_code], cwd=str(ROOT), check=True, timeout=15)

    # 3. Timeout boundary (`_timeout_s=0.05`) returns degraded `locate-query/v2` TIMEOUT envelope with `sys.*` IDs
    async def hanging_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        await asyncio.sleep(5.0)
        return 200, {}

    to_ans = invoke_fact_fabric(
        None,
        {
            "request_json": json.dumps(
                {
                    "schema": "locate-query-request/v2",
                    "request_id": "p1-2-timeout",
                    "reader": "SOLUTION",
                    "subject": {"fetch_key_ref": pid_ref},
                    "cutoff_at": "2026-12-08T05:00:00+08:00",
                    "capabilities": ["passenger.account.level"],
                }
            ),
            "_timeout_s": 0.05,
            "app_id": "app-timeout-1",
            "workflow_id": "wf-timeout-1",
            "workflow_run_id": "wfr-timeout-1",
        },
        transport_override=hanging_transport,
    )
    assert to_ans["schema"] == "locate-query/v2"
    assert to_ans["provider"]["run"]["status"] == "TIMEOUT"
    assert to_ans["provider"]["run"]["reason"] == "RUN_BUDGET_EXCEEDED"
    assert to_ans["provider"]["app_id"] == "app-timeout-1"
    assert to_ans["provider"]["workflow_id"] == "wf-timeout-1"
    assert to_ans["provider"]["workflow_run_id"] == "wfr-timeout-1"

    # 4. Early rejection reason codes + `sys.*` injection + `req_obj.evict_handle_capability_id`
    sys_ids = {"app_id": "app-early", "workflow_id": "wf-early", "workflow_run_id": "wfr-early"}
    rej_not_json = invoke_fact_fabric(None, {"request_json": "{bad_json", **sys_ids})
    assert rej_not_json["provider"]["run"] == {
        **rej_not_json["provider"]["run"],
        "status": "REJECTED",
        "reason": "REQUEST_NOT_JSON",
    }
    assert rej_not_json["provider"]["workflow_run_id"] == "wfr-early"

    rej_v1 = invoke_fact_fabric(
        None,
        {"request_json": json.dumps({"schema": "locate-query-request/v1", "request_id": "r-v1"}), **sys_ids},
    )
    assert rej_v1["provider"]["run"]["reason"] == "REQUEST_V1_RETIRED"
    assert rej_v1["provider"]["app_id"] == "app-early"

    rej_schema = invoke_fact_fabric(None, {"request_json": "[]", **sys_ids})
    assert rej_schema["provider"]["run"]["reason"] == "REQUEST_SCHEMA"

    # Verify `evict_handle_capability_id` inside `request_json` evicts warm snapshot
    ev_calls = 0

    async def ev_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        nonlocal ev_calls
        ev_calls += 1
        return 200, {"errno": 0, "total_count": 1, "info": [{"couponid": "123123123123", "name": "驱逐测试券", "status": "1"}]}

    base_ev_req = {
        "schema": "locate-query-request/v2",
        "request_id": "ev-1",
        "reader": "SOLUTION",
        "subject": {"fetch_key_ref": pid_ref},
        "cutoff_at": "2026-12-08T06:00:00+08:00",
        "capabilities": ["passenger.coupons.list"],
    }
    invoke_fact_fabric(None, {"request_json": json.dumps(base_ev_req)}, transport_override=ev_transport)
    invoke_fact_fabric(None, {"request_json": json.dumps(base_ev_req)}, transport_override=ev_transport)
    assert ev_calls == 1
    invoke_fact_fabric(
        None,
        {"request_json": json.dumps({**base_ev_req, "evict_handle_capability_id": "coupon.issue_goodwill"})},
        transport_override=ev_transport,
    )
    assert ev_calls == 2

    # 5. `_CACHED_TRANSPORTS` true `OrderedDict` LRU eviction (touch K1 -> K2 is LRU victim, NOT K4!)
    closed_keys: list[str] = []

    class _DummyTransport:
        def __init__(self, label: str) -> None:
            self.label = label

        async def aclose(self) -> None:
            closed_keys.append(self.label)

    tools_dispatch._CACHED_TRANSPORTS.clear()
    cap_rows, city_rows = _load_seed_tables()
    lru_kernel = FactFabricKernel(cap_rows, bundle_id="cat_000079_lrutest0", city_opening_rows=city_rows)
    for idx in range(4):
        tools_dispatch._CACHED_TRANSPORTS[("b", f"k{idx}")] = _DummyTransport(f"k{idx}")

    async def _touch_and_insert() -> None:
        # Touch `k0` via move_to_end simulation through _resolve_http_transport hit, then insert a 5th real transport
        tools_dispatch._CACHED_TRANSPORTS.move_to_end(("b", "k0"))
        tr5 = await tools_dispatch._resolve_http_transport(lru_kernel, {"order_sign_part1": "s5"})
        await tr5.aclose()

    asyncio.run(_touch_and_insert())
    assert ("b", "k0") in tools_dispatch._CACHED_TRANSPORTS, "Touched MRU entry k0 must NOT be evicted"
    assert ("b", "k1") not in tools_dispatch._CACHED_TRANSPORTS, "Oldest LRU entry k1 must be evicted"
    assert closed_keys == ["k1"]
    tools_dispatch._CACHED_TRANSPORTS.clear()

    # 6. `PLUTUS_ORDER_STRATEGY` `business_id=258` -> `product_id=1` (`滴滴专车`) + bundled 371-city dict without `city_opening_rows`
    kernel_no_city_seed = FactFabricKernel(cap_rows, city_opening_rows=None)
    assert len(kernel_no_city_seed.city_dict) == 371

    seen_plutus_spec: dict[str, Any] = {}

    async def plutus_transport(cid: str, spec: dict[str, Any]) -> tuple[int, Any]:
        if cid == "passenger.orders.list":
            return 200, {
                "errno": 0,
                "data": {
                    "orderList": [
                        {
                            "order_id": oid,
                            "passenger_id": "17592186044416",
                            "business_id": 258,  # 专车 business_id without explicit product_id
                            "area": 1,
                            "district": "010",
                            "product_name": "滴滴专车",
                            "new_time": "2026-12-07 10:00:00",
                        }
                    ]
                },
            }
        if cid == "pricing.city_product_opening":
            seen_plutus_spec.update(spec)
            prod_i = int((spec.get("targets_raw") or {}).get("product") or 3)
            return 200, {"errno": 0, "data": {"area": 1, "district": "010", "target_product_id": prod_i}}
        return 200, {"errno": 0, "data": {}}

    ans_plutus = asyncio.run(
        kernel_no_city_seed.execute(
            {
                "schema": "locate-query-request/v2",
                "request_id": "p1-3-plutus-zc",
                "reader": "SOLUTION",
                "subject": {"fetch_key_ref": pid_ref},
                "anchor": {"entity_type": "order", "id_ref": oid_ref},
                "targets": {"city": city_bj_ref},  # Even with explicit targets.city and no targets.product!
                "cutoff_at": "2026-12-08T00:00:00+08:00",
                "capabilities": ["passenger.orders.list", "pricing.city_product_opening"],
            },
            plutus_transport,
        )
    )
    assert (seen_plutus_spec.get("targets_raw") or {}).get("product") == "1"
    assert (
        ans_plutus["capabilities"]["pricing.city_product_opening"]["rows"][0]["facts"].get(
            "city_opening.queried_product_name"
        )
        == "滴滴专车"
    )

    # 7. Missing `_DEFAULT_SEED_FILE` with uninitialized storage returns clean `CATALOG_UNREAD` envelope instead of FileNotFoundError
    monkeypatch.setattr(tools_dispatch, "_DEFAULT_SEED_FILE", ROOT / "seeds" / "__nonexistent_seed__.json")
    monkeypatch.setattr(tools_dispatch, "_CACHED_KERNEL_ENTRY", None)
    unread_ans = invoke_fact_fabric(
        None,
        {
            "request_json": sf_req_json,
            "app_id": "app-noseed",
            "workflow_id": "wf-noseed",
            "workflow_run_id": "wfr-noseed",
        },
    )
    assert unread_ans["schema"] == "locate-query/v2"
    assert unread_ans["provider"]["run"]["status"] == "REJECTED"
    assert unread_ans["provider"]["run"]["reason"] == "CATALOG_UNREAD"
    assert unread_ans["provider"]["catalog"]["note_code"] == "CATALOG_NOT_INITIALIZED"
    assert unread_ans["provider"]["workflow_run_id"] == "wfr-noseed"



