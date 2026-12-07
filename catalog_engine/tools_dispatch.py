"""Unified dispatcher for brianhu/data_catalog 1.2.0 tools and Dify HTTP Endpoint."""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
import re
import threading
import time
from typing import Any

from catalog_engine.fact_fabric import (
    EphemeralFactSnapshotPool,
    FactFabricKernel,
)
from catalog_engine.query import (
    build_reference_snapshot,
    filter_query,
    lookup_row,
    sql_query,
)
from catalog_engine.store import CatalogError, CatalogStore, _require
from catalog_engine.unique_guard import DEFAULT_TTL_SECONDS, IssueUniqueGuard

APP_ID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)

FACT_FABRIC_SECRET_KEYS: tuple[str, ...] = (
    "worksheet_caller",
    "worksheet_auth",
    "worksheet_read",
    "order_sign_part1",
    "order_sign_part2",
    "track_sign_part1",
    "track_sign_part2",
    "cashier_es_auth",
    "refund_sign_key",
    "easterly_comp_auth",
    "dibot_sign_key",
)

_FABRIC_LOCK = threading.Lock()
_FABRIC_EXEC_LOCK = threading.Lock()
_FABRIC_LOOP: asyncio.AbstractEventLoop | None = None
_SHARED_SNAPSHOT_POOL = EphemeralFactSnapshotPool(
    max_bytes=64 * 1024 * 1024, default_ttl_s=120
)
_CACHED_KERNEL_ENTRY: tuple[str, str, FactFabricKernel] | None = None
_CACHED_TRANSPORTS: dict[tuple[str, str], Any] = {}
_DEFAULT_SEED_FILE = Path(__file__).resolve().parents[1] / "seeds" / "master_catalog_v1.json"

_ADMIN_WRITE_OPS = {
    "TABLE_UPSERT",
    "ROW_UPSERT",
    "ROW_DELETE",
    "TABLE_DELETE",
    "ROLLBACK",
    "IMPORT_SNAPSHOT",
    "GC_APPLY",
    "PURGE_EXPIRED",
}


def _parse_json(
    val: Any,
    name: str,
    *,
    allow_none: bool = True,
    expect: type | tuple[type, ...] | None = None,
) -> Any:
    if val is None or (isinstance(val, str) and val.strip() == ""):
        if allow_none:
            return None
        raise CatalogError("PARAM_REQUIRED", f"Parameter {name!r} is required.")
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
        except ValueError as exc:
            raise CatalogError(
                "PARAM_JSON_INVALID", f"Parameter {name!r} is invalid JSON: {exc}"
            ) from exc
    else:
        parsed = val
    if expect is not None:
        _require(
            isinstance(parsed, expect),
            "PARAM_TYPE_INVALID",
            f"Parameter {name!r} has wrong type {type(parsed).__name__}.",
        )
    return parsed


def _parse_int(val: Any, name: str, *, default: int | None = None) -> int | None:
    if val is None or (isinstance(val, str) and val.strip() == ""):
        return default
    if isinstance(val, bool):
        raise CatalogError(
            "PARAM_TYPE_INVALID", f"Parameter {name!r} must be an integer, got bool."
        )
    try:
        return int(val)
    except (TypeError, ValueError) as exc:
        raise CatalogError(
            "PARAM_TYPE_INVALID", f"Parameter {name!r} must be an integer: {exc}"
        ) from exc


def _err(exc: CatalogError) -> dict[str, Any]:
    return {"status": "FAILED", "status_code": exc.status_code, "error": exc.to_dict()}


def _check_admin_app(credentials: dict[str, Any] | None, app_id: str | None) -> None:
    creds = credentials if isinstance(credentials, dict) else {}
    maint = creds.get("maintenance_app_id")
    if isinstance(maint, str) and APP_ID_RE.fullmatch(maint):
        _require(
            app_id == maint,
            "ADMIN_APP_FORBIDDEN",
            "Write operations on data_catalog are restricted to the configured maintenance_app_id.",
            status_code=403,
        )


def invoke_lookup(storage: Any, params: dict[str, Any]) -> dict[str, Any]:
    try:
        table = str(params.get("table") or "").strip()
        _require(bool(table), "PARAM_REQUIRED", "table is required.")
        raw_key = (
            params.get("key_json")
            if params.get("key_json") is not None
            else params.get("key")
        )
        key = _parse_json(raw_key, "key_json", allow_none=False, expect=dict)
        bundle_id = str(params.get("bundle_id") or "").strip() or None
        return lookup_row(CatalogStore(storage), table, key, bundle_id=bundle_id)
    except CatalogError as exc:
        return _err(exc)


def invoke_query(storage: Any, params: dict[str, Any]) -> dict[str, Any]:
    try:
        mode = str(params.get("mode") or "FILTER").strip().upper()
        _require(
            mode in ("FILTER", "SQL"),
            "INVALID_MODE",
            f"mode must be FILTER or SQL, got {mode!r}.",
        )
        limit = _parse_int(params.get("limit"), "limit", default=100) or 100
        offset = _parse_int(params.get("offset"), "offset", default=0) or 0
        bundle_id = str(params.get("bundle_id") or "").strip() or None
        store = CatalogStore(storage)

        if mode == "SQL":
            sql = str(params.get("sql") or "").strip()
            raw_sp = (
                params.get("sql_params_json")
                if params.get("sql_params_json") is not None
                else params.get("sql_params")
            )
            sql_params = _parse_json(
                raw_sp,
                "sql_params_json",
                allow_none=True,
                expect=(dict, list),
            )
            raw_tables = (
                params.get("tables_json")
                if params.get("tables_json") is not None
                else params.get("tables")
            )
            tables = _parse_json(
                raw_tables, "tables_json", allow_none=True, expect=list
            )
            return sql_query(
                store,
                sql,
                params=sql_params,
                tables=tables,
                limit=limit,
                bundle_id=bundle_id,
            )

        table = str(params.get("table") or "").strip()
        _require(bool(table), "PARAM_REQUIRED", "table is required when mode=FILTER.")
        raw_where = (
            params.get("where_json")
            if params.get("where_json") is not None
            else params.get("where")
        )
        where = _parse_json(raw_where, "where_json", allow_none=True, expect=dict)
        raw_sel = (
            params.get("select_json")
            if params.get("select_json") is not None
            else params.get("select")
        )
        select = _parse_json(raw_sel, "select_json", allow_none=True, expect=list)
        order_by = str(params.get("order_by") or "").strip() or None
        return filter_query(
            store,
            table,
            where=where,
            select=select,
            order_by=order_by,
            limit=limit,
            offset=offset,
            bundle_id=bundle_id,
        )
    except CatalogError as exc:
        return _err(exc)


def invoke_schema(storage: Any, params: dict[str, Any]) -> dict[str, Any]:
    try:
        op = str(params.get("op") or "LIST_TABLES").strip().upper()
        bundle_id = str(params.get("bundle_id") or "").strip() or None
        store = CatalogStore(storage)
        if op == "LIST_TABLES":
            return {"status": "SUCCEEDED", **store.list_tables(bundle_id=bundle_id)}
        if op == "DESCRIBE_TABLE":
            table = str(params.get("table") or "").strip()
            _require(
                bool(table), "PARAM_REQUIRED", "table is required for DESCRIBE_TABLE."
            )
            loaded = store.load_table(table, bundle_id=bundle_id)
            doc = loaded["doc"]
            return {
                "status": "SUCCEEDED",
                "table": table,
                "bundle_id": loaded["bundle_id"],
                "table_sha256": loaded["sha256"],
                "description": doc.get("description", ""),
                "primary_key": doc["primary_key"],
                "unique_indexes": doc.get("unique_indexes", []),
                "columns": doc["columns"],
                "row_count": len(doc["rows"]),
            }
        if op == "REFERENCE_SNAPSHOT":
            return build_reference_snapshot(store, bundle_id=bundle_id)
        raise CatalogError("INVALID_OP", f"Unsupported catalog_schema op {op!r}.")
    except CatalogError as exc:
        return _err(exc)


def invoke_unique_guard(storage: Any, params: dict[str, Any]) -> dict[str, Any]:
    try:
        op = str(params.get("op") or "CHECK").strip().upper()
        guard = IssueUniqueGuard(storage)
        if op == "STATS":
            return guard.stats()
        if op == "PURGE_EXPIRED":
            raw_ns = params.get("namespace")
            ns_opt = (
                str(raw_ns).strip()
                if raw_ns is not None and str(raw_ns).strip()
                else None
            )
            lim = _parse_int(params.get("limit"), "limit", default=256) or 256
            return guard.purge_expired(ns_opt, limit=lim)
        ns = str(params.get("namespace") or "issue").strip()
        raw_key = (
            params.get("unique_key_json")
            if params.get("unique_key_json") is not None
            else params.get("unique_key")
        )
        if (
            isinstance(raw_key, str)
            and raw_key.strip()
            and not raw_key.strip().startswith(("{", "[", '"'))
        ):
            ukey: Any = raw_key.strip()
        else:
            ukey = _parse_json(raw_key, "unique_key_json", allow_none=False)
        if op == "CHECK":
            return guard.check(ns, ukey)
        if op in ("CLAIM", "ACQUIRE"):
            ttl = (
                _parse_int(
                    params.get("ttl_seconds"),
                    "ttl_seconds",
                    default=DEFAULT_TTL_SECONDS,
                )
                or DEFAULT_TTL_SECONDS
            )
            owner_id = str(params.get("owner_id") or "").strip()
            raw_meta = (
                params.get("metadata_json")
                if params.get("metadata_json") is not None
                else params.get("metadata")
            )
            meta = _parse_json(
                raw_meta,
                "metadata_json",
                allow_none=True,
                expect=dict,
            )
            return guard.claim(
                ns, ukey, owner_id=owner_id, ttl_seconds=ttl, metadata=meta
            )
        if op == "RELEASE":
            return guard.release(ns, ukey)
        raise CatalogError("INVALID_OP", f"Unsupported catalog_unique_guard op {op!r}.")
    except CatalogError as exc:
        return _err(exc)


def invoke_admin(
    storage: Any,
    params: dict[str, Any],
    *,
    credentials: dict[str, Any] | None = None,
    app_id: str | None = None,
) -> dict[str, Any]:
    try:
        op = str(params.get("op") or "STATUS").strip().upper()
        if op in _ADMIN_WRITE_OPS:
            _check_admin_app(credentials, app_id)
        store = CatalogStore(storage)
        payload = (
            _parse_json(
                params.get("payload_json"), "payload_json", allow_none=True, expect=dict
            )
            or {}
        )
        actor = str(
            params.get("actor_id") or payload.get("actor_id") or "operator"
        ).strip()
        exp_raw = params.get("expected_seq")
        if exp_raw is None or exp_raw == "":
            exp_raw = payload.get("expected_seq")
        exp_seq = _parse_int(exp_raw, "expected_seq", default=None)

        if op == "STATUS":
            return {"status": "SUCCEEDED", "status_code": 200, "result": store.status()}
        if op == "HISTORY":
            lim = _parse_int(payload.get("limit"), "limit", default=50) or 50
            return {
                "status": "SUCCEEDED",
                "status_code": 200,
                "result": {"history": store.history(lim)},
            }
        if op == "TABLE_UPSERT":
            doc = (
                payload.get("doc") if isinstance(payload.get("doc"), dict) else payload
            )
            res = store.table_upsert(
                doc,
                actor=actor,
                summary=str(payload.get("summary") or ""),
                expected_seq=exp_seq,
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "ROW_UPSERT":
            tname = str(payload.get("table") or "").strip()
            rows = payload.get("rows")
            _require(
                bool(tname) and isinstance(rows, list),
                "PARAM_REQUIRED",
                "ROW_UPSERT requires payload_json.{table, rows}.",
            )
            res = store.row_upsert(
                tname,
                rows,
                actor=actor,
                summary=str(payload.get("summary") or ""),
                expected_seq=exp_seq,
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "ROW_DELETE":
            tname = str(payload.get("table") or "").strip()
            key_or_keys = (
                payload.get("keys")
                if payload.get("keys") is not None
                else payload.get("key")
            )
            _require(
                bool(tname) and isinstance(key_or_keys, (dict, list)),
                "PARAM_REQUIRED",
                "ROW_DELETE requires payload_json.{table, key} (or keys).",
            )
            res = store.row_delete(
                tname,
                key_or_keys,
                actor=actor,
                summary=str(payload.get("summary") or ""),
                expected_seq=exp_seq,
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "TABLE_DELETE":
            tname = str(payload.get("table") or "").strip()
            _require(
                bool(tname),
                "PARAM_REQUIRED",
                "TABLE_DELETE requires payload_json.table.",
            )
            res = store.table_delete(
                tname,
                actor=actor,
                summary=str(payload.get("summary") or ""),
                expected_seq=exp_seq,
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "ROLLBACK":
            tbid = str(payload.get("target_bundle_id") or "").strip()
            _require(
                bool(tbid),
                "PARAM_REQUIRED",
                "ROLLBACK requires payload_json.target_bundle_id.",
            )
            res = store.rollback(
                tbid,
                actor=actor,
                reason=str(payload.get("reason") or ""),
                expected_seq=exp_seq,
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "EXPORT_SNAPSHOT":
            res = store.export_snapshot(bundle_id=payload.get("bundle_id"))
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "IMPORT_SNAPSHOT":
            exp_doc = (
                payload.get("export")
                if isinstance(payload.get("export"), dict)
                else payload
            )
            res = store.import_snapshot(
                exp_doc, actor=actor, summary=str(payload.get("summary") or "")
            )
            return {"status": "SUCCEEDED", "status_code": 200, "result": res}
        if op == "GC_PLAN":
            keep = (
                _parse_int(payload.get("keep_bundles"), "keep_bundles", default=30)
                or 30
            )
            return {
                "status": "SUCCEEDED",
                "status_code": 200,
                "result": store.gc_plan(keep_bundles=keep),
            }
        if op == "GC_APPLY":
            plan_sha = str(payload.get("plan_sha256") or "").strip()
            _require(
                bool(plan_sha),
                "PARAM_REQUIRED",
                "GC_APPLY requires payload_json.plan_sha256.",
            )
            keep = (
                _parse_int(payload.get("keep_bundles"), "keep_bundles", default=30)
                or 30
            )
            return {
                "status": "SUCCEEDED",
                "status_code": 200,
                "result": store.gc_apply(keep_bundles=keep, plan_sha256=plan_sha),
            }
        if op == "PURGE_EXPIRED":
            raw_ns = payload.get("namespace")
            ns_opt = (
                str(raw_ns).strip()
                if raw_ns is not None and str(raw_ns).strip()
                else None
            )
            lim = _parse_int(payload.get("limit"), "limit", default=256) or 256
            return {
                "status": "SUCCEEDED",
                "status_code": 200,
                "result": IssueUniqueGuard(storage).purge_expired(ns_opt, limit=lim),
            }
        raise CatalogError("INVALID_ADMIN_OP", f"Unsupported catalog_admin op {op!r}.")
    except CatalogError as exc:
        return _err(exc)


def _get_fabric_loop() -> asyncio.AbstractEventLoop:
    """Return a reusable non-closed event loop without parking `run_forever()` on gevent's OS thread."""
    global _FABRIC_LOOP
    with _FABRIC_LOCK:
        if _FABRIC_LOOP is None or _FABRIC_LOOP.is_closed():
            _FABRIC_LOOP = asyncio.new_event_loop()
        return _FABRIC_LOOP


def _collect_fabric_secrets(
    params: dict[str, Any], credentials: dict[str, Any] | None
) -> dict[str, str]:
    merged: dict[str, str] = {}
    creds = credentials if isinstance(credentials, dict) else {}
    for k in FACT_FABRIC_SECRET_KEYS:
        for cand in (params.get(k), params.get(k.upper()), creds.get(k), creds.get(k.upper())):
            if isinstance(cand, str):
                s = cand.strip()
                if s and not s.startswith("{{#") and s != "[__HIDDEN__]":
                    merged[k] = s
                    merged[k.upper()] = s
                    break
    return merged


def _get_or_build_fabric_kernel(
    storage: Any, pinned_bundle_id: str | None = None
) -> FactFabricKernel:
    global _CACHED_KERNEL_ENTRY
    store = CatalogStore(storage) if storage is not None else None
    loaded_cap: dict[str, Any] | None = None
    city_rows: list[dict[str, Any]] = []
    bundle_id = "cat_000078_db9c3777"
    cap_sha = ""

    if store is not None:
        try:
            listing = store.list_tables(bundle_id=pinned_bundle_id)
            tbl_map = {t["table"]: t for t in (listing.get("tables") or []) if isinstance(t, dict) and t.get("table")}
            if "capability_catalog" in tbl_map:
                bundle_id = str(listing.get("bundle_id") or bundle_id)
                cap_sha = str(tbl_map["capability_catalog"].get("sha256") or "")
                with _FABRIC_LOCK:
                    if (
                        _CACHED_KERNEL_ENTRY is not None
                        and _CACHED_KERNEL_ENTRY[0] == bundle_id
                        and _CACHED_KERNEL_ENTRY[1] == cap_sha
                    ):
                        return _CACHED_KERNEL_ENTRY[2]
                loaded_cap = store.load_table("capability_catalog", bundle_id=bundle_id)
                if "city_pricing_opening_catalog" in tbl_map:
                    city_doc = store.load_table("city_pricing_opening_catalog", bundle_id=bundle_id)
                    city_rows = list((city_doc.get("doc") or {}).get("rows") or [])
        except CatalogError:
            loaded_cap = None

    if loaded_cap is not None:
        cap_rows = list((loaded_cap.get("doc") or {}).get("rows") or [])
        cap_sha = str(loaded_cap.get("sha256") or cap_sha)
    else:
        with _FABRIC_LOCK:
            if _CACHED_KERNEL_ENTRY is not None and _CACHED_KERNEL_ENTRY[0] == "seed_fallback":
                return _CACHED_KERNEL_ENTRY[2]
        seed_doc = json.loads(_DEFAULT_SEED_FILE.read_text(encoding="utf-8"))
        by_t = {t["table"]: t for t in (seed_doc.get("tables") or []) if isinstance(t, dict) and t.get("table")}
        cap_rows = list((by_t.get("capability_catalog") or {}).get("rows") or [])
        city_rows = list((by_t.get("city_pricing_opening_catalog") or {}).get("rows") or [])
        bundle_id = "seed_fallback"
        cap_sha = hashlib.sha256(
            json.dumps(cap_rows, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()

    kernel = FactFabricKernel(
        cap_rows,
        bundle_id=bundle_id if bundle_id != "seed_fallback" else "cat_000078_seed0000",
        content_sha256=cap_sha,
        city_opening_rows=city_rows,
        snapshot_pool=_SHARED_SNAPSHOT_POOL,
    )
    with _FABRIC_LOCK:
        _CACHED_KERNEL_ENTRY = (bundle_id, cap_sha, kernel)
    return kernel


async def _resolve_http_transport(
    kernel: FactFabricKernel, secrets: dict[str, str]
) -> Any:
    from catalog_engine.http_transport import FactFabricHttpTransport  # noqa: PLC0415

    sec_fp = hashlib.sha256(
        json.dumps(secrets, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    cache_key = (kernel.bundle_id, sec_fp)
    existing = _CACHED_TRANSPORTS.get(cache_key)
    if existing is not None:
        return existing

    while len(_CACHED_TRANSPORTS) >= 4:
        _, victim = _CACHED_TRANSPORTS.popitem()
        if hasattr(victim, "aclose"):
            try:
                await victim.aclose()
            except Exception:  # noqa: BLE001
                pass

    transport = FactFabricHttpTransport(
        kernel.caps, secrets=secrets, city_dict=kernel.city_dict
    )
    _CACHED_TRANSPORTS[cache_key] = transport
    return transport


def invoke_fact_fabric(
    storage: Any,
    params: dict[str, Any],
    *,
    credentials: dict[str, Any] | None = None,
    transport_override: Any = None,
) -> dict[str, Any]:
    """Execute a `locate-query-request/v2` graph request on the persistent async loop."""
    pinned_bundle = str(params.get("bundle_id") or "").strip() or None
    kernel = _get_or_build_fabric_kernel(storage, pinned_bundle_id=pinned_bundle)

    raw_req = params.get("request_json")
    try:
        req_obj = _parse_json(raw_req, "request_json", allow_none=False, expect=dict)
    except CatalogError as exc:
        return kernel._rejected_envelope({}, exc.code, int(time.time() * 1000))

    raw_snap = params.get("anchor_snapshot_json")
    if raw_snap is not None and not (isinstance(raw_snap, str) and not raw_snap.strip()):
        try:
            snap_obj = _parse_json(raw_snap, "anchor_snapshot_json", allow_none=True, expect=dict)
            if isinstance(snap_obj, dict) and "anchor_snapshot" not in req_obj:
                req_obj = dict(req_obj, anchor_snapshot=snap_obj)
        except CatalogError:
            return kernel._rejected_envelope(
                req_obj, "ANCHOR_SNAPSHOT_INVALID", int(time.time() * 1000)
            )

    evict_hid = str(params.get("evict_handle_capability_id") or "").strip()
    if evict_hid:
        subj_ref = str(
            ((req_obj.get("subject") or {}) if isinstance(req_obj.get("subject"), dict) else {}).get(
                "fetch_key_ref"
            )
            or ""
        ).strip()
        if subj_ref:
            kernel.evict_on_write_handle(subj_ref, evict_hid)

    secrets = _collect_fabric_secrets(params, credentials)

    async def _coro() -> dict[str, Any]:
        transport = transport_override
        if transport is None:
            transport = await _resolve_http_transport(kernel, secrets)
        ans = await kernel.execute(req_obj, transport)
        prov = ans.get("provider")
        if isinstance(prov, dict):
            for pk in ("app_id", "workflow_id", "workflow_run_id"):
                pv = params.get(pk)
                if isinstance(pv, str) and pv.strip() and not pv.strip().startswith("{{#"):
                    prov[pk] = pv.strip()[:64]
        return ans

    with _FABRIC_EXEC_LOCK:
        loop = _get_fabric_loop()
        return loop.run_until_complete(asyncio.wait_for(_coro(), timeout=45.0))
