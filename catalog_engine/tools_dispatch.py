"""Unified dispatcher for brianhu/data_catalog 1.2.1 tools and Dify HTTP Endpoint."""

from __future__ import annotations

import _thread
import asyncio
from collections import OrderedDict
import concurrent.futures
import hashlib
import json
from pathlib import Path
import re
import threading
import time
from typing import Any

try:
    import gevent as _gevent  # type: ignore[import-untyped]
    from gevent import monkey as _gevent_monkey  # type: ignore[import-untyped]
except Exception:  # noqa: BLE001
    _gevent = None  # type: ignore[assignment]
    _gevent_monkey = None  # type: ignore[assignment]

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

def _is_gevent_patched() -> bool:
    return bool(
        _gevent is not None
        and _gevent_monkey is not None
        and (
            _gevent_monkey.is_module_patched("_thread")
            or _gevent_monkey.is_module_patched("threading")
        )
    )


def _get_native_thread_primitives() -> tuple[Any, Any]:
    """Return true POSIX/OS `(start_new_thread, allocate_lock)` bypassing gevent's greenlet patch."""
    if _gevent_monkey is not None:
        return (
            _gevent_monkey.get_original("_thread", "start_new_thread"),
            _gevent_monkey.get_original("_thread", "allocate_lock"),
        )
    return _thread.start_new_thread, _thread.allocate_lock


_, _INIT_NATIVE_LOCK_FN = _get_native_thread_primitives()
_FABRIC_LOCK = _INIT_NATIVE_LOCK_FN()
_FABRIC_LOOP_LOCK = _INIT_NATIVE_LOCK_FN()
_FABRIC_FALLBACK_EXEC_LOCK = threading.Lock()
_FABRIC_LOOP: asyncio.AbstractEventLoop | None = None
_FABRIC_LOOP_RUNNING = False
_FABRIC_BG_DISABLED = False
DEFAULT_FABRIC_TIMEOUT_S = 45.0
_MAX_CACHED_TRANSPORTS = 4
_SHARED_SNAPSHOT_POOL = EphemeralFactSnapshotPool(
    max_bytes=64 * 1024 * 1024, default_ttl_s=120
)
_CACHED_KERNEL_ENTRY: tuple[str, str, str, FactFabricKernel] | None = None
_CACHED_TRANSPORTS: OrderedDict[tuple[str, str], Any] = OrderedDict()
_DEFAULT_SEED_FILE = Path(__file__).resolve().parents[1] / "seeds" / "master_catalog_v1.json"
_VALUE_LABEL_SEED_FILE = Path(__file__).resolve().parents[1] / "seeds" / "fact_value_label_catalog_v1.json"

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


def _ensure_fabric_loop() -> tuple[asyncio.AbstractEventLoop, bool]:
    """Ensure a persistent detached native OS daemon thread runs `_FABRIC_LOOP.run_forever()`."""
    global _FABRIC_LOOP, _FABRIC_LOOP_RUNNING, _FABRIC_BG_DISABLED
    start_native_thread, alloc_native_lock = _get_native_thread_primitives()
    with _FABRIC_LOOP_LOCK:
        if (
            not _FABRIC_BG_DISABLED
            and _FABRIC_LOOP_RUNNING
            and _FABRIC_LOOP is not None
            and not _FABRIC_LOOP.is_closed()
            and _FABRIC_LOOP.is_running()
        ):
            return _FABRIC_LOOP, True

        if _FABRIC_BG_DISABLED:
            if _FABRIC_LOOP is None or _FABRIC_LOOP.is_closed():
                _FABRIC_LOOP = asyncio.new_event_loop()
            return _FABRIC_LOOP, False

        ready_lock = alloc_native_lock()
        ready_lock.acquire()
        loop_box: list[asyncio.AbstractEventLoop] = []
        err_box: list[BaseException] = []

        def _loop_worker() -> None:
            global _FABRIC_LOOP_RUNNING
            try:
                # Instantiate event loop INSIDE the native OS thread so its selector/hub
                # never binds to gevent's main-thread hub and never sets running_loop on main thread.
                lp = asyncio.new_event_loop()
                asyncio.set_event_loop(lp)
                loop_box.append(lp)
                _FABRIC_LOOP_RUNNING = True
                lp.call_soon(ready_lock.release)
                lp.run_forever()
            except BaseException as exc:  # noqa: BLE001
                err_box.append(exc)
                try:
                    ready_lock.release()
                except RuntimeError:
                    pass
            finally:
                _FABRIC_LOOP_RUNNING = False

        try:
            start_native_thread(_loop_worker, ())
            if ready_lock.acquire(timeout=2.0):
                ready_lock.release()
            if loop_box and not err_box:
                _FABRIC_LOOP = loop_box[0]
                return _FABRIC_LOOP, True
        except (RuntimeError, OSError):
            pass

        _FABRIC_BG_DISABLED = True
        _FABRIC_LOOP_RUNNING = False
        _FABRIC_LOOP = asyncio.new_event_loop()
        return _FABRIC_LOOP, False


def _get_fabric_loop() -> asyncio.AbstractEventLoop:
    """Return the active FactFabric asyncio event loop."""
    loop, _ = _ensure_fabric_loop()
    return loop


def _run_fabric_coro(coro: Any, *, timeout_s: float = DEFAULT_FABRIC_TIMEOUT_S) -> dict[str, Any]:
    """Submit `coro` to the background native asyncio thread and wait cooperatively under gevent."""
    loop, is_bg = _ensure_fabric_loop()
    if is_bg:
        fut = asyncio.run_coroutine_threadsafe(coro, loop)
        if _is_gevent_patched():
            deadline = time.monotonic() + timeout_s
            delay = 0.0005
            while not fut.done():
                if time.monotonic() >= deadline:
                    fut.cancel()
                    raise TimeoutError("RUN_BUDGET_EXCEEDED")
                _gevent.sleep(delay)
                if delay < 0.005:
                    delay = min(0.005, delay * 1.5)
            return fut.result(timeout=0)
        try:
            return fut.result(timeout=timeout_s)
        except concurrent.futures.TimeoutError as exc:
            fut.cancel()
            raise TimeoutError("RUN_BUDGET_EXCEEDED") from exc

    with _FABRIC_FALLBACK_EXEC_LOCK:
        return loop.run_until_complete(asyncio.wait_for(coro, timeout=timeout_s))


def _inject_provider_sys_ids(ans: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    prov = ans.get("provider")
    if isinstance(prov, dict):
        for pk in ("app_id", "workflow_id", "workflow_run_id"):
            pv = params.get(pk)
            if isinstance(pv, str) and pv.strip() and not pv.strip().startswith("{{#"):
                prov[pk] = pv.strip()[:64]
    return ans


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
    store_scope = store._sid if store is not None else "seed_fallback"
    loaded_cap: dict[str, Any] | None = None
    city_rows: list[dict[str, Any]] = []
    info_rows: list[dict[str, Any]] = []
    fact_rows: list[dict[str, Any]] = []
    label_rows: list[dict[str, Any]] = []
    binding_rows: list[dict[str, Any]] = []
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
                        and _CACHED_KERNEL_ENTRY[0] == store_scope
                        and _CACHED_KERNEL_ENTRY[1] == bundle_id
                        and _CACHED_KERNEL_ENTRY[2] == cap_sha
                    ):
                        return _CACHED_KERNEL_ENTRY[3]
                loaded_cap = store.load_table("capability_catalog", bundle_id=bundle_id)
                if "city_pricing_opening_catalog" in tbl_map:
                    city_doc = store.load_table("city_pricing_opening_catalog", bundle_id=bundle_id)
                    city_rows = list((city_doc.get("doc") or {}).get("rows") or [])
                if "info_catalog" in tbl_map:
                    info_doc = store.load_table("info_catalog", bundle_id=bundle_id)
                    info_rows = list((info_doc.get("doc") or {}).get("rows") or [])
                if "fact_catalog" in tbl_map:
                    fact_doc = store.load_table("fact_catalog", bundle_id=bundle_id)
                    fact_rows = list((fact_doc.get("doc") or {}).get("rows") or [])
                if "fact_value_label_catalog" in tbl_map:
                    lab_doc = store.load_table("fact_value_label_catalog", bundle_id=bundle_id)
                    label_rows = list((lab_doc.get("doc") or {}).get("rows") or [])
                if "fact_value_label_binding" in tbl_map:
                    bind_doc = store.load_table("fact_value_label_binding", bundle_id=bundle_id)
                    binding_rows = list((bind_doc.get("doc") or {}).get("rows") or [])
        except CatalogError:
            loaded_cap = None

    if loaded_cap is not None:
        cap_rows = list((loaded_cap.get("doc") or {}).get("rows") or [])
        cap_sha = str(loaded_cap.get("sha256") or cap_sha)
    else:
        with _FABRIC_LOCK:
            if (
                _CACHED_KERNEL_ENTRY is not None
                and _CACHED_KERNEL_ENTRY[0] == store_scope
                and _CACHED_KERNEL_ENTRY[1] == "seed_fallback"
            ):
                return _CACHED_KERNEL_ENTRY[3]
        if not _DEFAULT_SEED_FILE.is_file():
            raise CatalogError(
                "CATALOG_NOT_INITIALIZED",
                "capability_catalog is not initialized in plugin storage and local seed file is absent.",
            )
        seed_doc = json.loads(_DEFAULT_SEED_FILE.read_text(encoding="utf-8"))
        by_t = {t["table"]: t for t in (seed_doc.get("tables") or []) if isinstance(t, dict) and t.get("table")}
        cap_rows = list((by_t.get("capability_catalog") or {}).get("rows") or [])
        city_rows = list((by_t.get("city_pricing_opening_catalog") or {}).get("rows") or [])
        info_rows = list((by_t.get("info_catalog") or {}).get("rows") or [])
        fact_rows = list((by_t.get("fact_catalog") or {}).get("rows") or [])
        label_rows = list((by_t.get("fact_value_label_catalog") or {}).get("rows") or [])
        binding_rows = list((by_t.get("fact_value_label_binding") or {}).get("rows") or [])
        if not label_rows and _VALUE_LABEL_SEED_FILE.is_file():
            lab_pack = json.loads(_VALUE_LABEL_SEED_FILE.read_text(encoding="utf-8"))
            lab_by_t = {t["table"]: t for t in (lab_pack.get("tables") or []) if isinstance(t, dict) and t.get("table")}
            label_rows = list((lab_by_t.get("fact_value_label_catalog") or {}).get("rows") or [])
            binding_rows = list((lab_by_t.get("fact_value_label_binding") or {}).get("rows") or [])
        bundle_id = "seed_fallback"
        cap_sha = hashlib.sha256(
            json.dumps(cap_rows, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()

    kernel = FactFabricKernel(
        cap_rows,
        bundle_id=bundle_id if bundle_id != "seed_fallback" else "cat_000078_seed0000",
        content_sha256=cap_sha,
        city_opening_rows=city_rows,
        info_catalog_rows=info_rows,
        fact_catalog_rows=fact_rows,
        snapshot_pool=_SHARED_SNAPSHOT_POOL,
        storage_scope=store_scope,
        value_label_rows=label_rows,
        value_label_binding_rows=binding_rows,
    )
    with _FABRIC_LOCK:
        _CACHED_KERNEL_ENTRY = (store_scope, bundle_id, cap_sha, kernel)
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
        _CACHED_TRANSPORTS.move_to_end(cache_key)
        return existing

    victims: list[Any] = []
    while len(_CACHED_TRANSPORTS) >= _MAX_CACHED_TRANSPORTS:
        _, victim = _CACHED_TRANSPORTS.popitem(last=False)
        victims.append(victim)

    transport = FactFabricHttpTransport(
        kernel.caps, secrets=secrets, city_dict=kernel.city_dict
    )
    _CACHED_TRANSPORTS[cache_key] = transport

    for victim in victims:
        if hasattr(victim, "aclose"):
            try:
                await victim.aclose()
            except Exception:  # noqa: BLE001
                pass
    return transport


def invoke_fact_fabric(
    storage: Any,
    params: dict[str, Any],
    *,
    credentials: dict[str, Any] | None = None,
    transport_override: Any = None,
) -> dict[str, Any]:
    """Execute a `locate-query-request/v2` graph request on the persistent async loop."""
    t_start_ms = int(time.time() * 1000)
    pinned_bundle = str(params.get("bundle_id") or "").strip() or None
    try:
        kernel = _get_or_build_fabric_kernel(storage, pinned_bundle_id=pinned_bundle)
    except CatalogError as exc:
        fallback_kernel = FactFabricKernel(
            [],
            bundle_id="cat_000000_unread00",
            snapshot_pool=_SHARED_SNAPSHOT_POOL,
            storage_scope="unread",
        )
        return _inject_provider_sys_ids(
            fallback_kernel._rejected_envelope(
                {}, "CATALOG_UNREAD", t_start_ms, catalog_note_code=exc.code
            ),
            params,
        )

    raw_req = params.get("request_json")
    if raw_req is None or (isinstance(raw_req, str) and not raw_req.strip()):
        return _inject_provider_sys_ids(
            kernel._rejected_envelope({}, "REQUEST_NOT_JSON", t_start_ms),
            params,
        )
    if isinstance(raw_req, str):
        try:
            parsed_req = json.loads(raw_req)
        except ValueError:
            return _inject_provider_sys_ids(
                kernel._rejected_envelope({}, "REQUEST_NOT_JSON", t_start_ms),
                params,
            )
    else:
        parsed_req = raw_req

    if not isinstance(parsed_req, dict):
        return _inject_provider_sys_ids(
            kernel._rejected_envelope({}, "REQUEST_SCHEMA", t_start_ms),
            params,
        )
    req_obj: dict[str, Any] = parsed_req
    if req_obj.get("schema") == "locate-query-request/v1":
        return _inject_provider_sys_ids(
            kernel._rejected_envelope(req_obj, "REQUEST_V1_RETIRED", t_start_ms),
            params,
        )
    if req_obj.get("schema") != "locate-query-request/v2":
        return _inject_provider_sys_ids(
            kernel._rejected_envelope(req_obj, "REQUEST_SCHEMA", t_start_ms),
            params,
        )

    raw_snap = params.get("anchor_snapshot_json")
    if raw_snap is not None and not (isinstance(raw_snap, str) and not raw_snap.strip()):
        try:
            snap_obj = _parse_json(raw_snap, "anchor_snapshot_json", allow_none=True, expect=dict)
            if isinstance(snap_obj, dict) and "anchor_snapshot" not in req_obj:
                req_obj = dict(req_obj, anchor_snapshot=snap_obj)
        except CatalogError:
            return _inject_provider_sys_ids(
                kernel._rejected_envelope(
                    req_obj, "ANCHOR_SNAPSHOT_INVALID", t_start_ms
                ),
                params,
            )

    req_qp = (
        req_obj.get("query_params")
        if isinstance(req_obj.get("query_params"), dict)
        else (req_obj.get("params") if isinstance(req_obj.get("params"), dict) else {})
    )
    evict_candidates: list[str] = []
    for ev_src in (
        params.get("evict_handle_capability_id"),
        req_obj.get("evict_handle_capability_id"),
        req_qp.get("evict_handle_capability_id"),
    ):
        if isinstance(ev_src, str) and ev_src.strip():
            evict_candidates.append(ev_src.strip())
        elif isinstance(ev_src, list):
            for ev_item in ev_src:
                if isinstance(ev_item, str) and ev_item.strip():
                    evict_candidates.append(ev_item.strip())

    if evict_candidates:
        subj_ref = str(
            ((req_obj.get("subject") or {}) if isinstance(req_obj.get("subject"), dict) else {}).get(
                "fetch_key_ref"
            )
            or ""
        ).strip()
        if subj_ref:
            for evict_hid in dict.fromkeys(evict_candidates):
                kernel.evict_on_write_handle(subj_ref, evict_hid)

    secrets = _collect_fabric_secrets(params, credentials)
    raw_timeout = params.get("_timeout_s")
    timeout_s = DEFAULT_FABRIC_TIMEOUT_S
    if isinstance(raw_timeout, (int, float)) and not isinstance(raw_timeout, bool) and raw_timeout > 0:
        timeout_s = float(raw_timeout)

    async def _coro() -> dict[str, Any]:
        transport = transport_override
        if transport is None:
            transport = await _resolve_http_transport(kernel, secrets)
        return await kernel.execute(req_obj, transport)

    try:
        ans = _run_fabric_coro(_coro(), timeout_s=timeout_s)
    except (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError):
        t_end_ms = int(time.time() * 1000)
        return _inject_provider_sys_ids(
            kernel._timeout_envelope(
                req_obj,
                "RUN_BUDGET_EXCEEDED",
                now_ms=t_end_ms,
                elapsed_ms=max(1, t_end_ms - t_start_ms),
            ),
            params,
        )
    return _inject_provider_sys_ids(ans, params)
