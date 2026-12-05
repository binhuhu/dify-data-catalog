"""Unified dispatcher for brianhu/data_catalog 1.0.0 tools and Dify HTTP Endpoint."""

from __future__ import annotations

import json
import re
from typing import Any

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
