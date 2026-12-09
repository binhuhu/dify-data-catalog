"""Indexed lookup, structured filter query, safe read-only in-memory SQLite SQL engine, and DMN reference_snapshot builder."""

from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
import hashlib
import json
import re
import sqlite3
import threading
import time
from typing import Any

from catalog_engine.store import CatalogError, CatalogStore, _require, row_key_tuple

MAX_QUERY_ROWS = 500
MAX_SQLITE_CACHE_ENTRIES = 32
_SQL_ALLOWED_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    getattr(sqlite3, "SQLITE_RECURSIVE", 33),
}
_IDENT_TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _sqlite_authorizer(
    action_code: int,
    _a: str | None,
    _b: str | None,
    _c: str | None,
    _d: str | None,
) -> int:
    return (
        sqlite3.SQLITE_OK
        if action_code in _SQL_ALLOWED_ACTIONS
        else sqlite3.SQLITE_DENY
    )


class _CachedSqliteDb:
    def __init__(
        self,
        conn: sqlite3.Connection,
        bundle_id: str | None,
        revisions_digest: str,
        loaded_receipts: dict[str, str],
    ) -> None:
        self.conn = conn
        self.bundle_id = bundle_id
        self.revisions_digest = revisions_digest
        self.loaded_receipts = dict(loaded_receipts)
        self.lock = threading.Lock()


_SQLITE_CACHE_LOCK = threading.RLock()
_SQLITE_DB_CACHE: OrderedDict[tuple[str | None, str], _CachedSqliteDb] = OrderedDict()
SQLITE_CACHE_STATS: dict[str, int] = {"hits": 0, "misses": 0, "builds": 0}


def clear_sqlite_cache() -> None:
    with _SQLITE_CACHE_LOCK:
        entries = list(_SQLITE_DB_CACHE.values())
        _SQLITE_DB_CACHE.clear()
        SQLITE_CACHE_STATS["hits"] = 0
        SQLITE_CACHE_STATS["misses"] = 0
        SQLITE_CACHE_STATS["builds"] = 0
    for item in entries:
        with item.lock:
            item.conn.close()


def lookup_row(
    store: CatalogStore,
    table_name: str,
    key: dict[str, Any],
    *,
    bundle_id: str | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    _require(
        isinstance(key, dict) and bool(key),
        "KEY_REQUIRED",
        "key must be a non-empty JSON object.",
    )
    loaded = store.load_table(table_name, bundle_id=bundle_id)
    pk = loaded["doc"]["primary_key"]
    missing_pk = [c for c in pk if c not in key]
    _require(
        not missing_pk,
        "PRIMARY_KEY_INCOMPLETE",
        f"Lookup requires primary_key columns {pk}; missing {missing_pk}.",
    )
    row = loaded["pk_index"].get(row_key_tuple(key, pk))
    return {
        "status": "SUCCEEDED",
        "found": row is not None,
        "row": deepcopy(row) if row is not None else None,
        "receipt": {
            "table": table_name,
            "bundle_id": loaded["bundle_id"],
            "table_sha256": loaded["sha256"],
        },
        "latency_ms": round((time.perf_counter() - t0) * 1000, 3),
    }


def _match_where(row: dict[str, Any], where: dict[str, Any]) -> bool:
    for col, cond in where.items():
        actual = row.get(col)
        if isinstance(cond, dict):
            for op, expected in cond.items():
                if op == "eq" and actual != expected:
                    return False
                elif op == "ne" and actual == expected:
                    return False
                elif op == "in" and (
                    not isinstance(expected, list) or actual not in expected
                ):
                    return False
                elif op == "gt" and (actual is None or actual <= expected):
                    return False
                elif op == "gte" and (actual is None or actual < expected):
                    return False
                elif op == "lt" and (actual is None or actual >= expected):
                    return False
                elif op == "lte" and (actual is None or actual > expected):
                    return False
                elif op == "contains":
                    if isinstance(actual, str):
                        if str(expected) not in actual:
                            return False
                    elif isinstance(actual, list):
                        if expected not in actual:
                            return False
                    else:
                        return False
        else:
            if actual != cond:
                return False
    return True


def filter_query(
    store: CatalogStore,
    table_name: str,
    *,
    where: dict[str, Any] | None = None,
    select: list[str] | None = None,
    order_by: str | None = None,
    limit: int = 100,
    offset: int = 0,
    bundle_id: str | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    loaded = store.load_table(table_name, bundle_id=bundle_id)
    doc = loaded["doc"]
    rows = doc["rows"]
    if where:
        _require(
            isinstance(where, dict), "WHERE_INVALID", "where must be a JSON object."
        )
        rows = [r for r in rows if _match_where(r, where)]

    total = len(rows)
    if order_by:
        desc = order_by.startswith("-")
        col = order_by[1:] if desc else order_by
        _require(
            col in doc["columns"],
            "ORDER_BY_INVALID",
            f"Unknown order_by column {col!r}.",
        )
        _require(
            doc["columns"][col]["type"] not in ("array", "object"),
            "ORDER_BY_INVALID",
            f"Cannot order_by JSON column {col!r} of type {doc['columns'][col]['type']}.",
        )
        rows = sorted(
            rows, key=lambda r: (r.get(col) is None, r.get(col)), reverse=desc
        )

    lim = max(1, min(int(limit), MAX_QUERY_ROWS))
    off = max(0, int(offset))
    page = rows[off : off + lim]
    if select:
        bad = [c for c in select if c not in doc["columns"]]
        _require(not bad, "SELECT_INVALID", f"Unknown select columns: {bad}.")
        page = [{c: r.get(c) for c in select} for r in page]
    else:
        page = deepcopy(page)

    return {
        "status": "SUCCEEDED",
        "rows": page,
        "count": len(page),
        "total": total,
        "receipt": {
            "table": table_name,
            "bundle_id": loaded["bundle_id"],
            "table_sha256": loaded["sha256"],
        },
        "latency_ms": round((time.perf_counter() - t0) * 1000, 3),
    }


def _sqlite_col_type(ctype: str) -> str:
    return {"integer": "INTEGER", "number": "REAL", "boolean": "INTEGER"}.get(
        ctype, "TEXT"
    )


def _to_sqlite_val(val: Any, ctype: str) -> Any:
    if val is None:
        return None
    if ctype == "boolean":
        return 1 if val else 0
    if ctype in ("array", "object"):
        return json.dumps(val, ensure_ascii=False)
    return val


def _get_or_build_sqlite_db(
    store: CatalogStore,
    load_names: list[str],
    eff_bundle: str | None,
    table_sha_map: dict[str, str],
) -> _CachedSqliteDb:
    for tname in load_names:
        if tname not in table_sha_map:
            t_doc = store.load_table(tname, bundle_id=eff_bundle)
            table_sha_map[tname] = str(
                t_doc.get("sha256") or t_doc.get("content_sha256") or ""
            )

    revisions_digest = hashlib.sha256(
        "|".join(f"{t}:{table_sha_map[t]}" for t in sorted(load_names)).encode("utf-8")
    ).hexdigest()
    cache_key = (eff_bundle, revisions_digest)

    with _SQLITE_CACHE_LOCK:
        cached = _SQLITE_DB_CACHE.get(cache_key)
        if cached is not None:
            _SQLITE_DB_CACHE.move_to_end(cache_key)
            SQLITE_CACHE_STATS["hits"] += 1
            return cached
        SQLITE_CACHE_STATS["misses"] += 1

    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    loaded_receipts: dict[str, str] = {}
    resolved_bundle = eff_bundle
    try:
        for tname in load_names:
            loaded = store.load_table(tname, bundle_id=resolved_bundle)
            resolved_bundle = loaded["bundle_id"]
            loaded_receipts[tname] = loaded["sha256"]
            doc = loaded["doc"]
            col_names = list(doc["columns"].keys())
            col_defs = ", ".join(
                f'"{c}" {_sqlite_col_type(doc["columns"][c]["type"])}'
                for c in col_names
            )
            conn.execute(f'CREATE TABLE "{tname}" ({col_defs})')
            if doc["rows"]:
                placeholders = ", ".join("?" for _ in col_names)
                col_list = ", ".join(f'"{c}"' for c in col_names)
                conn.executemany(
                    f'INSERT INTO "{tname}" ({col_list}) VALUES ({placeholders})',
                    [
                        tuple(
                            _to_sqlite_val(r.get(c), doc["columns"][c]["type"])
                            for c in col_names
                        )
                        for r in doc["rows"]
                    ],
                )
        conn.commit()
        conn.execute("PRAGMA query_only = ON")
        conn.set_authorizer(_sqlite_authorizer)
    except Exception:
        conn.close()
        raise

    entry = _CachedSqliteDb(conn, resolved_bundle, revisions_digest, loaded_receipts)
    evicted: list[_CachedSqliteDb] = []
    winner = entry
    with _SQLITE_CACHE_LOCK:
        SQLITE_CACHE_STATS["builds"] += 1
        existing = _SQLITE_DB_CACHE.get((resolved_bundle, revisions_digest))
        if existing is not None:
            _SQLITE_DB_CACHE.move_to_end((resolved_bundle, revisions_digest))
            winner = existing
        else:
            _SQLITE_DB_CACHE[(resolved_bundle, revisions_digest)] = entry
            while len(_SQLITE_DB_CACHE) > MAX_SQLITE_CACHE_ENTRIES:
                _, old = _SQLITE_DB_CACHE.popitem(last=False)
                evicted.append(old)
    if winner is not entry:
        conn.close()
    for old in evicted:
        with old.lock:
            old.conn.close()
    return winner


def sql_query(
    store: CatalogStore,
    sql: str,
    *,
    params: dict[str, Any] | list[Any] | None = None,
    tables: list[str] | None = None,
    limit: int = 100,
    bundle_id: str | None = None,
) -> dict[str, Any]:
    """Execute a strictly read-only SQLite SELECT / JOIN query over published catalog tables in memory."""
    t0 = time.perf_counter()
    _require(
        isinstance(sql, str) and bool(sql.strip()),
        "SQL_REQUIRED",
        "sql statement is required.",
    )
    clean_sql = sql.strip().rstrip(";")
    _require(
        ";" not in clean_sql,
        "SQL_MULTI_STATEMENT_FORBIDDEN",
        "Only a single SELECT statement is allowed.",
    )
    head_word = clean_sql.split(None, 1)[0].upper()
    _require(
        head_word in ("SELECT", "WITH"),
        "SQL_READONLY_ONLY",
        "Only read-only SELECT / WITH queries are allowed.",
    )

    listing = store.list_tables(bundle_id=bundle_id)
    table_sha_map = {t["table"]: str(t["sha256"]) for t in listing["tables"]}
    avail = set(table_sha_map)
    avail_by_lower = {k.lower(): k for k in avail}
    if tables:
        load_names = list(
            dict.fromkeys(avail_by_lower.get(str(t).lower(), str(t)) for t in tables)
        )
    else:
        tokens_lower = {tok.lower() for tok in _IDENT_TOKEN_RE.findall(clean_sql)}
        load_names = sorted(
            avail_by_lower[tok] for tok in tokens_lower if tok in avail_by_lower
        )
        if not load_names:
            load_names = sorted(avail)

    db_entry = _get_or_build_sqlite_db(
        store, load_names, listing["bundle_id"], table_sha_map
    )
    lim = max(1, min(int(limit), MAX_QUERY_ROWS))

    with db_entry.lock:
        vm_steps = 0
        deadline = time.perf_counter() + 2.0

        def _progress_guard() -> int:
            nonlocal vm_steps
            vm_steps += 10000
            return 1 if (vm_steps > 500000 or time.perf_counter() > deadline) else 0

        db_entry.conn.set_progress_handler(_progress_guard, 10000)
        try:
            cur = db_entry.conn.execute(clean_sql, params if params is not None else {})
            fetched = cur.fetchmany(lim + 1)
            cur.close()
        except sqlite3.OperationalError as exc:
            if "interrupted" in str(exc).lower():
                raise CatalogError(
                    "SQL_BUDGET_EXCEEDED",
                    "Read-only SQL query exceeded VM step or 2s timeout budget.",
                ) from exc
            raise CatalogError(
                "SQL_EXECUTION_REFUSED", f"Read-only SQL query failed: {exc}"
            ) from exc
        except sqlite3.DatabaseError as exc:
            raise CatalogError(
                "SQL_EXECUTION_REFUSED", f"Read-only SQL query failed: {exc}"
            ) from exc
        finally:
            db_entry.conn.set_progress_handler(None, 0)

    truncated = len(fetched) > lim
    rows_out = [dict(r) for r in fetched[:lim]]
    return {
        "status": "SUCCEEDED",
        "rows": rows_out,
        "count": len(rows_out),
        "truncated": truncated,
        "receipt": {
            "bundle_id": db_entry.bundle_id,
            "tables_loaded": {t: db_entry.loaded_receipts[t] for t in load_names},
        },
        "latency_ms": round((time.perf_counter() - t0) * 1000, 3),
    }


def build_reference_snapshot(
    store: CatalogStore, *, bundle_id: str | None = None
) -> dict[str, Any]:
    """Export a compact read-only reference_snapshot directly consumable by brianhu/dmn_core VALIDATE/PUBLISH."""
    listing = store.list_tables(bundle_id=bundle_id)
    avail = {t["table"] for t in listing["tables"]}
    capabilities: dict[str, list[str]] = {}
    scenes: list[str] = []
    infos_snap: dict[str, dict[str, Any]] = {}
    facts_snap: dict[str, dict[str, Any]] = {}

    if "capability_catalog" in avail:
        cap_doc = store.load_table(
            "capability_catalog", bundle_id=listing["bundle_id"]
        )["doc"]
        for r in cap_doc["rows"]:
            cid = r.get("capability_id")
            if not isinstance(cid, str) or not cid:
                continue
            infos = r.get("infos")
            if isinstance(infos, list):
                capabilities[cid] = [str(x) for x in infos]
            else:
                capabilities.setdefault(cid, [])
                if isinstance(r.get("info_id"), str) and r["info_id"]:
                    capabilities[cid].append(r["info_id"])

    if "info_catalog" in avail:
        info_doc = store.load_table(
            "info_catalog", bundle_id=listing["bundle_id"]
        )["doc"]
        for r in info_doc["rows"]:
            iid = r.get("info_id")
            if isinstance(iid, str) and iid:
                infos_snap[iid] = {
                    "type": r.get("value_type") or "string",
                    "unit": r.get("unit"),
                    "ontology_object": r.get("ontology_object"),
                    "primary_capability_id": r.get("primary_capability_id"),
                    "null_policy": r.get("null_policy") or "STRICT_THREE_VALUE",
                }

    if "fact_catalog" in avail:
        fact_doc = store.load_table(
            "fact_catalog", bundle_id=listing["bundle_id"]
        )["doc"]
        for r in fact_doc["rows"]:
            fid = r.get("fact_id")
            if isinstance(fid, str) and fid:
                facts_snap[fid] = {
                    "fact_kind": r.get("fact_kind") or "PASSTHROUGH",
                    "type": r.get("value_type") or "string",
                    "unit": r.get("unit"),
                    "allowed_values": list(r.get("allowed_values") or []),
                    "upstream_info_ids": list(r.get("upstream_info_ids") or []),
                    "null_policy": r.get("null_policy") or "STRICT_THREE_VALUE",
                }

    for sname in ("scene_intent", "scene_topic"):
        if sname in avail:
            sdoc = store.load_table(sname, bundle_id=listing["bundle_id"])["doc"]
            for r in sdoc["rows"]:
                sid = r.get("scene_id")
                if isinstance(sid, str) and sid and sid not in scenes:
                    scenes.append(sid)

    snap_body: dict[str, Any] = {
        "capabilities": capabilities,
        "scenes": sorted(scenes),
    }
    if infos_snap:
        snap_body["infos"] = infos_snap
    if facts_snap:
        snap_body["facts"] = facts_snap

    return {
        "status": "SUCCEEDED",
        "bundle_id": listing["bundle_id"],
        "reference_snapshot": snap_body,
    }
