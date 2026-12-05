"""Git-style content-addressed atomic relational table store over Dify native session.storage.

Zero external DB — 100% persisted in Dify's native 1 GiB KV storage:
  - cat:v1:obj:<sha256>    : immutable canonical JSON table document (<= 1 MiB)
  - cat:v1:bundle:<id>     : immutable catalog snapshot manifest indexing {table_name -> {sha256, rows, bytes, version_seq}}
  - cat:v1:ptr:STABLE      : tiny (~300 B) active release pointer for single-key atomic cutover & 1-second rollback
  - cat:v1:history         : 200-entry ring buffer of published / rolled-back snapshots
"""

from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import itertools
import json
import re
import threading
import time
from typing import Any

import rfc8785

SCHEMA_TABLE = "data-catalog.table/v1"
SCHEMA_MANIFEST = "data-catalog.bundle-manifest/v1"
SCHEMA_EXPORT = "data-catalog.bundle-export/v1"

KEY_PREFIX = "cat:v1:"
OBJ_PREFIX = KEY_PREFIX + "obj:"
BUNDLE_PREFIX = KEY_PREFIX + "bundle:"
PTR_KEY = KEY_PREFIX + "ptr:STABLE"
HISTORY_KEY = KEY_PREFIX + "history"

MAX_OBJECT_BYTES = 1024 * 1024  # 1 MiB raw -> 2 MiB hex (< 5 MiB Dify stdio cap)
MAX_MANIFEST_BYTES = 1536 * 1024
MAX_HISTORY = 200
LRU_MAX_BYTES = 48 * 1024 * 1024
POINTER_TTL_SECONDS = 5.0

TABLE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
COL_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
BUNDLE_ID_RE = re.compile(r"^cat_[0-9]{6}_[0-9a-f]{8}$")
ACTOR_RE = re.compile(r"^[A-Za-z0-9._@-]{1,64}$")

COL_TYPES: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "array": (list,),
    "object": (dict,),
}


class CatalogError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        detail: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.detail = detail or {}

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.detail:
            out["detail"] = self.detail
        return out


def _require(
    cond: bool,
    code: str,
    message: str,
    *,
    status_code: int = 400,
    detail: dict[str, Any] | None = None,
) -> None:
    if not cond:
        raise CatalogError(code, message, status_code=status_code, detail=detail)


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_bytes(doc: Any) -> bytes:
    try:
        raw = rfc8785.dumps(doc)
    except Exception as exc:
        raise CatalogError(
            "CANONICAL_JSON_INVALID", f"Invalid canonical JSON: {exc}"
        ) from exc
    return raw if isinstance(raw, bytes) else raw.encode("utf-8")


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha256_doc(doc: Any) -> str:
    return sha256_bytes(canonical_bytes(doc))


def _typed_ok(val: Any, col_type: str) -> bool:
    if col_type == "integer":
        return type(val) is int
    if col_type == "number":
        return type(val) in (int, float)
    if col_type == "boolean":
        return type(val) is bool
    return isinstance(val, COL_TYPES[col_type])


def row_key_tuple(row: dict[str, Any], key_cols: list[str]) -> tuple[str, ...]:
    return tuple(canonical_bytes(row.get(c)).decode("utf-8") for c in key_cols)


def validate_table_doc(doc: dict[str, Any]) -> dict[str, Any]:
    """Validate relational table schema, column types, primary-key uniqueness, and secondary unique indexes."""
    _require(
        isinstance(doc, dict), "TABLE_INVALID", "Table document must be a JSON object."
    )
    schema = doc.get("schema") or SCHEMA_TABLE
    _require(
        schema == SCHEMA_TABLE,
        "TABLE_SCHEMA_INVALID",
        f"Expected schema {SCHEMA_TABLE!r}, got {schema!r}.",
    )

    tname = doc.get("table")
    _require(
        isinstance(tname, str) and bool(TABLE_NAME_RE.match(tname)),
        "TABLE_NAME_INVALID",
        f"Invalid table name {tname!r}; expected lowercase SQL identifier ^[a-z][a-z0-9_]{{0,63}}$.",
    )
    columns = doc.get("columns")
    _require(
        isinstance(columns, dict) and 1 <= len(columns) <= 128,
        "COLUMNS_INVALID",
        "columns must declare 1..128 columns.",
    )
    norm_cols: dict[str, dict[str, Any]] = {}
    for cname, cspec in columns.items():
        _require(
            isinstance(cname, str) and bool(COL_NAME_RE.match(cname)),
            "COLUMN_NAME_INVALID",
            f"Invalid column name {cname!r}.",
        )
        _require(
            isinstance(cspec, dict),
            "COLUMN_SPEC_INVALID",
            f"Column {cname!r} spec must be an object.",
        )
        ctype = str(cspec.get("type") or "")
        _require(
            ctype in COL_TYPES,
            "COLUMN_TYPE_INVALID",
            f"Column {cname!r} has unsupported type {ctype!r}.",
        )
        norm_cols[cname] = {
            "type": ctype,
            "required": bool(cspec.get("required", False)),
            "description": str(cspec.get("description") or "")[:200],
        }

    pk = doc.get("primary_key")
    _require(
        isinstance(pk, list)
        and 1 <= len(pk) <= 8
        and all(isinstance(c, str) and c in norm_cols for c in pk),
        "PRIMARY_KEY_INVALID",
        "primary_key must be a non-empty list of declared column names (1..8).",
    )
    _require(
        len(set(pk)) == len(pk),
        "PRIMARY_KEY_DUPLICATE",
        "primary_key columns must be distinct.",
    )
    for c in pk:
        norm_cols[c]["required"] = True

    unique_indexes = doc.get("unique_indexes") or []
    _require(
        isinstance(unique_indexes, list) and len(unique_indexes) <= 16,
        "UNIQUE_INDEX_INVALID",
        "unique_indexes max 16.",
    )
    norm_uindexes: list[list[str]] = []
    for idx_cols in unique_indexes:
        _require(
            isinstance(idx_cols, list)
            and 1 <= len(idx_cols) <= 8
            and all(isinstance(c, str) and c in norm_cols for c in idx_cols),
            "UNIQUE_INDEX_INVALID",
            f"Invalid unique index columns: {idx_cols!r}.",
        )
        norm_uindexes.append(list(idx_cols))

    rows = doc.get("rows")
    _require(
        isinstance(rows, list), "ROWS_INVALID", "rows must be a list of JSON objects."
    )

    seen_pk: set[tuple[str, ...]] = set()
    seen_u: list[set[tuple[str, ...]]] = [set() for _ in norm_uindexes]
    norm_rows: list[dict[str, Any]] = []
    for ridx, row in enumerate(rows):
        _require(
            isinstance(row, dict), "ROW_INVALID", f"Row[{ridx}] must be a JSON object."
        )
        unknown_cols = sorted(set(row) - set(norm_cols))
        _require(
            not unknown_cols,
            "ROW_UNKNOWN_COLUMN",
            f"Row[{ridx}] has undeclared columns: {unknown_cols[:8]}.",
        )
        clean_row: dict[str, Any] = {}
        for cname, cspec in norm_cols.items():
            val = row.get(cname)
            if val is None:
                _require(
                    not cspec["required"],
                    "ROW_REQUIRED_NULL",
                    f"Row[{ridx}] missing required column {cname!r}.",
                )
                clean_row[cname] = None
            else:
                _require(
                    _typed_ok(val, cspec["type"]),
                    "ROW_TYPE_MISMATCH",
                    f"Row[{ridx}].{cname} expected {cspec['type']}, got {type(val).__name__}.",
                )
                clean_row[cname] = deepcopy(val)
        pk_t = row_key_tuple(clean_row, pk)
        _require(
            pk_t not in seen_pk,
            "PRIMARY_KEY_CONFLICT",
            f"Duplicate primary_key {pk} in table {tname!r} at row[{ridx}].",
            detail={"table": tname, "primary_key": {c: clean_row[c] for c in pk}},
        )
        seen_pk.add(pk_t)
        for uidx, idx_cols in enumerate(norm_uindexes):
            if any(clean_row[c] is None for c in idx_cols):
                continue
            ut = row_key_tuple(clean_row, idx_cols)
            _require(
                ut not in seen_u[uidx],
                "UNIQUE_INDEX_CONFLICT",
                f"Duplicate unique_index {idx_cols} in table {tname!r} at row[{ridx}].",
                detail={
                    "table": tname,
                    "unique_index": {c: clean_row[c] for c in idx_cols},
                },
            )
            seen_u[uidx].add(ut)
        norm_rows.append(clean_row)

    return {
        "schema": SCHEMA_TABLE,
        "table": tname,
        "description": str(doc.get("description") or "")[:300],
        "primary_key": list(pk),
        "columns": norm_cols,
        "unique_indexes": norm_uindexes,
        "rows": norm_rows,
    }


_ANON_SCOPE_SEQ = itertools.count(1)


def _storage_scope(storage: Any) -> str:
    """Derive a stable cache scope across per-request dify_plugin Storage wrappers while isolating mocks."""
    tid = getattr(storage, "tenant_id", None)
    if isinstance(tid, str) and tid.strip():
        return f"tenant:{tid.strip()}"
    session = getattr(storage, "session", None)
    if session is not None:
        stid = getattr(session, "tenant_id", None)
        if isinstance(stid, str) and stid.strip():
            return f"tenant:{stid.strip()}"
        ctx = getattr(session, "context", None)
        ctid = (
            ctx.get("tenant_id")
            if isinstance(ctx, dict)
            else getattr(ctx, "tenant_id", None)
        )
        if isinstance(ctid, str) and ctid.strip():
            return f"tenant:{ctid.strip()}"
        if type(storage).__module__.startswith("dify_plugin"):
            sid = str(getattr(session, "session_id", "") or "").strip()
            reader = getattr(session, "reader", None)
            if sid and reader is not None:
                return f"daemon:{id(reader)}"
            daemon_url = str(
                getattr(session, "dify_plugin_daemon_url", "") or ""
            ).strip()
            if sid and daemon_url:
                return f"daemon:{daemon_url}"
    tok = getattr(storage, "_kv_scope_token", None)
    if isinstance(tok, str) and tok:
        return tok
    tok = f"mem:{next(_ANON_SCOPE_SEQ)}"
    try:
        setattr(storage, "_kv_scope_token", tok)
        return tok
    except Exception:
        return f"mem:{id(storage)}"


class _CatalogCache:
    def __init__(
        self,
        max_bytes: int = LRU_MAX_BYTES,
        pointer_ttl: float = POINTER_TTL_SECONDS,
        *,
        max_pointers: int = 256,
        max_bundles_soft: int = 8,
    ) -> None:
        self._lock = threading.RLock()
        self._max_bytes = max_bytes
        self._pointer_ttl = pointer_ttl
        self._max_pointers = max_pointers
        self._max_bundles_soft = max_bundles_soft
        self._tick = 0
        self._objects: OrderedDict[
            str, tuple[dict[str, Any], dict[tuple[str, ...], dict[str, Any]], int, int]
        ] = OrderedDict()
        self._bundles: OrderedDict[tuple[str, str], tuple[dict[str, Any], int, int]] = (
            OrderedDict()
        )
        self._pointers: OrderedDict[
            tuple[str, str], tuple[dict[str, Any] | None, float]
        ] = OrderedDict()
        self._bytes = 0
        self._bundle_bytes = 0
        self.object_hits = 0
        self.object_misses = 0
        self.bundle_hits = 0
        self.bundle_misses = 0
        self.pointer_hits = 0
        self.pointer_misses = 0

    def get_table(
        self, sha256: str
    ) -> tuple[dict[str, Any], dict[tuple[str, ...], dict[str, Any]]] | None:
        with self._lock:
            hit = self._objects.get(sha256)
            if hit is None:
                self.object_misses += 1
                return None
            self._tick += 1
            self._objects[sha256] = (hit[0], hit[1], hit[2], self._tick)
            self._objects.move_to_end(sha256)
            self.object_hits += 1
            return deepcopy(hit[0]), hit[1]

    def put_table(
        self, sha256: str, doc: dict[str, Any], size: int
    ) -> dict[tuple[str, ...], dict[str, Any]]:
        pk = doc["primary_key"]
        pk_index = {row_key_tuple(r, pk): r for r in doc["rows"]}
        if size <= self._max_bytes:
            with self._lock:
                prev = self._objects.pop(sha256, None)
                if prev is not None:
                    self._bytes -= prev[2]
                self._tick += 1
                self._objects[sha256] = (deepcopy(doc), pk_index, size, self._tick)
                self._bytes += size
                self._evict()
        return pk_index

    def remove_table(self, sha256: str) -> None:
        with self._lock:
            prev = self._objects.pop(sha256, None)
            if prev is not None:
                self._bytes -= prev[2]

    def get_bundle(
        self,
        sid: str | int,
        bundle_id: str,
        *,
        manifest_sha256: str | None = None,
    ) -> dict[str, Any] | None:
        skey = (str(sid), bundle_id)
        with self._lock:
            hit = self._bundles.get(skey)
            if hit is None:
                self.bundle_misses += 1
                return None
            if manifest_sha256 and hit[0].get("bundle_sha256") != manifest_sha256:
                self._bundles.pop(skey, None)
                self._bytes -= hit[1]
                self._bundle_bytes -= hit[1]
                self.bundle_misses += 1
                return None
            self._tick += 1
            self._bundles[skey] = (hit[0], hit[1], self._tick)
            self._bundles.move_to_end(skey)
            self.bundle_hits += 1
            return deepcopy(hit[0])

    def put_bundle(
        self, sid: str | int, bundle_id: str, manifest: dict[str, Any], size: int
    ) -> None:
        if size > self._max_bytes:
            return
        skey = (str(sid), bundle_id)
        with self._lock:
            prev = self._bundles.pop(skey, None)
            if prev is not None:
                self._bytes -= prev[1]
                self._bundle_bytes -= prev[1]
            self._tick += 1
            self._bundles[skey] = (deepcopy(manifest), size, self._tick)
            self._bytes += size
            self._bundle_bytes += size
            self._evict()

    def remove_bundle(self, sid: str | int, bundle_id: str) -> None:
        skey = (str(sid), bundle_id)
        with self._lock:
            prev = self._bundles.pop(skey, None)
            if prev is not None:
                self._bytes -= prev[1]
                self._bundle_bytes -= prev[1]

    def _prune_pointers(self, now: float | None = None) -> None:
        ts = time.monotonic() if now is None else now
        expired = [k for k, (_, exp) in self._pointers.items() if ts >= exp]
        for k in expired:
            self._pointers.pop(k, None)
        while len(self._pointers) > self._max_pointers:
            self._pointers.popitem(last=False)

    def get_pointer(
        self, sid: str | int, channel: str = "STABLE"
    ) -> tuple[bool, dict[str, Any] | None]:
        now = time.monotonic()
        pkey = (str(sid), channel)
        with self._lock:
            hit = self._pointers.get(pkey)
            if hit is None or now >= hit[1]:
                if hit is not None:
                    self._pointers.pop(pkey, None)
                self.pointer_misses += 1
                return False, None
            self._pointers.move_to_end(pkey)
            self.pointer_hits += 1
            return True, deepcopy(hit[0])

    def set_pointer(
        self, sid: str | int, ptr: dict[str, Any] | None, channel: str = "STABLE"
    ) -> None:
        now = time.monotonic()
        pkey = (str(sid), channel)
        with self._lock:
            self._prune_pointers(now)
            self._pointers.pop(pkey, None)
            self._pointers[pkey] = (deepcopy(ptr), now + self._pointer_ttl)
            while len(self._pointers) > self._max_pointers:
                self._pointers.popitem(last=False)

    def _evict(self) -> None:
        self._prune_pointers()
        while self._bytes > self._max_bytes and (self._objects or self._bundles):
            evict_bundle = False
            if not self._objects:
                evict_bundle = True
            elif self._bundles:
                if len(self._bundles) > self._max_bundles_soft or self._bundle_bytes > (
                    self._max_bytes // 4
                ):
                    evict_bundle = True
                else:
                    oldest_obj_tick = next(iter(self._objects.values()))[3]
                    oldest_bnd_tick = next(iter(self._bundles.values()))[2]
                    evict_bundle = oldest_bnd_tick < oldest_obj_tick
            if evict_bundle:
                _, (_, sz, _) = self._bundles.popitem(last=False)
                self._bytes -= sz
                self._bundle_bytes -= sz
            else:
                _, (_, _, sz, _) = self._objects.popitem(last=False)
                self._bytes -= sz

    def stats(self) -> dict[str, int]:
        with self._lock:
            self._prune_pointers()
            return {
                "object_hits": self.object_hits,
                "object_misses": self.object_misses,
                "bundle_hits": self.bundle_hits,
                "bundle_misses": self.bundle_misses,
                "pointer_hits": self.pointer_hits,
                "pointer_misses": self.pointer_misses,
                "cached_tables": len(self._objects),
                "cached_bundles": len(self._bundles),
                "cached_pointers": len(self._pointers),
                "cached_bytes": self._bytes,
            }

    def clear(self) -> None:
        with self._lock:
            self._objects.clear()
            self._bundles.clear()
            self._pointers.clear()
            self._bytes = 0
            self._bundle_bytes = 0
            self._tick = 0


_PROCESS_CACHE = _CatalogCache()
_WRITE_LOCK = threading.RLock()


class CatalogStore:
    """Atomic content-addressed relational master-data store on Dify session.storage."""

    def __init__(self, storage: Any, *, cache: _CatalogCache | None = None) -> None:
        _require(
            storage is not None,
            "STORE_UNAVAILABLE",
            "Plugin storage is not available.",
            status_code=503,
        )
        self.storage = storage
        self.cache = cache if cache is not None else _PROCESS_CACHE
        self._sid = _storage_scope(storage)

    def _kv_get_bytes(self, key: str) -> bytes | None:
        try:
            if not self.storage.exist(key):
                return None
            raw = self.storage.get(key)
        except Exception as exc:
            raise CatalogError(
                "STORE_IO_ERROR",
                f"Storage read failed for {key}: {exc}",
                status_code=503,
            ) from exc
        if raw is None:
            return None
        return raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)

    def _kv_get_json(self, key: str) -> Any:
        raw = self._kv_get_bytes(key)
        if raw is None:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise CatalogError(
                "STORE_CORRUPT", f"Corrupt JSON at {key}: {exc}", status_code=500
            ) from exc

    def _kv_set_bytes(self, key: str, raw: bytes) -> None:
        try:
            self.storage.set(key, raw)
        except Exception as exc:
            raise CatalogError(
                "STORE_IO_ERROR",
                f"Storage write failed for {key}: {exc}",
                status_code=503,
            ) from exc

    @staticmethod
    def _valid_actor(actor: str) -> str:
        a = str(actor or "operator").strip()
        _require(bool(ACTOR_RE.match(a)), "INVALID_ACTOR", f"Invalid actor {actor!r}.")
        return a

    def _put_table_obj(self, clean_doc: dict[str, Any]) -> dict[str, Any]:
        raw = canonical_bytes(clean_doc)
        _require(
            len(raw) <= MAX_OBJECT_BYTES,
            "TABLE_TOO_LARGE",
            f"Table {clean_doc['table']!r} is {len(raw)} bytes, exceeding 1 MiB limit.",
            detail={"bytes": len(raw), "limit": MAX_OBJECT_BYTES},
        )
        sha = sha256_bytes(raw)
        key = OBJ_PREFIX + sha
        if not self.storage.exist(key):
            self._kv_set_bytes(key, raw)
        self.cache.put_table(sha, clean_doc, len(raw))
        return {"sha256": sha, "bytes": len(raw), "rows": len(clean_doc["rows"])}

    def get_table_obj(
        self, sha256: str
    ) -> tuple[dict[str, Any], dict[tuple[str, ...], dict[str, Any]]] | None:
        _require(
            isinstance(sha256, str) and bool(SHA256_RE.match(sha256)),
            "INVALID_SHA256",
            f"Bad sha256 {sha256!r}.",
        )
        hit = self.cache.get_table(sha256)
        if hit is not None:
            return hit
        raw = self._kv_get_bytes(OBJ_PREFIX + sha256)
        if raw is None:
            return None
        _require(
            sha256_bytes(raw) == sha256,
            "OBJECT_DIGEST_MISMATCH",
            f"Digest mismatch for {sha256}.",
            status_code=500,
        )
        doc = json.loads(raw.decode("utf-8"))
        pk_index = self.cache.put_table(sha256, doc, len(raw))
        return deepcopy(doc), pk_index

    def get_pointer(self, *, fresh: bool = False) -> dict[str, Any] | None:
        if not fresh:
            ok, hit = self.cache.get_pointer(self._sid)
            if ok:
                return hit
        ptr = self._kv_get_json(PTR_KEY)
        self.cache.set_pointer(self._sid, ptr)
        return deepcopy(ptr) if isinstance(ptr, dict) else None

    def get_bundle(
        self, bundle_id: str, *, expected_sha256: str | None = None
    ) -> dict[str, Any] | None:
        _require(
            isinstance(bundle_id, str) and bool(BUNDLE_ID_RE.match(bundle_id)),
            "INVALID_BUNDLE_ID",
            f"Bad bundle_id {bundle_id!r}.",
        )
        hit = self.cache.get_bundle(
            self._sid, bundle_id, manifest_sha256=expected_sha256
        )
        if hit is not None:
            return hit
        raw = self._kv_get_bytes(BUNDLE_PREFIX + bundle_id)
        if raw is None:
            return None
        manifest = json.loads(raw.decode("utf-8"))
        self.cache.put_bundle(self._sid, bundle_id, manifest, len(raw))
        return deepcopy(manifest)

    def _commit_entries(
        self,
        next_entries: dict[str, dict[str, Any]],
        *,
        actor: str,
        action: str,
        summary: str,
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        cur_ptr = self.get_pointer(fresh=True)
        cur_seq = int(cur_ptr["seq"]) if cur_ptr else 0
        cur_bid = cur_ptr["bundle_id"] if cur_ptr else None
        if expected_seq is not None:
            _require(
                cur_seq == expected_seq,
                "CATALOG_SEQ_STALE",
                f"Catalog is at seq {cur_seq}, expected {expected_seq}.",
                status_code=409,
                detail={"current_seq": cur_seq, "expected_seq": expected_seq},
            )
        next_seq = cur_seq + 1
        now = utc_now()
        core_manifest = {
            "schema": SCHEMA_MANIFEST,
            "seq": next_seq,
            "parent_bundle_id": cur_bid,
            "created_at": now,
            "actor": actor,
            "summary": str(summary or "")[:200],
            "tables": dict(sorted(next_entries.items())),
        }
        bsha = sha256_doc(core_manifest)
        bid = f"cat_{next_seq:06d}_{bsha[:8]}"
        manifest = {**core_manifest, "bundle_id": bid, "bundle_sha256": bsha}
        mraw = canonical_bytes(manifest)
        _require(
            len(mraw) <= MAX_MANIFEST_BYTES,
            "MANIFEST_TOO_LARGE",
            "Catalog manifest exceeds 1.5 MiB.",
        )
        bkey = BUNDLE_PREFIX + bid
        self._kv_set_bytes(bkey, mraw)
        rb = self._kv_get_bytes(bkey)
        _require(
            rb is not None and sha256_bytes(rb) == sha256_bytes(mraw),
            "BUNDLE_READBACK_MISMATCH",
            "Read-back mismatch.",
            status_code=503,
        )
        self.cache.put_bundle(self._sid, bid, manifest, len(mraw))

        next_ptr = {
            "seq": next_seq,
            "bundle_id": bid,
            "bundle_sha256": bsha,
            "parent_bundle_id": cur_bid,
            "updated_at": now,
            "actor": actor,
            "summary": manifest["summary"],
        }
        self._kv_set_bytes(PTR_KEY, canonical_bytes(next_ptr))
        self.cache.set_pointer(self._sid, next_ptr)

        hist = self._kv_get_json(HISTORY_KEY)
        hlist = list(hist) if isinstance(hist, list) else []
        hlist.append(
            {
                "action": action,
                "seq": next_seq,
                "bundle_id": bid,
                "parent_bundle_id": cur_bid,
                "actor": actor,
                "at": now,
                "summary": manifest["summary"],
            }
        )
        self._kv_set_bytes(HISTORY_KEY, canonical_bytes(hlist[-MAX_HISTORY:]))
        return {
            "committed": True,
            "seq": next_seq,
            "bundle_id": bid,
            "bundle_sha256": bsha,
            "table_count": len(next_entries),
        }

    def _head_entries(self) -> dict[str, dict[str, Any]]:
        ptr = self.get_pointer(fresh=True)
        if not ptr:
            return {}
        m = self.get_bundle(ptr["bundle_id"])
        return deepcopy(m["tables"]) if m else {}

    def table_upsert(
        self,
        table_doc: dict[str, Any],
        *,
        actor: str = "operator",
        summary: str = "",
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        clean = validate_table_doc(table_doc)
        with _WRITE_LOCK:
            obj = self._put_table_obj(clean)
            entries = self._head_entries()
            prev = entries.get(clean["table"])
            entries[clean["table"]] = {
                "sha256": obj["sha256"],
                "bytes": obj["bytes"],
                "rows": obj["rows"],
                "primary_key": clean["primary_key"],
                "version_seq": (prev["version_seq"] if prev else 0) + 1,
            }
            res = self._commit_entries(
                entries,
                actor=aid,
                action="TABLE_UPSERT",
                summary=summary
                or f"Upsert table {clean['table']} ({obj['rows']} rows)",
                expected_seq=expected_seq,
            )
            return {
                **res,
                "table": clean["table"],
                "table_sha256": obj["sha256"],
                "rows": obj["rows"],
            }

    def row_upsert(
        self,
        table_name: str,
        rows_in: list[dict[str, Any]],
        *,
        actor: str = "operator",
        summary: str = "",
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        _require(
            isinstance(rows_in, list) and len(rows_in) >= 1,
            "ROWS_REQUIRED",
            "rows must be a non-empty list.",
        )
        with _WRITE_LOCK:
            cur = self.load_table(table_name, fresh=True)
            doc = deepcopy(cur["doc"])
            pk = doc["primary_key"]
            by_pk = {row_key_tuple(r, pk): i for i, r in enumerate(doc["rows"])}
            inserted = 0
            updated = 0
            for r in rows_in:
                _require(
                    isinstance(r, dict),
                    "ROW_INVALID",
                    "Each row must be a JSON object.",
                )
                k = row_key_tuple(r, pk)
                if k in by_pk:
                    doc["rows"][by_pk[k]] = deepcopy(r)
                    updated += 1
                else:
                    by_pk[k] = len(doc["rows"])
                    doc["rows"].append(deepcopy(r))
                    inserted += 1
            res = self.table_upsert(
                doc,
                actor=aid,
                summary=summary
                or f"Upsert {inserted} inserted / {updated} updated in {table_name}",
                expected_seq=expected_seq,
            )
            return {**res, "inserted": inserted, "updated": updated}

    def row_delete(
        self,
        table_name: str,
        key: dict[str, Any] | list[dict[str, Any]],
        *,
        actor: str = "operator",
        summary: str = "",
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        keys_list = [key] if isinstance(key, dict) else key
        _require(
            isinstance(keys_list, list)
            and len(keys_list) >= 1
            and all(isinstance(k, dict) and bool(k) for k in keys_list),
            "KEY_REQUIRED",
            "key must be a non-empty JSON object (or non-empty list of key objects).",
        )
        with _WRITE_LOCK:
            cur = self.load_table(table_name, fresh=True)
            doc = deepcopy(cur["doc"])
            pk = doc["primary_key"]
            target_ks = {row_key_tuple(k, pk) for k in keys_list}
            before = len(doc["rows"])
            doc["rows"] = [
                r for r in doc["rows"] if row_key_tuple(r, pk) not in target_ks
            ]
            deleted = before - len(doc["rows"])
            _require(
                deleted > 0,
                "ROW_NOT_FOUND",
                f"No row matching primary_key {key} in {table_name}.",
                status_code=404,
            )
            res = self.table_upsert(
                doc,
                actor=aid,
                summary=summary or f"Delete {deleted} row(s) from {table_name}",
                expected_seq=expected_seq,
            )
            return {**res, "deleted": deleted}

    def table_delete(
        self,
        table_name: str,
        *,
        actor: str = "operator",
        summary: str = "",
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        with _WRITE_LOCK:
            entries = self._head_entries()
            _require(
                table_name in entries,
                "TABLE_NOT_FOUND",
                f"Table {table_name!r} not found.",
                status_code=404,
            )
            entries.pop(table_name)
            res = self._commit_entries(
                entries,
                actor=aid,
                action="TABLE_DELETE",
                summary=summary or f"Delete table {table_name}",
                expected_seq=expected_seq,
            )
            return {**res, "deleted_table": table_name}

    def rollback(
        self,
        target_bundle_id: str,
        *,
        actor: str = "operator",
        reason: str = "",
        expected_seq: int | None = None,
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        with _WRITE_LOCK:
            target = self.get_bundle(target_bundle_id)
            _require(
                target is not None,
                "BUNDLE_NOT_FOUND",
                f"Bundle {target_bundle_id} not found.",
                status_code=404,
            )
            for tname, meta in target["tables"].items():
                _require(
                    self.get_table_obj(meta["sha256"]) is not None,
                    "BUNDLE_INCOMPLETE",
                    f"Missing object for {tname}.",
                    status_code=409,
                )
            cur = self.get_pointer(fresh=True)
            cur_seq = int(cur["seq"]) if cur else 0
            if expected_seq is not None:
                _require(
                    cur_seq == expected_seq,
                    "CATALOG_SEQ_STALE",
                    f"Catalog is at seq {cur_seq}, expected {expected_seq}.",
                    status_code=409,
                    detail={"current_seq": cur_seq, "expected_seq": expected_seq},
                )
            next_seq = cur_seq + 1
            now = utc_now()
            ptr = {
                "seq": next_seq,
                "bundle_id": target_bundle_id,
                "bundle_sha256": target["bundle_sha256"],
                "parent_bundle_id": cur["bundle_id"] if cur else None,
                "updated_at": now,
                "actor": aid,
                "summary": f"ROLLBACK -> {target_bundle_id}: {str(reason or '')[:140]}",
            }
            self._kv_set_bytes(PTR_KEY, canonical_bytes(ptr))
            self.cache.set_pointer(self._sid, ptr)
            hist = self._kv_get_json(HISTORY_KEY)
            hlist = list(hist) if isinstance(hist, list) else []
            hlist.append(
                {
                    "action": "ROLLBACK",
                    "seq": next_seq,
                    "bundle_id": target_bundle_id,
                    "actor": aid,
                    "at": now,
                    "summary": ptr["summary"],
                }
            )
            self._kv_set_bytes(HISTORY_KEY, canonical_bytes(hlist[-MAX_HISTORY:]))
            return {
                "rolled_back": True,
                "seq": next_seq,
                "to_bundle_id": target_bundle_id,
            }

    def load_table(
        self, table_name: str, *, bundle_id: str | None = None, fresh: bool = False
    ) -> dict[str, Any]:
        if bundle_id:
            manifest = self.get_bundle(bundle_id)
            _require(
                manifest is not None,
                "BUNDLE_NOT_FOUND",
                f"Bundle {bundle_id} not found.",
                status_code=404,
            )
        else:
            ptr = self.get_pointer(fresh=fresh)
            _require(
                ptr is not None,
                "TABLE_NOT_FOUND",
                f"Catalog is empty; table {table_name!r} not found.",
                status_code=404,
            )
            manifest = self.get_bundle(
                ptr["bundle_id"], expected_sha256=ptr.get("bundle_sha256")
            )
            _require(
                manifest is not None,
                "BUNDLE_NOT_FOUND",
                "Active catalog bundle missing.",
                status_code=500,
            )
        meta = manifest["tables"].get(table_name)
        _require(
            meta is not None,
            "TABLE_NOT_FOUND",
            f"Table {table_name!r} not found in bundle {manifest['bundle_id']}.",
            status_code=404,
        )
        loaded = self.get_table_obj(meta["sha256"])
        _require(
            loaded is not None,
            "OBJECT_MISSING",
            f"Table object missing for {table_name!r}.",
            status_code=500,
        )
        doc, pk_index = loaded
        return {
            "table": table_name,
            "bundle_id": manifest["bundle_id"],
            "sha256": meta["sha256"],
            "version_seq": meta.get("version_seq"),
            "doc": doc,
            "pk_index": pk_index,
        }

    def list_tables(self, *, bundle_id: str | None = None) -> dict[str, Any]:
        if bundle_id:
            manifest = self.get_bundle(bundle_id)
            _require(
                manifest is not None,
                "BUNDLE_NOT_FOUND",
                f"Bundle {bundle_id} not found.",
                status_code=404,
            )
        else:
            ptr = self.get_pointer()
            if not ptr:
                return {"bundle_id": None, "tables": []}
            manifest = self.get_bundle(
                ptr["bundle_id"], expected_sha256=ptr.get("bundle_sha256")
            )
            if not manifest:
                return {"bundle_id": None, "tables": []}
        out = []
        for tname, meta in sorted(manifest["tables"].items()):
            out.append({"table": tname, **meta})
        return {
            "bundle_id": manifest["bundle_id"],
            "seq": manifest["seq"],
            "tables": out,
        }

    def export_snapshot(self, *, bundle_id: str | None = None) -> dict[str, Any]:
        if bundle_id:
            manifest = self.get_bundle(bundle_id)
        else:
            ptr = self.get_pointer(fresh=True)
            manifest = (
                self.get_bundle(
                    ptr["bundle_id"], expected_sha256=ptr.get("bundle_sha256")
                )
                if ptr
                else None
            )
        _require(
            manifest is not None,
            "BUNDLE_NOT_FOUND",
            "No catalog snapshot available to export.",
            status_code=404,
        )
        objects: dict[str, dict[str, Any]] = {}
        for meta in manifest["tables"].values():
            sha = meta["sha256"]
            if sha not in objects:
                loaded = self.get_table_obj(sha)
                _require(
                    loaded is not None,
                    "OBJECT_MISSING",
                    f"Missing object {sha}.",
                    status_code=500,
                )
                objects[sha] = loaded[0]
        return {
            "schema": SCHEMA_EXPORT,
            "exported_at": utc_now(),
            "manifest": manifest,
            "objects": objects,
        }

    def import_snapshot(
        self,
        export_doc: dict[str, Any],
        *,
        actor: str = "backup-restore",
        summary: str = "",
    ) -> dict[str, Any]:
        aid = self._valid_actor(actor)
        _require(
            isinstance(export_doc, dict) and export_doc.get("schema") == SCHEMA_EXPORT,
            "INVALID_EXPORT",
            "Expected data-catalog.bundle-export/v1.",
        )
        manifest = export_doc.get("manifest")
        objects = export_doc.get("objects")
        _require(
            isinstance(manifest, dict) and isinstance(objects, dict),
            "INVALID_EXPORT",
            "Export requires manifest and objects.",
        )
        with _WRITE_LOCK:
            entries: dict[str, dict[str, Any]] = {}
            for tname, meta in manifest.get("tables", {}).items():
                doc = objects.get(meta["sha256"])
                _require(
                    doc is not None,
                    "EXPORT_OBJECT_MISSING",
                    f"Missing object for {tname}.",
                )
                clean = validate_table_doc(doc)
                obj = self._put_table_obj(clean)
                _require(
                    obj["sha256"] == meta["sha256"],
                    "EXPORT_DIGEST_MISMATCH",
                    f"Digest mismatch for {tname}.",
                )
                entries[tname] = {**meta}
            return self._commit_entries(
                entries,
                actor=aid,
                action="IMPORT",
                summary=summary or f"Imported {manifest.get('bundle_id', 'backup')}",
            )

    def history(self, limit: int = 50) -> list[dict[str, Any]]:
        h = self._kv_get_json(HISTORY_KEY)
        if not isinstance(h, list):
            return []
        n = max(1, min(int(limit), MAX_HISTORY))
        return list(reversed(h[-n:]))

    def _kv_delete(self, key: str) -> bool:
        try:
            if not self.storage.exist(key):
                return False
            self.storage.delete(key)
            return True
        except Exception as exc:
            raise CatalogError(
                "STORE_IO_ERROR",
                f"Storage delete failed for {key}: {exc}",
                status_code=503,
            ) from exc

    def gc_plan(self, *, keep_bundles: int = 30) -> dict[str, Any]:
        _require(
            isinstance(keep_bundles, int)
            and not isinstance(keep_bundles, bool)
            and 1 <= keep_bundles <= MAX_HISTORY,
            "INVALID_GC_KEEP",
            f"keep_bundles must be 1..{MAX_HISTORY}.",
        )
        hist = self.history(MAX_HISTORY)
        keep_ids: set[str] = set()
        ptr = self.get_pointer(fresh=True)
        if ptr and ptr.get("bundle_id"):
            keep_ids.add(ptr["bundle_id"])
        for h in hist[:keep_bundles]:
            if h.get("bundle_id"):
                keep_ids.add(h["bundle_id"])
        keep_objs: set[str] = set()
        live_bytes = 0
        for bid in sorted(keep_ids):
            b = self.get_bundle(bid)
            if b:
                for meta in b.get("tables", {}).values():
                    if meta["sha256"] not in keep_objs:
                        keep_objs.add(meta["sha256"])
                        live_bytes += int(meta.get("bytes", 0))
        all_hist_ids = {h["bundle_id"] for h in hist if h.get("bundle_id")}
        reclaim_bundles = sorted(all_hist_ids - keep_ids)
        reclaim_objs: set[str] = set()
        reclaim_bytes = 0
        for bid in reclaim_bundles:
            b = self.get_bundle(bid)
            if b:
                for meta in b.get("tables", {}).values():
                    sha = meta["sha256"]
                    if sha not in keep_objs and sha not in reclaim_objs:
                        reclaim_objs.add(sha)
                        reclaim_bytes += int(meta.get("bytes", 0))
        plan = {
            "keep_bundles": sorted(keep_ids),
            "reclaim_bundles": reclaim_bundles,
            "reclaim_objects": sorted(reclaim_objs),
            "live_object_count": len(keep_objs),
            "live_object_bytes": live_bytes,
            "reclaim_object_bytes": reclaim_bytes,
        }
        plan["plan_sha256"] = sha256_doc(plan)
        return plan

    def gc_apply(self, *, keep_bundles: int = 30, plan_sha256: str) -> dict[str, Any]:
        with _WRITE_LOCK:
            plan = self.gc_plan(keep_bundles=keep_bundles)
            _require(
                plan["plan_sha256"] == plan_sha256,
                "GC_PLAN_CHANGED",
                "GC plan changed since preview; re-run gc_plan first.",
                status_code=409,
            )
            del_b = 0
            for bid in plan["reclaim_bundles"]:
                if self._kv_delete(BUNDLE_PREFIX + bid):
                    del_b += 1
                self.cache.remove_bundle(self._sid, bid)
            del_o = 0
            for sha in plan["reclaim_objects"]:
                if self._kv_delete(OBJ_PREFIX + sha):
                    del_o += 1
                self.cache.remove_table(sha)
            return {
                "applied": True,
                "deleted_bundles": del_b,
                "deleted_objects": del_o,
                "reclaimed_bytes": plan["reclaim_object_bytes"],
                "plan_sha256": plan_sha256,
            }

    def status(self) -> dict[str, Any]:
        ptr = self.get_pointer(fresh=True)
        m = self.get_bundle(ptr["bundle_id"]) if ptr else None
        return {
            "backend": "CatalogStore",
            "stable": ptr,
            "table_count": len(m["tables"]) if m else 0,
            "history_count": len(self.history(MAX_HISTORY)),
            "cache": self.cache.stats(),
        }
