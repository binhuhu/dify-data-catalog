"""Isolated per-key runtime uniqueness & idempotency guard (e.g. Issue deduplication) on Dify session.storage.

Stored in an isolated per-key namespace `cat:v1:uniq:<namespace>:<sha256(key)>` (~200 B per record),
completely separate from master-data snapshots.

Consistency note:
  - Dify session.storage exposes exist/get/set/delete without atomic CAS/SETNX.
  - Within one plugin process, a mutex guarantees strict atomic check-and-claim;
    across multiple pods under tight simultaneous races (<5ms), guarantees best-effort idempotency.
  - When migrating to a dedicated PostgreSQL / Redis backend later, only this adapter swaps;
    callers and `issue_identity_rules` schema stay unchanged.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
import time
from typing import Any

from catalog_engine.store import _require, _storage_scope, canonical_bytes, utc_now

UNIQ_PREFIX = "cat:v1:uniq:"
UNIQ_INDEX_KEY = "cat:v1:uniq_idx"
NS_RE = re.compile(r"^[a-z][a-z0-9._-]{0,47}$")
DEFAULT_TTL_SECONDS = 72 * 3600
MAX_TTL_SECONDS = 365 * 24 * 3600
OPPORTUNISTIC_PRUNE_LIMIT = 16
MAX_INDEX_ENTRIES = 4096
CONSISTENCY_LEVEL = "BEST_EFFORT_KV_IDEMPOTENCY"

_GUARD_LOCK = threading.RLock()
_INDEX_CACHE: dict[str, dict[str, float]] = {}


def _key_hash(key_obj: Any) -> str:
    return hashlib.sha256(canonical_bytes(key_obj)).hexdigest()


class IssueUniqueGuard:
    def __init__(self, storage: Any) -> None:
        _require(
            storage is not None,
            "STORE_UNAVAILABLE",
            "Plugin storage is not available.",
            status_code=503,
        )
        self.storage = storage
        self._scope = _storage_scope(storage)

    @staticmethod
    def _valid_namespace(namespace: str) -> str:
        ns = str(namespace or "").strip()
        _require(
            bool(NS_RE.match(ns)),
            "INVALID_NAMESPACE",
            f"Invalid namespace {namespace!r}.",
        )
        return ns

    @classmethod
    def _storage_key(cls, namespace: str, unique_key: Any) -> tuple[str, str]:
        ns = cls._valid_namespace(namespace)
        _require(
            unique_key is not None and unique_key != "",
            "UNIQUE_KEY_REQUIRED",
            "unique_key is required.",
        )
        kh = _key_hash(unique_key)
        return f"{UNIQ_PREFIX}{ns}:{kh}", kh

    def _read_rec(self, skey: str) -> dict[str, Any] | None:
        if not self.storage.exist(skey):
            return None
        raw = self.storage.get(skey)
        if raw is None:
            return None
        data = json.loads(
            raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        )
        return data if isinstance(data, dict) else None

    def _load_index_locked(self) -> dict[str, float]:
        cached = _INDEX_CACHE.get(self._scope)
        if cached is not None:
            return dict(cached)
        idx: dict[str, float] = {}
        if self.storage.exist(UNIQ_INDEX_KEY):
            raw = self.storage.get(UNIQ_INDEX_KEY)
            if raw is not None:
                try:
                    parsed = json.loads(
                        raw.decode("utf-8")
                        if isinstance(raw, (bytes, bytearray))
                        else raw
                    )
                    if isinstance(parsed, dict):
                        for k, v in parsed.items():
                            if isinstance(k, str) and k.startswith(UNIQ_PREFIX):
                                idx[k] = float(v)
                except Exception:
                    idx = {}
        if len(_INDEX_CACHE) >= 256:
            _INDEX_CACHE.pop(next(iter(_INDEX_CACHE)), None)
        _INDEX_CACHE[self._scope] = dict(idx)
        return idx

    def _save_index_locked(self, idx: dict[str, float]) -> None:
        ordered = sorted(idx.items(), key=lambda kv: kv[1])
        if len(ordered) > MAX_INDEX_ENTRIES:
            overflow = ordered[: len(ordered) - MAX_INDEX_ENTRIES]
            for skey, _ in overflow:
                if self.storage.exist(skey):
                    self.storage.delete(skey)
            ordered = ordered[len(ordered) - MAX_INDEX_ENTRIES :]
        clean = dict(ordered)
        if clean:
            self.storage.set(UNIQ_INDEX_KEY, canonical_bytes(clean))
        elif self.storage.exist(UNIQ_INDEX_KEY):
            self.storage.delete(UNIQ_INDEX_KEY)
        if len(_INDEX_CACHE) >= 256 and self._scope not in _INDEX_CACHE:
            _INDEX_CACHE.pop(next(iter(_INDEX_CACHE)), None)
        _INDEX_CACHE[self._scope] = dict(clean)

    def _prune_expired_locked(
        self,
        now: float,
        *,
        namespace: str | None = None,
        limit: int = OPPORTUNISTIC_PRUNE_LIMIT,
    ) -> tuple[int, int]:
        idx = self._load_index_locked()
        if not idx:
            return 0, 0
        ns_prefix = f"{UNIQ_PREFIX}{namespace}:" if namespace else UNIQ_PREFIX
        candidates = sorted(
            (
                (skey, exp)
                for skey, exp in idx.items()
                if exp <= now and skey.startswith(ns_prefix)
            ),
            key=lambda kv: kv[1],
        )[:limit]
        if not candidates:
            rem = sum(1 for k in idx if k.startswith(ns_prefix))
            return 0, rem
        purged = 0
        dirty = False
        for skey, _ in candidates:
            rec = self._read_rec(skey)
            if rec is None:
                idx.pop(skey, None)
                dirty = True
                continue
            rec_exp = float(rec.get("expires_at_ts", 0))
            if rec_exp <= now:
                self.storage.delete(skey)
                idx.pop(skey, None)
                purged += 1
                dirty = True
            else:
                idx[skey] = rec_exp
                dirty = True
        if dirty:
            self._save_index_locked(idx)
        rem = sum(1 for k in idx if k.startswith(ns_prefix))
        return purged, rem

    def check(
        self, namespace: str, unique_key: Any, *, now_ts: float | None = None
    ) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        now = time.time() if now_ts is None else float(now_ts)
        rec = self._read_rec(skey)
        active = rec is not None and float(rec.get("expires_at_ts", 0)) > now
        return {
            "status": "SUCCEEDED",
            "op": "CHECK",
            "namespace": namespace,
            "key_sha256": kh,
            "exists": active,
            "expired": rec is not None and not active,
            "record": rec if active else None,
            "consistency_level": CONSISTENCY_LEVEL,
        }

    def claim(
        self,
        namespace: str,
        unique_key: Any,
        *,
        owner_id: str = "",
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
        metadata: dict[str, Any] | None = None,
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        ttl = int(ttl_seconds)
        _require(
            1 <= ttl <= MAX_TTL_SECONDS,
            "INVALID_TTL",
            f"ttl_seconds must be 1..{MAX_TTL_SECONDS}.",
        )
        now = time.time() if now_ts is None else float(now_ts)
        with _GUARD_LOCK:
            purged, _ = self._prune_expired_locked(now, limit=OPPORTUNISTIC_PRUNE_LIMIT)
            existing = self._read_rec(skey)
            if existing is not None and float(existing.get("expires_at_ts", 0)) > now:
                return {
                    "status": "SUCCEEDED",
                    "op": "CLAIM",
                    "claimed": False,
                    "duplicate": True,
                    "namespace": namespace,
                    "key_sha256": kh,
                    "existing_record": existing,
                    "opportunistically_purged": purged,
                    "consistency_level": CONSISTENCY_LEVEL,
                }
            exp_ts = round(now + ttl, 3)
            rec = {
                "namespace": namespace,
                "key_sha256": kh,
                "owner_id": str(owner_id or "")[:128],
                "metadata": metadata if isinstance(metadata, dict) else {},
                "created_at": utc_now(),
                "created_at_ts": now,
                "expires_at_ts": exp_ts,
                "ttl_seconds": ttl,
            }
            raw = canonical_bytes(rec)
            _require(
                len(raw) <= 16384,
                "RECORD_TOO_LARGE",
                "Unique guard record exceeds 16 KiB.",
            )
            self.storage.set(skey, raw)
            idx = self._load_index_locked()
            idx[skey] = exp_ts
            self._save_index_locked(idx)
            return {
                "status": "SUCCEEDED",
                "op": "CLAIM",
                "claimed": True,
                "duplicate": False,
                "namespace": namespace,
                "key_sha256": kh,
                "record": rec,
                "opportunistically_purged": purged,
                "consistency_level": CONSISTENCY_LEVEL,
            }

    def release(self, namespace: str, unique_key: Any) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        with _GUARD_LOCK:
            existed = self.storage.exist(skey)
            if existed:
                self.storage.delete(skey)
            idx = self._load_index_locked()
            if skey in idx:
                idx.pop(skey, None)
                self._save_index_locked(idx)
            return {
                "status": "SUCCEEDED",
                "op": "RELEASE",
                "released": bool(existed),
                "namespace": namespace,
                "key_sha256": kh,
                "consistency_level": CONSISTENCY_LEVEL,
            }

    def purge_expired(
        self,
        namespace: str | None = None,
        *,
        limit: int = 256,
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        ns = (
            self._valid_namespace(namespace)
            if namespace is not None and str(namespace).strip() != ""
            else None
        )
        lim = int(limit)
        _require(
            1 <= lim <= MAX_INDEX_ENTRIES,
            "INVALID_LIMIT",
            f"limit must be 1..{MAX_INDEX_ENTRIES}.",
        )
        now = time.time() if now_ts is None else float(now_ts)
        with _GUARD_LOCK:
            purged, remaining = self._prune_expired_locked(now, namespace=ns, limit=lim)
            return {
                "status": "SUCCEEDED",
                "op": "PURGE_EXPIRED",
                "namespace": ns,
                "purged": purged,
                "remaining_tracked": remaining,
                "consistency_level": CONSISTENCY_LEVEL,
            }
