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

from catalog_engine.store import _require, canonical_bytes, utc_now

UNIQ_PREFIX = "cat:v1:uniq:"
NS_RE = re.compile(r"^[a-z][a-z0-9._-]{0,47}$")
DEFAULT_TTL_SECONDS = 72 * 3600
MAX_TTL_SECONDS = 365 * 24 * 3600
CONSISTENCY_LEVEL = "BEST_EFFORT_KV_IDEMPOTENCY"

_GUARD_LOCK = threading.RLock()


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

    @staticmethod
    def _storage_key(namespace: str, unique_key: Any) -> tuple[str, str]:
        ns = str(namespace or "").strip()
        _require(
            bool(NS_RE.match(ns)),
            "INVALID_NAMESPACE",
            f"Invalid namespace {namespace!r}.",
        )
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
                    "consistency_level": CONSISTENCY_LEVEL,
                }
            rec = {
                "namespace": namespace,
                "key_sha256": kh,
                "owner_id": str(owner_id or "")[:128],
                "metadata": metadata if isinstance(metadata, dict) else {},
                "created_at": utc_now(),
                "created_at_ts": now,
                "expires_at_ts": now + ttl,
                "ttl_seconds": ttl,
            }
            raw = canonical_bytes(rec)
            _require(
                len(raw) <= 16384,
                "RECORD_TOO_LARGE",
                "Unique guard record exceeds 16 KiB.",
            )
            self.storage.set(skey, raw)
            return {
                "status": "SUCCEEDED",
                "op": "CLAIM",
                "claimed": True,
                "duplicate": False,
                "namespace": namespace,
                "key_sha256": kh,
                "record": rec,
                "consistency_level": CONSISTENCY_LEVEL,
            }

    def release(self, namespace: str, unique_key: Any) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        with _GUARD_LOCK:
            existed = self.storage.exist(skey)
            if existed:
                self.storage.delete(skey)
            return {
                "status": "SUCCEEDED",
                "op": "RELEASE",
                "released": bool(existed),
                "namespace": namespace,
                "key_sha256": kh,
                "consistency_level": CONSISTENCY_LEVEL,
            }
