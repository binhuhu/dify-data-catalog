"""Isolated per-key runtime uniqueness & idempotency guard (e.g. Issue deduplication) on Dify session.storage.

Stored in an isolated per-key namespace `cat:v1:uniq:<namespace>:<sha256(key)>` (~200 B per record),
indexed across 256 bounded hash-sharded buckets `cat:v1:uniq_bkt:00..ff` (max 512 entries/bucket =
131,072 total active locks; each full bucket is ~50-72 KB raw / ~100-144 KB hex, <3% of Dify's
5 MiB stdio hex JSON frame cap), with a tiny `cat:v1:uniq_meta` summary (~8 KB max) and seamless
lazy migration from legacy monolithic `cat:v1:uniq_idx`.

Consistency note:
  - Dify session.storage exposes exist/get/set/delete without atomic CAS/SETNX.
  - Within one plugin process, a mutex guarantees strict atomic check-and-claim;
    across multiple pods under tight simultaneous races (<5ms), guarantees best-effort idempotency.
  - Unexpired active locks are NEVER silently evicted or dropped into untracked KV orphans: if all
    512 slots of a shard are occupied by unexpired locks, `claim()` refuses cleanly BEFORE writing
    `skey` with `CatalogError("UNIQUE_GUARD_CAPACITY", ...)`.
"""

from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import re
import threading
import time
from typing import Any

from catalog_engine.store import (
    CatalogError,
    _require,
    _storage_scope,
    canonical_bytes,
    utc_now,
)

UNIQ_PREFIX = "cat:v1:uniq:"
UNIQ_INDEX_KEY = "cat:v1:uniq_idx"  # legacy monolithic index (lazily migrated & deleted)
UNIQ_BUCKET_PREFIX = "cat:v1:uniq_bkt:"
UNIQ_META_KEY = "cat:v1:uniq_meta"

NUM_BUCKETS = 256
MAX_BUCKET_ENTRIES = 512
MAX_INDEX_ENTRIES = NUM_BUCKETS * MAX_BUCKET_ENTRIES  # 131,072 total active locks
ALL_BUCKET_IDS: tuple[str, ...] = tuple(f"{i:02x}" for i in range(NUM_BUCKETS))
_HEX2_RE = re.compile(r"^[0-9a-f]{2}$")

NS_RE = re.compile(r"^[a-z][a-z0-9._-]{0,47}$")
DEFAULT_TTL_SECONDS = 72 * 3600
MAX_TTL_SECONDS = 365 * 24 * 3600
UNEXPIRED_EVICTION_GUARD = True
OPPORTUNISTIC_PRUNE_LIMIT = 16
CONSISTENCY_LEVEL = "BEST_EFFORT_KV_IDEMPOTENCY"

_MAX_CACHED_SCOPES = 256
_MAX_CACHED_BUCKETS = 2048

_GUARD_LOCK = threading.RLock()
_META_CACHE: OrderedDict[str, dict[str, dict[str, Any]]] = OrderedDict()
_BUCKET_CACHE: OrderedDict[tuple[str, str], dict[str, float]] = OrderedDict()
_MIGRATED_SCOPES: set[str] = set()


def clear_unique_guard_cache() -> None:
    with _GUARD_LOCK:
        _META_CACHE.clear()
        _BUCKET_CACHE.clear()
        _MIGRATED_SCOPES.clear()


def _key_hash(key_obj: Any) -> str:
    return hashlib.sha256(canonical_bytes(key_obj)).hexdigest()


def _bucket_id_for_skey(skey: str) -> str:
    tail = skey.rsplit(":", 1)[-1]
    if len(tail) == 64 and _HEX2_RE.match(tail[:2]):
        return tail[:2]
    return hashlib.sha256(skey.encode("utf-8")).hexdigest()[:2]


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
        self._is_dify_stdio = getattr(
            type(storage), "__module__", ""
        ).startswith("dify_plugin")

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

    @staticmethod
    def _bucket_key(bid: str) -> str:
        return f"{UNIQ_BUCKET_PREFIX}{bid}"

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

    def _put_meta_cache_locked(self, meta: dict[str, dict[str, Any]]) -> None:
        snap = {k: {"m": float(v["m"]), "n": int(v["n"])} for k, v in meta.items()}
        if self._scope in _META_CACHE:
            _META_CACHE.move_to_end(self._scope)
        elif len(_META_CACHE) >= _MAX_CACHED_SCOPES:
            _META_CACHE.popitem(last=False)
        _META_CACHE[self._scope] = snap

    def _put_bucket_cache_locked(self, bid: str, bkt: dict[str, float]) -> None:
        ckey = (self._scope, bid)
        if not bkt:
            _BUCKET_CACHE.pop(ckey, None)
            return
        snap = dict(bkt)
        if ckey in _BUCKET_CACHE:
            _BUCKET_CACHE.move_to_end(ckey)
        elif len(_BUCKET_CACHE) >= _MAX_CACHED_BUCKETS:
            _BUCKET_CACHE.popitem(last=False)
        _BUCKET_CACHE[ckey] = snap

    def _restore_cache_locked(
        self,
        bid: str,
        prev_bkt: dict[str, float],
        prev_meta: dict[str, dict[str, Any]],
    ) -> None:
        self._put_bucket_cache_locked(bid, prev_bkt)
        self._put_meta_cache_locked(prev_meta)

    def _load_meta_locked(self) -> dict[str, dict[str, Any]]:
        cached = _META_CACHE.get(self._scope)
        if cached is not None:
            _META_CACHE.move_to_end(self._scope)
            return {
                k: {"m": float(v["m"]), "n": int(v["n"])} for k, v in cached.items()
            }
        meta: dict[str, dict[str, Any]] = {}
        corrupted = False
        if self.storage.exist(UNIQ_META_KEY):
            raw = self.storage.get(UNIQ_META_KEY)
            if raw is not None:
                try:
                    parsed = json.loads(
                        raw.decode("utf-8")
                        if isinstance(raw, (bytes, bytearray))
                        else raw
                    )
                    if isinstance(parsed, dict):
                        for bid, info in parsed.items():
                            if (
                                isinstance(bid, str)
                                and _HEX2_RE.match(bid)
                                and isinstance(info, dict)
                                and int(info.get("n", 0)) > 0
                            ):
                                meta[bid] = {
                                    "m": float(info["m"]),
                                    "n": int(info["n"]),
                                }
                    else:
                        corrupted = True
                except Exception:
                    corrupted = True
        if corrupted:
            meta = {}
            for bid in ALL_BUCKET_IDS:
                bkt = self._load_bucket_locked(bid)
                if bkt:
                    meta[bid] = {"m": min(bkt.values()), "n": len(bkt)}
        self._put_meta_cache_locked(meta)
        return {k: {"m": float(v["m"]), "n": int(v["n"])} for k, v in meta.items()}

    def _save_meta_locked(self, meta: dict[str, dict[str, Any]]) -> None:
        clean = {
            bid: {"m": float(info["m"]), "n": int(info["n"])}
            for bid, info in sorted(meta.items())
            if int(info.get("n", 0)) > 0
        }
        if clean:
            self.storage.set(
                UNIQ_META_KEY,
                json.dumps(clean, separators=(",", ":")).encode("utf-8"),
            )
        elif self.storage.exist(UNIQ_META_KEY):
            self.storage.delete(UNIQ_META_KEY)
        self._put_meta_cache_locked(clean)

    def _load_bucket_locked(self, bid: str) -> dict[str, float]:
        ckey = (self._scope, bid)
        cached = _BUCKET_CACHE.get(ckey)
        if cached is not None:
            _BUCKET_CACHE.move_to_end(ckey)
            return dict(cached)
        bkt: dict[str, float] = {}
        bkey = self._bucket_key(bid)
        if self.storage.exist(bkey):
            raw = self.storage.get(bkey)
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
                                bkt[k] = float(v)
                except Exception:
                    bkt = {}
        self._put_bucket_cache_locked(bid, bkt)
        return dict(bkt)

    def _write_bucket_only_locked(
        self,
        bid: str,
        bkt: dict[str, float],
        meta: dict[str, dict[str, Any]],
    ) -> None:
        bkey = self._bucket_key(bid)
        if bkt:
            self.storage.set(
                bkey,
                json.dumps(bkt, separators=(",", ":")).encode("utf-8"),
            )
            meta[bid] = {"m": min(bkt.values()), "n": len(bkt)}
        else:
            if self.storage.exist(bkey):
                self.storage.delete(bkey)
            meta.pop(bid, None)
        self._put_bucket_cache_locked(bid, bkt)

    def _save_bucket_and_meta_locked(
        self,
        bid: str,
        bkt: dict[str, float],
        meta: dict[str, dict[str, Any]],
    ) -> None:
        self._write_bucket_only_locked(bid, bkt, meta)
        self._save_meta_locked(meta)

    def _ensure_legacy_migrated_locked(self, now: float | None = None) -> None:
        if self._is_dify_stdio and self._scope in _MIGRATED_SCOPES:
            return
        if not self.storage.exist(UNIQ_INDEX_KEY):
            _MIGRATED_SCOPES.add(self._scope)
            return
        ts = time.time() if now is None else float(now)
        raw = self.storage.get(UNIQ_INDEX_KEY)
        legacy_entries: dict[str, float] = {}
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
                            legacy_entries[k] = float(v)
            except Exception:
                legacy_entries = {}

        if legacy_entries:
            grouped: dict[str, dict[str, float]] = {}
            for skey, exp in legacy_entries.items():
                bid = _bucket_id_for_skey(skey)
                grouped.setdefault(bid, {})[skey] = exp
            meta = self._load_meta_locked()
            for bid, incoming in grouped.items():
                bkt = self._load_bucket_locked(bid)
                bkt.update(incoming)
                if len(bkt) > MAX_BUCKET_ENTRIES:
                    self._purge_expired_in_bucket_dict_locked(bkt, ts)
                self._write_bucket_only_locked(bid, bkt, meta)
            self._save_meta_locked(meta)

        if self.storage.exist(UNIQ_INDEX_KEY):
            self.storage.delete(UNIQ_INDEX_KEY)
        _MIGRATED_SCOPES.add(self._scope)

    def _purge_expired_in_bucket_dict_locked(
        self, bkt: dict[str, float], now: float
    ) -> tuple[int, bool]:
        purged = 0
        dirty = False
        for skey, exp in list(bkt.items()):
            if exp > now:
                continue
            rec = self._read_rec(skey)
            if rec is None:
                bkt.pop(skey, None)
                dirty = True
                continue
            rec_exp = float(rec.get("expires_at_ts", 0))
            if rec_exp <= now:
                if self.storage.exist(skey):
                    self.storage.delete(skey)
                bkt.pop(skey, None)
                purged += 1
                dirty = True
            elif rec_exp != exp:
                bkt[skey] = rec_exp
                dirty = True
        return purged, dirty

    def _count_remaining_locked(
        self, meta: dict[str, dict[str, Any]], ns_prefix: str | None
    ) -> int:
        if not ns_prefix or ns_prefix == UNIQ_PREFIX:
            return sum(int(info["n"]) for info in meta.values())
        total = 0
        for bid in meta:
            bkt = self._load_bucket_locked(bid)
            total += sum(1 for k in bkt if k.startswith(ns_prefix))
        return total

    def _prune_expired_locked(
        self,
        now: float,
        *,
        namespace: str | None = None,
        limit: int = OPPORTUNISTIC_PRUNE_LIMIT,
    ) -> tuple[int, int]:
        meta = self._load_meta_locked()
        if not meta:
            return 0, 0
        ns_prefix = f"{UNIQ_PREFIX}{namespace}:" if namespace else UNIQ_PREFIX
        expired_bids = [
            bid
            for bid, info in sorted(meta.items(), key=lambda kv: float(kv[1]["m"]))
            if float(info["m"]) <= now
        ]
        if not expired_bids:
            return 0, self._count_remaining_locked(meta, ns_prefix)

        loaded_bkts: dict[str, dict[str, float]] = {}
        candidates: list[tuple[float, str, str]] = []
        for bid in expired_bids:
            bkt = self._load_bucket_locked(bid)
            loaded_bkts[bid] = bkt
            for skey, exp in bkt.items():
                if exp <= now and skey.startswith(ns_prefix):
                    candidates.append((exp, bid, skey))

        if not candidates:
            # Refresh stale min_exp metadata if any bucket had only other-namespace or already-missing entries
            meta_dirty = False
            for bid, bkt in loaded_bkts.items():
                if not bkt and bid in meta:
                    self._write_bucket_only_locked(bid, bkt, meta)
                    meta_dirty = True
                elif bkt:
                    cur_min = min(bkt.values())
                    if cur_min != meta[bid]["m"] or len(bkt) != meta[bid]["n"]:
                        meta[bid] = {"m": cur_min, "n": len(bkt)}
                        meta_dirty = True
            if meta_dirty:
                self._save_meta_locked(meta)
            return 0, self._count_remaining_locked(meta, ns_prefix)

        candidates.sort(key=lambda item: item[0])
        selected = candidates[:limit]
        purged = 0
        dirty_bids: set[str] = set()
        for _, bid, skey in selected:
            bkt = loaded_bkts[bid]
            rec = self._read_rec(skey)
            if rec is None:
                bkt.pop(skey, None)
                dirty_bids.add(bid)
                continue
            rec_exp = float(rec.get("expires_at_ts", 0))
            if rec_exp <= now:
                if self.storage.exist(skey):
                    self.storage.delete(skey)
                bkt.pop(skey, None)
                purged += 1
                dirty_bids.add(bid)
            else:
                bkt[skey] = rec_exp
                dirty_bids.add(bid)

        if dirty_bids:
            for bid in sorted(dirty_bids):
                self._write_bucket_only_locked(bid, loaded_bkts[bid], meta)
            self._save_meta_locked(meta)

        return purged, self._count_remaining_locked(meta, ns_prefix)

    def check(
        self, namespace: str, unique_key: Any, *, now_ts: float | None = None
    ) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        now = time.time() if now_ts is None else float(now_ts)
        with _GUARD_LOCK:
            self._ensure_legacy_migrated_locked(now)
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
        bid = kh[:2]
        ttl = int(ttl_seconds)
        _require(
            1 <= ttl <= MAX_TTL_SECONDS,
            "INVALID_TTL",
            f"ttl_seconds must be 1..{MAX_TTL_SECONDS}.",
        )
        now = time.time() if now_ts is None else float(now_ts)
        with _GUARD_LOCK:
            self._ensure_legacy_migrated_locked(now)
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

            bkt = self._load_bucket_locked(bid)
            meta = self._load_meta_locked()

            # If an expired record existed at this exact skey and wasn't among the 16 pruned above, clean it first
            if existing is not None:
                if self.storage.exist(skey):
                    self.storage.delete(skey)
                if skey in bkt:
                    bkt.pop(skey, None)
                    self._save_bucket_and_meta_locked(bid, bkt, meta)
                purged += 1

            # Enforce strict per-bucket capacity BEFORE writing skey — never evict active locks or leak orphans!
            if skey not in bkt and len(bkt) >= MAX_BUCKET_ENTRIES:
                extra_purged, bkt_dirty = self._purge_expired_in_bucket_dict_locked(
                    bkt, now
                )
                purged += extra_purged
                if bkt_dirty:
                    self._save_bucket_and_meta_locked(bid, bkt, meta)
                if len(bkt) >= MAX_BUCKET_ENTRIES:
                    raise CatalogError(
                        "UNIQUE_GUARD_CAPACITY",
                        f"Unique guard shard {bid} is full ({MAX_BUCKET_ENTRIES} unexpired locks); "
                        "refusing claim without evicting active locks.",
                        status_code=429,
                        detail={
                            "bucket": bid,
                            "max_bucket_entries": MAX_BUCKET_ENTRIES,
                            "num_buckets": NUM_BUCKETS,
                        },
                    )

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

            try:
                self.storage.set(skey, raw)
            except CatalogError:
                raise
            except Exception as exc:
                raise CatalogError(
                    "STORE_IO_ERROR",
                    f"Unique guard failed to write lock {skey}: {exc}",
                    status_code=503,
                ) from exc

            prev_bkt = dict(bkt)
            prev_meta = {
                k: {"m": float(v["m"]), "n": int(v["n"])} for k, v in meta.items()
            }
            bkt[skey] = exp_ts
            try:
                self._save_bucket_and_meta_locked(bid, bkt, meta)
            except Exception as exc:
                try:
                    if self.storage.exist(skey):
                        self.storage.delete(skey)
                except Exception:
                    pass
                self._restore_cache_locked(bid, prev_bkt, prev_meta)
                if isinstance(exc, CatalogError):
                    raise
                raise CatalogError(
                    "STORE_IO_ERROR",
                    f"Unique guard failed to update shard {bid}: {exc}",
                    status_code=503,
                ) from exc

            return {
                "status": "SUCCEEDED",
                "op": "CLAIM",
                "claimed": True,
                "duplicate": False,
                "namespace": namespace,
                "key_sha256": kh,
                "bucket": bid,
                "record": rec,
                "opportunistically_purged": purged,
                "consistency_level": CONSISTENCY_LEVEL,
            }

    def release(self, namespace: str, unique_key: Any) -> dict[str, Any]:
        skey, kh = self._storage_key(namespace, unique_key)
        bid = kh[:2]
        with _GUARD_LOCK:
            self._ensure_legacy_migrated_locked()
            existed = self.storage.exist(skey)
            if existed:
                self.storage.delete(skey)
            bkt = self._load_bucket_locked(bid)
            if skey in bkt:
                meta = self._load_meta_locked()
                bkt.pop(skey, None)
                self._save_bucket_and_meta_locked(bid, bkt, meta)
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
            self._ensure_legacy_migrated_locked(now)
            purged, remaining = self._prune_expired_locked(now, namespace=ns, limit=lim)
            return {
                "status": "SUCCEEDED",
                "op": "PURGE_EXPIRED",
                "namespace": ns,
                "purged": purged,
                "remaining_tracked": remaining,
                "consistency_level": CONSISTENCY_LEVEL,
            }

    def stats(self, *, now_ts: float | None = None) -> dict[str, Any]:
        now = time.time() if now_ts is None else float(now_ts)
        with _GUARD_LOCK:
            self._ensure_legacy_migrated_locked(now)
            meta = self._load_meta_locked()
            tracked = sum(int(info["n"]) for info in meta.values())
            max_bucket_fill = max((int(info["n"]) for info in meta.values()), default=0)
            expired_buckets = sum(
                1 for info in meta.values() if float(info["m"]) <= now
            )
            return {
                "status": "SUCCEEDED",
                "op": "STATS",
                "num_buckets": NUM_BUCKETS,
                "max_bucket_entries": MAX_BUCKET_ENTRIES,
                "max_total_entries": MAX_INDEX_ENTRIES,
                "nonempty_buckets": len(meta),
                "expired_candidate_buckets": expired_buckets,
                "tracked_entries": tracked,
                "max_bucket_fill": max_bucket_fill,
                "consistency_level": CONSISTENCY_LEVEL,
            }
