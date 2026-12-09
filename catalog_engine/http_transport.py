"""Fact Fabric v2.0 — Native Asynchronous Keep-Alive HTTP Transport & Request Builder.

Provides 100% contract-identical request rendering, template conversion, non-standard
payload building (12 builders), and request signing (10 auth profiles) across all 163
live-connected travel capabilities, backed by a persistent `httpx.AsyncClient` connection
pool (`trust_env=False` to bypass local proxies per top-level architecture ruling).

Zero secrets are stored in code or catalog rows: all credentials are injected at runtime
from Dify workflow environment secrets or Provider Credentials.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
import hashlib
import json
import math
import re
import time
from typing import Any
from urllib.parse import quote, urlencode
import uuid

import httpx

from catalog_engine.city_dict_371 import BUNDLED_371_CITY_DICT

CN_TZ = timezone(timedelta(hours=8))
PASSPORT_BIT = 1 << 48
LETTERS = "abcdefghij"

CANDIDATE_SECRET_KEYS: tuple[str, ...] = (
    "WORKSHEET_CALLER",
    "WORKSHEET_AUTH",
    "ORDER_SIGN_PART1",
    "ORDER_SIGN_PART2",
    "TRACK_SIGN_PART1",
    "TRACK_SIGN_PART2",
    "CASHIER_ES_AUTH",
    "REFUND_SIGN_KEY",
    "EASTERLY_COMP_AUTH",
    "DIBOT_SIGN_KEY",
    "WORKSHEET_READ",
)

WHITELISTED_GATEWAY_HOSTS: frozenset[str] = frozenset(
    {
        "100.69.238.11:8000",
        "100.69.238.44:8000",
        "100.69.238.59:8000",
        "100.69.238.81:8000",
        "10.88.128.40:8000",
        "10.88.128.16:8000",
        "10.65.128.50:8000",
        "10.88.128.149:30963",
    }
)

# Legacy graph-registered `serves` conversions & pagination preserved 1:1 from capability_bindings.json
LEGACY_REGISTRY_SERVES: dict[str, dict[str, Any]] = {
    "registry:foundation-coupon/getAllCoupons|PASSENGER": {
        "max_pages": 5,
        "page_param": "page",
        "request_convert": {"real_uid": "account_uid"},
    },
    "registry:gulfstream-pay/getBillResult|ORDER": {
        "request_convert": {"order_id": "int", "passenger_id": "int"},
    },
    "registry:kefu-keel/pageQueryByCondition|PASSENGER": {
        "max_pages": 1,
        "request_convert": {"uid": "account_uid"},
    },
    "registry:kefu-keel/pageQueryByCondition|ORDER": {
        "max_pages": 1,
    },
    "registry:query-engine/bubble8905|PASSENGER": {
        "max_pages": 1,
    },
    "registry:foundation-coupon/getAllCards|PASSENGER": {
        "max_pages": 1,
        "request_convert": {"uid": "account_uid"},
    },
    "registry:phoenix-asset/queryAllBonusRecord|PASSENGER": {
        "max_pages": 1,
        "request_convert": {"uid": "account_uid"},
    },
    "registry:phoenix-asset/getBonusBalance|PASSENGER": {
        "request_convert": {"uid": "account_uid"},
    },
    "registry:marketing-tether/get_user_act|PASSENGER": {
        "max_pages": 1,
        "request_convert": {"uid_or_phone": "account_uid", "end_time": "beijing"},
    },
    "registry:memberx/userCenter|PASSENGER": {
        "request_convert": {"uid": "account_uid"},
    },
    "registry:memberx/mlMemberUserInfo|PASSENGER": {
        "max_pages": 1,
        "request_convert": {"uid": "account_uid"},
    },
    "registry:noah/newRepeatTimes|PASSENGER": {
        "request_convert": {"uid": "account_uid"},
    },
}

PLUTUS_BIZ_TO_PID: dict[str, int] = {"260": 3, "258": 1, "257": 11, "259": 9}

# Minimal fallback city lookup when `city_dict` is not supplied (full 371-city table is passed by kernel)
DEFAULT_CITY_FALLBACK: dict[int, dict[str, Any]] = {
    1: {"area": 1, "district": "010", "city_name": "北京市"},
    2: {"area": 2, "district": "0755", "city_name": "深圳市"},
    3: {"area": 3, "district": "020", "city_name": "广州市"},
    4: {"area": 4, "district": "021", "city_name": "上海市"},
    5: {"area": 5, "district": "0571", "city_name": "杭州市"},
}

_EST_TABLE = "ppe_stream.dwd_trip_trd_bubble_anycar_m_ck_orderby_pid"
_EST_CAR_ORDER = (
    "x -> tuple(isNull(toFloat64OrNull(x.1)), ifNull(toFloat64OrNull(x.1), 0), "
    "ifNull(x.1, ''), ifNull(x.2, ''), ifNull(x.3, ''), ifNull(x.4, ''), ifNull(x.5, ''))"
)
_EST_BS = (
    "multiIf(match(bt, '^[0-9]{13}$'), intDiv(toInt64OrNull(bt), 1000), "
    "match(bt, '^[0-9]{10}$'), toInt64OrNull(bt), "
    "match(bt, '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?$'), "
    "toInt64(toUnixTimestamp(toDateTimeOrNull(substring(bt, 1, 19), 'Asia/Shanghai'))), NULL)"
)

_ESP_CASE_FIELDS = [
    "case_id", "order_id", "ctime", "update_time", "report_time", "case_time",
    "case_from_uid", "case_to_uid", "case_from_role", "case_to_role", "tag_l1",
    "tag_l2", "tag_l3", "last_case_stage_type", "is_invalid", "isdelete", "accept_type",
    "complaint_worksheet_ids", "orig_issue_system", "orig_issue_id", "case_from_duty",
    "case_to_duty", "case_platform_duty", "duty_rule_id", "judge_reason",
    "case_process_status", "accept_status", "machine_judge_status", "anthropogenic_status",
    "disposal_status", "appeal_status", "is_appeal", "appealable", "ihap_product_id",
]
_ESP_STAGE_FIELDS = [
    "id", "case_stage_type", "case_stage_type_desc", "ctime", "update_time", "start_time",
    "case_from_duty", "case_to_duty", "case_platform_duty", "judge_reason", "duty_rule_id",
    "duty_item_id", "judge_type", "judge_point", "is_manual_judgement", "bpm_process_id",
    "bpm_process_status", "process_status", "process_status_history", "orig_issue_system",
    "orig_issue_id", "isdelete", "is_appeal", "appeal_status", "rollback_type",
    "accept_type", "operator_type", "action_list",
]
_ESP_ACTION_FIELDS = ["action_type", "action_state", "role", "create_time"]

_DIGITS_RE = re.compile(r"^[1-9][0-9]{0,31}$")
_NONNEG_INT_RE = re.compile(r"^[0-9]{1,20}$")
_PID_15_RE = re.compile(r"^[1-9][0-9]{0,14}$")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")
_LONG_DIGITS_RE = re.compile(r"[0-9]{15}")
_WALL_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?$")


class RequestUnbuildableError(ValueError):
    """Raised when a capability HTTP request cannot be deterministically rendered."""


def _md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def decode_entity_ref(ref: Any, expected_prefix: str | None = None) -> str | None:
    if not isinstance(ref, str):
        return None
    s = ref.strip()
    if len(s) < 3 or s[1] != "-":
        return None
    pfx, body = s[0], s[2:]
    if expected_prefix and pfx != expected_prefix:
        return None
    if body.startswith("x") and len(body) > 1:
        tok = body[1:]
        return tok if (_TOKEN_RE.match(tok) and not _LONG_DIGITS_RE.search(tok)) else None
    if body and all("a" <= ch <= "j" for ch in body):
        if body[0] == "a":
            return None
        digits = "".join(str(ord(ch) - ord("a")) for ch in body)
        return digits if _DIGITS_RE.match(digits) else None
    return None


def beijing_str(epoch_ms: float | int) -> str:
    dt = datetime.fromtimestamp(float(epoch_ms) / 1000.0, CN_TZ)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def parse_cutoff_ms(cutoff_at: str) -> int:
    s = str(cutoff_at or "").strip()
    if not s:
        raise RequestUnbuildableError("CUTOFF_MISSING")
    m = _WALL_RE.match(s)
    if m:
        if int(m.group(1)) < 2000:
            raise RequestUnbuildableError("CUTOFF_INVALID")
        sec = m.group(6) or "00"
        dt = datetime.fromisoformat(
            f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}:{m.group(5)}:{sec}+08:00"
        )
        return int(dt.timestamp() * 1000)
    try:
        iso_s = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=CN_TZ)
        return int(dt.timestamp() * 1000)
    except ValueError as exc:
        raise RequestUnbuildableError("BEIJING_CUTOFF_AT") from exc


def parse_wall_ms(val: Any) -> int | None:
    if not isinstance(val, str):
        return None
    m = _WALL_RE.match(val.strip())
    if not m or int(m.group(1)) < 2000:
        return None
    sec = m.group(6) or "00"
    try:
        dt = datetime.fromisoformat(
            f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}:{m.group(5)}:{sec}+08:00"
        )
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _encode_uri_component(val: str) -> str:
    """Match JavaScript `encodeURIComponent` escaping semantics."""
    return quote(val, safe="-_.!~*'()")


def _get_secret(secrets: Mapping[str, Any] | None, name: str) -> str:
    if not secrets:
        return ""
    for candidate in (name, name.lower(), name.upper()):
        v = secrets.get(candidate)
        if isinstance(v, str) and v.strip() and v.strip() != "[__HIDDEN__]":
            return v.strip()
    return ""


def _load_default_371_city_dict() -> dict[int, dict[str, Any]]:
    merged: dict[int, dict[str, Any]] = {k: dict(v) for k, v in BUNDLED_371_CITY_DICT.items()}
    seed_p = Path(__file__).resolve().parents[1] / "seeds" / "city_pricing_opening_catalog_v1.json"
    if seed_p.is_file():
        try:
            doc = json.loads(seed_p.read_text(encoding="utf-8"))
            rows = doc.get("rows") or []
            for r in rows:
                if isinstance(r, dict) and isinstance(r.get("area"), int):
                    area = int(r["area"])
                    base = dict(merged.get(area) or {})
                    base.update(r)
                    merged[area] = base
        except Exception:  # noqa: BLE001
            pass
    return merged if merged else dict(DEFAULT_CITY_FALLBACK)


FULL_371_CITY_DICT: dict[int, dict[str, Any]] = _load_default_371_city_dict()


def resolve_plutus_city(
    area_raw: Any,
    dist_raw: Any,
    city_dict: Mapping[int, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    cdict = city_dict if city_dict else FULL_371_CITY_DICT
    d_clean = (
        str(dist_raw).strip()
        if dist_raw is not None and re.fullmatch(r"\d{2,6}", str(dist_raw).strip())
        else ""
    )
    a_num: int | None = None
    if area_raw is not None and not isinstance(area_raw, bool):
        try:
            cand = int(str(area_raw).strip())
            if cand > 0:
                a_num = cand
        except (ValueError, TypeError):
            a_num = None
    if a_num is not None and a_num in cdict:
        m = cdict[a_num]
        return {
            "area": a_num,
            "district": d_clean or str(m.get("district") or "010"),
            "city_name": str(m.get("city_name") or f"城市{a_num}"),
        }
    if d_clean:
        for ak, m in cdict.items():
            if str(m.get("district") or "") == d_clean:
                return {
                    "area": int(ak),
                    "district": d_clean,
                    "city_name": str(m.get("city_name") or f"城市{ak}"),
                }
    if a_num is not None and d_clean:
        return {"area": a_num, "district": d_clean, "city_name": f"城市{a_num}"}
    m0 = cdict.get(1) or DEFAULT_CITY_FALLBACK[1]
    return {
        "area": 1,
        "district": str(m0.get("district") or "010"),
        "city_name": str(m0.get("city_name") or "北京市"),
        "fallback": True,
    }


def resolve_plutus_product_id(pid_raw: Any, biz_raw: Any = None) -> int:
    if pid_raw is not None and not isinstance(pid_raw, bool):
        s = str(pid_raw).strip()
        if s.isdigit() and int(s) > 0:
            return PLUTUS_BIZ_TO_PID.get(s, int(s))
    if biz_raw is not None and not isinstance(biz_raw, bool):
        bs = str(biz_raw).strip()
        if bs in PLUTUS_BIZ_TO_PID:
            return PLUTUS_BIZ_TO_PID[bs]
    return 3


def sign_dibot_headers(sign_key: str, now_ms: int) -> tuple[str, str]:
    ts = str(int(now_ms // 1000))
    key = sign_key.strip()
    sig = _md5_hex(f"{ts}.dibot.{key}") if key else ""
    return ts, sig


def sign_order_gateway(part1: str, part2: str, now_ms: int) -> tuple[str, str]:
    ts = str(int(now_ms // 1000))
    sig = _md5_hex(f"{ts}.{part1.strip()}.{part2.strip()}")
    return ts, sig


def sign_easterly_body(raw_json: str, sign_key: str, now_ms: int) -> str:
    key = sign_key.strip()
    if not raw_json or not key:
        return raw_json
    obj = json.loads(raw_json)
    if not isinstance(obj, dict):
        return raw_json
    obj["timestamp"] = int(now_ms // 1000)
    obj.pop("sign", None)
    joined = "".join(
        f"{k}{obj[k]}"
        for k in sorted(obj.keys())
        if obj[k] not in (None, "", 0, "0")
    )
    obj["sign"] = _md5_hex(_md5_hex(joined) + key)
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _build_estimate_sql_body(
    pid: str, cutoff_ms: int, window_days: int, limit_rows: int, timeout_ms: int
) -> str:
    if not re.fullmatch(r"[1-9][0-9]{5,31}", str(pid)):
        raise RequestUnbuildableError("SQL_PID")
    if timeout_ms <= 0:
        raise RequestUnbuildableError("TIMEOUT_MS_MISSING")
    if not (1 <= window_days <= 30 and 1 <= limit_rows <= 201):
        raise RequestUnbuildableError("SQL_WINDOW")
    upper = cutoff_ms // 1000
    lower = upper - window_days * 86400
    day_fn = lambda sec: datetime.fromtimestamp(sec, CN_TZ).strftime("%Y-%m-%d")
    from_clause = (
        f"FROM {_EST_TABLE} WHERE dt BETWEEN '{day_fn(lower - 86400)}' "
        f"AND '{day_fn(upper + 86400)}' AND passenger_id = '{pid}'"
    )
    sql = (
        "SELECT pid_s, trace_s, time_known, bubble_epoch, bubble_time_s, "
        "arrayMap(x -> x.1, cars) AS estimate_fee, arrayMap(x -> x.2, cars) AS is_selected, "
        "arrayMap(x -> x.3, cars) AS default_coupon_batch_id, arrayMap(x -> x.4, cars) AS activity_coupon_batch_id, "
        "arrayMap(x -> x.5, cars) AS estimate_id, arrayMap(x -> x.6, cars) AS product_id, "
        "arrayMap(x -> x.7, cars) AS product_category, arrayMap(x -> x.8, cars) AS dynamic_total_fee, "
        "arrayMap(x -> x.9, cars) AS default_coupon_amount, arrayMap(x -> x.10, cars) AS activity_coupon_amount, "
        "arrayMap(x -> x.11, cars) AS discount_coupon_ids "
        "FROM (SELECT pid_s, trace_s, time_known, min(bs) AS bs_min, toString(min(bs)) AS bubble_epoch, "
        "argMin(bt, bs) AS bubble_time_s, "
        f"arraySlice(arraySort({_EST_CAR_ORDER}, groupArray(tuple(fee, sel, dcb, acb, eid, pid2, pc, dtf, dca, aca, dci))), 1, 21) AS cars "
        f"FROM (SELECT toString(passenger_id) AS pid_s, toString(trace_id) AS trace_s, toString(bubble_time) AS bt, {_EST_BS} AS bs, "
        "toString(isNotNull(bs)) AS time_known, toString(estimate_fee) AS fee, toString(is_selected) AS sel, "
        "toString(default_coupon_batch_id) AS dcb, toString(activity_coupon_batch_id) AS acb, "
        "toString(estimate_id) AS eid, toString(product_id) AS pid2, toString(product_category) AS pc, "
        "toString(dynamic_total_fee) AS dtf, toString(default_coupon_amount) AS dca, toString(activity_coupon_amount) AS aca, "
        f"arrayStringConcat(arrayMap(x -> JSONExtractString(x, 'coupon_id'), JSONExtractArrayRaw(ifNull(discount_info, ''))), ',') AS dci {from_clause}) "
        "GROUP BY pid_s, trace_s, time_known "
        f"HAVING time_known = '0' OR (min(bs) >= {lower} AND min(bs) <= {upper})) "
        f"ORDER BY time_known DESC, bs_min DESC, trace_s DESC LIMIT {limit_rows}"
    )
    return json.dumps(
        {
            "source": "clickhouse",
            "sql": sql,
            "queryContext": {"timeoutMs": timeout_ms, "CKDatabase": "ppe_stream"},
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _extract_order_context(order_row: Mapping[str, Any] | None) -> dict[str, str | None]:
    if not isinstance(order_row, Mapping):
        return {}
    raw = order_row.get("raw") if isinstance(order_row.get("raw"), Mapping) else (
        order_row.get("_raw_extra") if isinstance(order_row.get("_raw_extra"), Mapping) else order_row
    )
    track_ctx = order_row.get("_track_ctx") if isinstance(order_row.get("_track_ctx"), Mapping) else {}
    moments = (
        order_row.get("moments")
        if isinstance(order_row.get("moments"), Mapping)
        else (track_ctx.get("moments") if isinstance(track_ctx.get("moments"), Mapping) else {})
    )
    facts = order_row.get("facts") if isinstance(order_row.get("facts"), Mapping) else {}

    def _pick(*keys: str, moment_key: str | None = None, fact_key: str | None = None) -> str | None:
        for rk in keys:
            for container in (raw, order_row, track_ctx):
                if isinstance(container, Mapping) and container.get(rk) not in (None, ""):
                    return str(container[rk])
        if moment_key and isinstance(moments, Mapping) and moments.get(moment_key) not in (None, ""):
            return str(moments[moment_key])
        if fact_key and isinstance(facts, Mapping) and facts.get(fact_key) not in (None, ""):
            return str(facts[fact_key])
        return None

    pid_raw = _pick("passenger_id")
    if pid_raw and pid_raw.startswith("p-"):
        pid_raw = decode_entity_ref(pid_raw, "p")
    created_t = _pick("new_time", "create_time", moment_key="created", fact_key="order.new_time")
    assigned_t = _pick("assigned_time", "strive_time", moment_key="accepted", fact_key="order.assigned_time")
    arrive_t = _pick("arrive_time", "prepared_time", moment_key="arrived", fact_key="order.prepared_time")
    begin_t = _pick("begin_charge_time", "begun_time", moment_key="started", fact_key="order.begin_charge_time")
    finish_t = _pick("finish_time", "finished_time", moment_key="finished", fact_key="order.finished_time")
    cancel_t = _pick("cancelled_time", "cancel_time", moment_key="cancelled", fact_key="order.cancelled_time")
    return {
        "district": _pick("district"),
        "county": _pick("county"),
        "driver_id": _pick("driver_id", "driverId", "did"),
        "product_id": _pick("product_id"),
        "area": _pick("area"),
        "type": _pick("type"),
        "business_id": _pick("business_id", fact_key="order.business_id"),
        "channel": _pick("channel"),
        "airport_type": _pick("airport_type"),
        "railway_type": _pick("railway_type"),
        "carpool_type": _pick("carpool_type"),
        "order_passenger_id": pid_raw,
        "created_time": created_t,
        "assigned_time": assigned_t,
        "arrive_time": arrive_t,
        "begin_charge_time": begin_t,
        "finish_time": finish_t,
        "cancelled_time": cancel_t,
        "started_time": begin_t or created_t or finish_t,
    }


def compute_order_track_windows(
    order_ctx: Mapping[str, Any] | None,
    ref_now_ms: int,
) -> list[tuple[str, int, int, bool]]:
    """Compute `[(window_kind, from_ms, to_ms, truncated), ...]` matching `trip_facts.js:windows`."""
    if not isinstance(order_ctx, Mapping):
        return []
    now_s = (int(ref_now_ms) // 1000) * 1000
    approach_open_ms = 45 * 60_000
    trip_open_ms = 240 * 60_000
    max_window_ms = 360 * 60_000

    def _ts(val: Any) -> int | None:
        if val is None or val == "" or isinstance(val, bool):
            return None
        s = str(val).strip()
        if s.isdigit():
            n = int(s)
            if n <= 0:
                return None
            return n * 1000 if len(s) <= 10 else n
        return parse_wall_ms(s)

    acc = _ts(order_ctx.get("assigned_time"))
    arr = _ts(order_ctx.get("arrive_time"))
    beg = _ts(order_ctx.get("begin_charge_time"))
    fin = _ts(order_ctx.get("finish_time"))
    can = _ts(order_ctx.get("cancelled_time"))
    cre = _ts(order_ctx.get("created_time"))

    def _cap(start_ms: int, end_opt: int | None, open_ms: int) -> tuple[int, int, bool] | None:
        raw_end = end_opt if end_opt is not None else (start_ms + open_ms)
        end_ms = min(raw_end, start_ms + max_window_ms, now_s)
        if end_ms <= start_ms:
            return None
        cut = end_opt is not None and end_ms < min(end_opt, now_s)
        return start_ms, end_ms, cut

    out: list[tuple[str, int, int, bool]] = []
    if acc is not None:
        app_end = min(arr, beg) if (arr is not None and beg is not None) else (arr or beg or can)
        w_app = _cap(acc, app_end, approach_open_ms)
        if w_app is not None:
            out.append(("approach", w_app[0], w_app[1], w_app[2]))
    end_trip = fin if fin is not None else can
    if beg is not None and (end_trip is not None or (now_s - beg) <= trip_open_ms):
        w_trp = _cap(beg, end_trip, trip_open_ms)
        if w_trp is not None:
            out.append(("trip", w_trp[0], w_trp[1], w_trp[2]))

    if not out:
        known = [t for t in (acc, beg, arr, cre, fin, can) if t is not None]
        if known:
            lo = min(known)
            hi = max(known)
            if hi <= lo:
                hi = min(lo + approach_open_ms, now_s) if now_s > lo else (lo + 60_000)
            if hi > lo:
                out.append(("trip", lo, min(hi, lo + max_window_ms), hi > lo + max_window_ms))
    return out


def _make_template_resolver(
    row_def: Mapping[str, Any],
    req_spec: Mapping[str, Any],
    *,
    cutoff_ms: int,
    now_ms: int,
    is_table_only: bool,
    request_convert: Mapping[str, str] | None,
    city_dict: Mapping[int, dict[str, Any]] | None,
) -> Any:
    sv = row_def.get("service") or {}
    call = sv.get("call") or {}
    window_days = int(call.get("window_days") or 0)
    start_days = int(call.get("window_days") or 30)

    subject = str(req_spec.get("subject_digits") or "").strip()
    anchor_ref = str(req_spec.get("anchor_ref") or "").strip()
    anchor_id = str(req_spec.get("anchor_id") or "").strip() or (
        decode_entity_ref(anchor_ref) if anchor_ref else None
    )
    targets = req_spec.get("targets") if isinstance(req_spec.get("targets"), Mapping) else {}
    extra = req_spec.get("extra") if isinstance(req_spec.get("extra"), Mapping) else {}
    qp = req_spec.get("query_params") if isinstance(req_spec.get("query_params"), Mapping) else extra
    order_ctx = _extract_order_context(
        req_spec.get("order_row") if isinstance(req_spec.get("order_row"), Mapping) else extra.get("order_row")
    )

    pid_eff = order_ctx.get("order_passenger_id") or subject
    t_city_raw = decode_entity_ref(targets.get("city"), "g") if targets.get("city") else None
    t_city_cm = resolve_plutus_city(t_city_raw, None, city_dict) if t_city_raw else None
    t_prod_raw = decode_entity_ref(targets.get("product"), "m") if targets.get("product") else None

    eff_area = order_ctx.get("area") or (str(t_city_cm["area"]) if t_city_cm else None)
    eff_district = order_ctx.get("district") or (str(t_city_cm["district"]) if t_city_cm else None)
    eff_prod = order_ctx.get("product_id") or (str(t_prod_raw) if t_prod_raw else None)

    def _target_or_anchor(pfx: str, t_name: str, qp_key: str) -> str | None:
        if anchor_ref.startswith(f"{pfx}-"):
            dec = decode_entity_ref(anchor_ref, pfx)
            if dec:
                return dec
        if targets.get(t_name):
            dec = decode_entity_ref(targets.get(t_name), pfx)
            if dec:
                return dec
        if qp.get(qp_key) is not None and str(qp.get(qp_key)).strip():
            return str(qp.get(qp_key)).strip()
        return None

    t_est = _target_or_anchor("e", "estimate", "estimate_id")
    t_ws = _target_or_anchor("w", "worksheet", "worksheet_id")
    t_inv = _target_or_anchor("i", "invoice", "application_id")
    t_drv = (
        (decode_entity_ref(anchor_ref, "d") if anchor_ref.startswith("d-") else None)
        or order_ctx.get("driver_id")
        or (decode_entity_ref(targets.get("driver"), "d") if targets.get("driver") else None)
        or (str(qp["driver_id"]).strip() if qp.get("driver_id") is not None and str(qp["driver_id"]).strip() else None)
    )
    t_case = _target_or_anchor("l", "liability_case", "case_id")
    t_ord = (
        (decode_entity_ref(anchor_ref, "o") if anchor_ref.startswith("o-") else None)
        or (decode_entity_ref(targets.get("order"), "o") if targets.get("order") else None)
        or anchor_id
    )
    t_cpn = (
        (decode_entity_ref(anchor_ref, "c") if anchor_ref.startswith("c-") else None)
        or (decode_entity_ref(targets.get("coupon"), "c") if targets.get("coupon") else None)
        or anchor_id
    )
    t_bat = (
        (decode_entity_ref(anchor_ref, "b") if anchor_ref.startswith("b-") else None)
        or (decode_entity_ref(targets.get("coupon_batch"), "b") if targets.get("coupon_batch") else None)
        or (str(extra.get("batch_id")).strip() if extra.get("batch_id") else None)
        or anchor_id
    )
    t_act = (
        (decode_entity_ref(anchor_ref, "a") if anchor_ref.startswith("a-") else None)
        or (decode_entity_ref(targets.get("activity"), "a") if targets.get("activity") else None)
        or (str(extra.get("xid")).strip() if extra.get("xid") else None)
        or anchor_id
    )
    t_cpn_opt = (
        decode_entity_ref(targets.get("coupon"), "c")
        if targets.get("coupon")
        else (str(qp.get("coupon_id")).strip() if qp.get("coupon_id") is not None else "")
    ) or ""

    eff_dict_id = (
        str(qp["dict_id"]).strip()
        if qp.get("dict_id") is not None and re.fullmatch(r"\d{1,12}", str(qp["dict_id"]).strip())
        else "179238"
    )
    eff_sub_biz = (
        str(qp["sub_business_type"]).strip()
        if qp.get("sub_business_type") is not None and re.fullmatch(r"\d{1,6}", str(qp["sub_business_type"]).strip())
        else "3"
    )
    eff_ord_status = (
        str(qp["order_status"]).strip()
        if qp.get("order_status") is not None and re.fullmatch(r"\d{1,4}", str(qp["order_status"]).strip())
        else "5"
    )
    eff_rid = (
        str(qp["r_id"]).strip()
        if qp.get("r_id") is not None and re.fullmatch(r"\d{1,12}", str(qp["r_id"]).strip())
        else "1"
    )

    end_ms_eff = max(now_ms, cutoff_ms)
    cutoff_at_str = str(req_spec.get("cutoff_at") or "").strip()

    iv: dict[str, Any] = {
        "passenger_pid": subject,
        "passengerId": pid_eff,
        "passenger_id": pid_eff,
        "uid": subject,
        "order_id": t_ord,
        "orderId": t_ord,
        "common_id": t_ord,
        "xid": t_act,
        "activity_id": t_act,
        "batchId": t_bat,
        "batch_id": t_bat,
        "couponId": t_cpn,
        "coupon_id": t_cpn,
        "coupon_id_opt": t_cpn_opt,
        "estimate_id": t_est,
        "estimateId": t_est,
        "worksheet_id": t_ws,
        "worksheetId": t_ws,
        "ark_worksheet_id": t_ws or "0",
        "applicationId": t_inv,
        "application_id": t_inv,
        "case_id": t_case,
        "caseId": t_case,
        "dict_id": eff_dict_id,
        "dictId": eff_dict_id,
        "subBusinessType": eff_sub_biz,
        "orderStatus": eff_ord_status,
        "r_id": eff_rid,
        "district": eff_district,
        "county": order_ctx.get("county"),
        "driver_id": t_drv,
        "driverId": t_drv,
        "product_id": eff_prod,
        "area": eff_area,
        "area_id": eff_area,
        "type": order_ctx.get("type"),
        "business_id": order_ctx.get("business_id"),
        "channel": order_ctx.get("channel"),
        "airport_type": order_ctx.get("airport_type"),
        "railway_type": order_ctx.get("railway_type"),
        "cutoff_at": cutoff_at_str,
        "window_start": beijing_str(cutoff_ms - window_days * 86400000),
        "window_end": beijing_str(end_ms_eff),
        "window_7d_start": beijing_str(end_ms_eff - 6 * 86400000),
        "window_start_sec": str((cutoff_ms - start_days * 86400000) // 1000),
        "window_end_sec": str(end_ms_eff // 1000),
    }

    raw_inputs = row_def.get("inputs") or []
    declared_inputs = {
        str(ip if isinstance(ip, str) else (ip.get("name") or ip.get("param") or ""))
        for ip in raw_inputs
    }

    def _resolve(tpl: Any, key: str) -> tuple[bool, Any]:
        """Return `(is_raw_json_token, value)` matching `locate_query.js:tableResolver`."""
        if not isinstance(tpl, str) or not tpl.startswith("$"):
            return False, tpl
        raw_ref = tpl[1:]
        parts = raw_ref.split(":") if is_table_only else [raw_ref]
        if ":" in raw_ref and not is_table_only:
            # Support explicit `:conversion` if present even on legacy rows
            parts = raw_ref.split(":")
        name = parts[0]
        if len(parts) == 2:
            kind: str | None = parts[1]
        elif len(parts) > 2:
            raise RequestUnbuildableError("TEMPLATE_CONVERSION")
        else:
            kind = request_convert.get(key) if request_convert else None

        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise RequestUnbuildableError("TEMPLATE_REF_INVALID")
        if declared_inputs and name not in declared_inputs:
            raise RequestUnbuildableError("TEMPLATE_REF_NOT_INPUT")

        x = iv.get(name)
        if kind == "opt":
            return False, "" if x is None else str(x)
        if kind == "dist_opt":
            return False, str(x) if (x is not None and str(x) != "") else "010"
        if kind == "prod_opt":
            return False, str(x) if (x is not None and str(x) != "") else "3"
        if kind == "prod_int_opt":
            sx = str(x) if x is not None else ""
            return True, sx if re.fullmatch(r"[1-9][0-9]{0,9}", sx) else "3"
        if kind == "int_opt":
            sx = str(x) if x is not None else ""
            return True, sx if _NONNEG_INT_RE.fullmatch(sx) else "0"
        if kind == "int_null":
            sx = str(x) if x is not None else ""
            return (True, sx) if _NONNEG_INT_RE.fullmatch(sx) else (False, None)

        if x is None or x == "":
            raise RequestUnbuildableError(f"VALUE_{name.upper()}")
        sx = str(x)
        if kind is None:
            return False, x
        if kind == "int":
            if not _NONNEG_INT_RE.fullmatch(sx):
                raise RequestUnbuildableError(f"INT_{name.upper()}")
            return True, sx
        if kind == "account_uid":
            if not _PID_15_RE.fullmatch(sx):
                raise RequestUnbuildableError(f"ACCOUNT_UID_{name.upper()}")
            return False, str(int(sx) + PASSPORT_BIT)
        if kind == "account_uid_int":
            if not _PID_15_RE.fullmatch(sx):
                raise RequestUnbuildableError(f"ACCOUNT_UID_{name.upper()}")
            return True, str(int(sx) + PASSPORT_BIT)
        if kind == "beijing":
            ms = parse_cutoff_ms(sx)
            return False, beijing_str(ms)
        raise RequestUnbuildableError("TEMPLATE_CONVERSION")

    return _resolve, iv, order_ctx


def _render_json_body_spec(spec: Any, resolver: Any) -> str:
    """Render a JSON body template preserving exact 64-bit integer literals (`raw` tokens)."""
    raws: list[str] = []

    def _walk(node: Any, key: str) -> Any:
        if isinstance(node, list):
            return [_walk(it, str(idx)) for idx, it in enumerate(node)]
        if isinstance(node, Mapping):
            return {str(k): _walk(v, str(k)) for k, v in node.items()}
        is_raw, val = resolver(node, key)
        if is_raw:
            sentinel = f"@@LQ_INT{len(raws)}@@"
            raws.append(str(val))
            return sentinel
        if isinstance(val, str) and "@@LQ_INT" in val:
            raise RequestUnbuildableError("VALUE_SENTINEL")
        return val

    rendered = json.dumps(_walk(spec, ""), ensure_ascii=False, separators=(",", ":"))
    return re.sub(r'"@@LQ_INT(\d+)@@"', lambda m: raws[int(m.group(1))], rendered)


def _render_query_string(
    qs: Mapping[str, Any],
    resolver: Any,
    *,
    page_param: str | None = None,
    page: int = 1,
) -> str:
    items: list[tuple[str, Any]] = list(qs.items())
    if page_param and not any(k == page_param for k, _ in items):
        items.append((page_param, str(page)))
    parts: list[str] = []
    for k, v in items:
        if k == page_param:
            sval = str(page if v is None else v)
        else:
            is_raw, rval = resolver(v, k)
            sval = str(rval if is_raw else ("" if rval is None else rval))
        parts.append(f"{_encode_uri_component(str(k))}={_encode_uri_component(sval)}")
    return "&".join(parts)


def build_upstream_http_request(
    row_def: Mapping[str, Any],
    req_spec: Mapping[str, Any],
    secrets: Mapping[str, Any] | None = None,
    *,
    base_urls: Mapping[str, str] | None = None,
    city_dict: Mapping[int, dict[str, Any]] | None = None,
    now_ms: int | None = None,
    page: int = 1,
    require_secrets: bool = True,
) -> dict[str, Any]:
    """Deterministically build the HTTP method, URL, headers, and body for any connected capability."""
    eff_now_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    cid = str(row_def.get("capability_id") or "")
    sv = row_def.get("service") if isinstance(row_def.get("service"), Mapping) else {}
    call = sv.get("call") if isinstance(sv.get("call"), Mapping) else None
    if not call or not call.get("host_path"):
        return {"ok": False, "reason": "CALL_CELL_MISSING"}

    auth = str(call.get("auth") or "NONE")
    if auth == "DERIVED_ORDER_ANCHOR":
        return {"ok": False, "reason": "DERIVED_ORDER_ANCHOR_NO_HTTP"}

    host_path = str(call["host_path"])
    host = host_path.split("/", 1)[0]
    path_rest = "/" + host_path.split("/", 1)[1] if "/" in host_path else ""
    if base_urls and host in base_urls:
        base_url = str(base_urls[host]).rstrip("/")
    else:
        if host not in WHITELISTED_GATEWAY_HOSTS:
            return {"ok": False, "reason": f"REQUEST_UNBUILDABLE:HOST_NOT_ALLOWED:{host}"}
        base_url = f"http://{host}"

    method = str(call.get("method") or "POST").upper()
    rq = call.get("request") if isinstance(call.get("request"), Mapping) else {}
    builder = str(rq.get("builder") or "") if rq.get("builder") else ""
    fl = sv.get("failure") if isinstance(sv.get("failure"), Mapping) else {}
    timeout_ms = int(fl.get("timeout_ms") or 5000)
    timeout_s = max(0.05, timeout_ms / 1000.0)

    reg_key = f"{row_def.get('call_ref')}|{row_def.get('subject_entity')}"
    serve_meta = LEGACY_REGISTRY_SERVES.get(reg_key)
    is_table_only = serve_meta is None
    page_param = str(serve_meta.get("page_param")) if (serve_meta and serve_meta.get("page_param")) else None
    req_convert = serve_meta.get("request_convert") if serve_meta else None

    try:
        cutoff_ms = parse_cutoff_ms(str(req_spec.get("cutoff_at") or ""))
        resolver, iv, order_ctx = _make_template_resolver(
            row_def,
            req_spec,
            cutoff_ms=cutoff_ms,
            now_ms=eff_now_ms,
            is_table_only=is_table_only,
            request_convert=req_convert,
            city_dict=city_dict,
        )

        targets = req_spec.get("targets") if isinstance(req_spec.get("targets"), Mapping) else {}
        extra = req_spec.get("extra") if isinstance(req_spec.get("extra"), Mapping) else {}
        qp = req_spec.get("query_params") if isinstance(req_spec.get("query_params"), Mapping) else extra
        subject = str(iv["passenger_pid"] or "")

        post_qs = ""
        if method == "POST" and isinstance(rq.get("query"), Mapping) and rq["query"]:
            post_qs = "?" + _render_query_string(rq["query"], resolver, page_param=page_param, page=page)

        body_str: str | None = None
        if auth == "ORDER_GATEWAY" and (cid == "passenger.orders.list" or "getOrderList" in path_rest):
            if not subject or not subject.isdigit():
                raise RequestUnbuildableError("PID_REF")
            uid_val: int | str = int(subject) if len(subject) <= 15 else subject
            url = f"{base_url}{path_rest}"
            body_str = json.dumps(
                {"uid": uid_val, "role": 1, "days": 30, "caller": "optimus-prime"},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif auth == "ORDER_GATEWAY" and (cid == "driver.track_points" or "queryDriverPositionByDate" in path_rest):
            drv_cand = (
                extra.get("driver_uid")
                or extra.get("driver_id")
                or order_ctx.get("driver_id")
                or iv.get("driver_id")
            )
            drv_raw = str(drv_cand).strip() if drv_cand is not None else ""
            if not drv_raw or drv_raw == "0" or not drv_raw.isdigit():
                raise RequestUnbuildableError("MISSING_DRIVER_ID")
            drv_low = int(drv_raw) & ((1 << 48) - 1)
            if drv_low <= 0:
                raise RequestUnbuildableError("MISSING_DRIVER_ID")
            biz = str(extra.get("biz_type") or order_ctx.get("business_id") or iv.get("product_id") or "260")
            if extra.get("start_time") and extra.get("end_time"):
                from_str = str(extra["start_time"])
                to_str = str(extra["end_time"])
            else:
                ws = compute_order_track_windows(order_ctx, max(eff_now_ms, cutoff_ms))
                if ws:
                    from_str = beijing_str(min(w[1] for w in ws))
                    to_str = beijing_str(max(w[2] for w in ws))
                else:
                    from_str = beijing_str(cutoff_ms - 3_600_000)
                    to_str = beijing_str(cutoff_ms)
            url = f"{base_url}{path_rest}"
            body_str = json.dumps(
                {"uid": drv_low, "startTime": from_str, "endTime": to_str, "bizType": biz},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif method == "GET" and builder == "WELFARE_CITY_QUERY":
            if not _PID_15_RE.fullmatch(subject):
                raise RequestUnbuildableError("VALUE_PASSENGER_PID")
            uid_str = str(int(subject) + PASSPORT_BIT)
            t_city = (
                str(qp["city_id"]).strip()
                if qp.get("city_id") is not None and re.fullmatch(r"\d{1,6}", str(qp["city_id"]).strip())
                else (decode_entity_ref(targets.get("city"), "g") if targets.get("city") else None)
            )
            if t_city:
                cm = resolve_plutus_city(t_city, None, city_dict)
            elif order_ctx.get("area") or order_ctx.get("district"):
                cm = resolve_plutus_city(order_ctx.get("area"), order_ctx.get("district"), city_dict)
            else:
                cm = resolve_plutus_city(1, "010", city_dict)
            qs = (
                f"uid={_encode_uri_component(uid_str)}"
                f"&cityId={_encode_uri_component(str(cm['area']))}"
                f"&startTime={_encode_uri_component(beijing_str(cutoff_ms - 30 * 86400000))}"
                f"&endTime={_encode_uri_component(beijing_str(cutoff_ms))}"
                "&pageNo=1&pageSize=20"
            )
            url = f"{base_url}{path_rest}?{qs}"
        elif method == "GET":
            q_spec = dict(rq.get("query") or {})
            if page_param:
                q_spec[page_param] = str(page)
            qs = _render_query_string(q_spec, resolver, page_param=page_param, page=page)
            url = f"{base_url}{path_rest}" + (f"?{qs}" if qs else "")
        elif builder == "ESTIMATE_SQL":
            pg = sv.get("paging") if isinstance(sv.get("paging"), Mapping) else {}
            page_sz = int(pg.get("page_size") or 50)
            w_days = int(call.get("window_days") or 30)
            url = f"{base_url}{path_rest}"
            body_str = _build_estimate_sql_body(subject, cutoff_ms, w_days, page_sz, timeout_ms)
        elif builder == "CASHIER_ES":
            oid = str(iv.get("order_id") or "")
            if not re.fullmatch(r"[1-9][0-9]{5,31}", oid):
                raise RequestUnbuildableError("CASHIER_ORDER_ID")
            url = f"{base_url}{path_rest}"
            body_str = json.dumps(
                {
                    "query": {
                        "bool": {
                            "must": [
                                {"term": {"order_id": oid}},
                                {"range": {"create_time": {"lte": beijing_str(cutoff_ms)}}},
                            ]
                        }
                    },
                    "sort": [{"create_time": {"order": "asc"}}],
                    "size": 1000,
                    "from": 0,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif builder == "FORM":
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = _render_query_string(rq.get("form") or {}, resolver)
        elif builder == "OXYGEN_FEATURE":
            oid_s = str(iv.get("order_id") or "0")
            oid_i = int(oid_s) if _NONNEG_INT_RE.fullmatch(oid_s) else 0
            drv_s = str(order_ctx.get("driver_id") or iv.get("driver_id") or "0")
            drv_i = int(drv_s) if _NONNEG_INT_RE.fullmatch(drv_s) else 0
            pid_s = str(iv.get("passenger_id") or "0")
            pid_i = int(pid_s) if _NONNEG_INT_RE.fullmatch(pid_s) else 0
            fkeys = list(rq.get("feature_keys") or [])
            with_ord = bool(rq.get("with_order_params"))
            if with_ord:
                ent_ids: dict[str, Any] = {
                    "order_id": oid_i,
                    "case_id": 0,
                    "driver_id": drv_i,
                    "passenger_id": pid_i,
                }
                params: dict[str, Any] = {
                    "scene_tag": {"ihap_product_id": 100010000},
                    "district": str(order_ctx.get("district") or iv.get("district") or ""),
                    "product_id": str(order_ctx.get("product_id") or iv.get("product_id") or ""),
                    "area": str(order_ctx.get("area") or iv.get("area") or ""),
                    "type": str(order_ctx.get("type") or ""),
                    "business_id": str(order_ctx.get("business_id") or ""),
                    "airport_type": str(order_ctx.get("airport_type") or ""),
                    "railway_type": str(order_ctx.get("railway_type") or ""),
                    "tag_l1": "",
                    "tag_l2": "",
                    "ihap_product_id": "100010000",
                }
            else:
                ent_ids = {"order_id": oid_i, "driver_id": drv_i, "passenger_id": pid_i}
                params = {"scene_tag": {}}
            func_p = json.dumps(
                {"feature_keys": fkeys, "entity_ids": ent_ids, "parameters": params},
                ensure_ascii=False,
                separators=(",", ":"),
            )
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {
                    "common_params": {"caller": "optimus", "platform_id": "10000", "source_id": "10000"},
                    "func_params": func_p,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif builder == "ESP_INFO_QUERY":
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {
                    "common_params": {"caller": "optimus-prime", "platform_id": "10000", "source_id": "10000"},
                    "func_params": {
                        "entity_ids": {
                            "order_id": str(iv.get("order_id") or ""),
                            "district": str(order_ctx.get("district") or iv.get("district") or ""),
                            "product_id": str(order_ctx.get("product_id") or iv.get("product_id") or ""),
                            "channel": str(order_ctx.get("channel") or ""),
                        },
                        "fields": {
                            "case_fields": _ESP_CASE_FIELDS,
                            "case_stage_fields": _ESP_STAGE_FIELDS,
                            "case_stage_action_fields": _ESP_ACTION_FIELDS,
                        },
                    },
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif builder == "COMPENSATE_LIST_30D":
            pid_s = str(iv.get("passenger_id") or "")
            if not _NONNEG_INT_RE.fullmatch(pid_s):
                raise RequestUnbuildableError("VALUE_PASSENGER_ID")
            pid_num = int(pid_s)
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {
                    "to_id_list": [pid_num, pid_num],
                    "customer_type": 1,
                    "start_time": beijing_str(eff_now_ms - 30 * 86400000),
                    "end_time": beijing_str(eff_now_ms),
                    "status": 2,
                    "operate_type_list": [2, 4, 6, 7],
                    "dict_id_list": ["179238"],
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif builder == "PLUTUS_ORDER_STRATEGY":
            t_city = decode_entity_ref(targets.get("city"), "g") if targets.get("city") else None
            t_prod = decode_entity_ref(targets.get("product"), "m") if targets.get("product") else None
            cm = (
                resolve_plutus_city(order_ctx.get("area"), order_ctx.get("district"), city_dict)
                if (order_ctx.get("area") or order_ctx.get("district"))
                else resolve_plutus_city(t_city, None, city_dict)
            )
            pid_p = (
                resolve_plutus_product_id(order_ctx.get("product_id"), order_ctx.get("business_id"))
                if (order_ctx.get("product_id") or order_ctx.get("business_id"))
                else resolve_plutus_product_id(t_prod, None)
            )
            county = str(order_ctx.get("county") or "").strip()
            out_p: dict[str, Any] = {"area": cm["area"], "district": cm["district"], "product_id": pid_p, "role": 2}
            if county and county != "0" and re.fullmatch(r"\d{4,12}", county):
                out_p["abstract_district"] = f"{cm['district']},{county}"
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(out_p, ensure_ascii=False, separators=(",", ":"))
        elif builder == "PLUTUS_CITY_OPENING":
            t_city = decode_entity_ref(targets.get("city"), "g") if targets.get("city") else None
            t_prod = decode_entity_ref(targets.get("product"), "m") if targets.get("product") else None
            cm = (
                resolve_plutus_city(t_city, None, city_dict)
                if t_city
                else (
                    resolve_plutus_city(order_ctx.get("area"), order_ctx.get("district"), city_dict)
                    if (order_ctx.get("area") or order_ctx.get("district"))
                    else resolve_plutus_city(1, "010", city_dict)
                )
            )
            pid_p = (
                resolve_plutus_product_id(t_prod, None)
                if t_prod
                else resolve_plutus_product_id(order_ctx.get("product_id"), order_ctx.get("business_id"))
            )
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {"area": cm["area"], "district": cm["district"], "product_id": pid_p, "role": 2},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        elif builder == "TETHER_ACTIVITY_SEARCH":
            kw = str(qp.get("activity_name") or "").strip()[:60] or "打车"
            t_city_num = 0
            if qp.get("city_id") is not None and re.fullmatch(r"\d{1,6}", str(qp["city_id"]).strip()):
                t_city_num = int(str(qp["city_id"]).strip())
            elif targets.get("city"):
                dec_c = decode_entity_ref(targets.get("city"), "g")
                if dec_c and dec_c.isdigit():
                    t_city_num = int(dec_c)
            end_ms = max(eff_now_ms, cutoff_ms)
            start_s = beijing_str(end_ms - 90 * 86400000)
            out_a: dict[str, Any] = {
                "activity_name": kw,
                "start_time": start_s,
                "start_Time": start_s,
                "end_time": beijing_str(end_ms),
                "page": 1,
                "limit": 20,
            }
            if t_city_num > 0:
                out_a["city_id"] = t_city_num
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(out_a, ensure_ascii=False, separators=(",", ":"))
        elif builder == "TETHER_USER_EVENT":
            if not _PID_15_RE.fullmatch(subject):
                raise RequestUnbuildableError("VALUE_PASSENGER_PID")
            uid_str = str(int(subject) + PASSPORT_BIT)
            xid_raw = extra.get("xid") or qp.get("xid") or iv.get("activity_id") or 0
            xid_num = int(str(xid_raw)) if str(xid_raw).isdigit() and int(str(xid_raw)) > 0 else 0
            prod_key = str(extra.get("prod_key") or qp.get("prod_key") or "").strip()[:64]
            xak = str(extra.get("xak") or qp.get("xak") or "").strip()[:64]
            end_ms = max(eff_now_ms, cutoff_ms)
            payload_t = {
                "uid": "@@LQ_UID@@",
                "xid": xid_num,
                "prod_key": prod_key,
                "xak": xak,
                "start_time": beijing_str(end_ms - 29 * 86400000),
                "end_time": beijing_str(end_ms),
            }
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(payload_t, ensure_ascii=False, separators=(",", ":")).replace(
                '"@@LQ_UID@@"', uid_str
            )
        elif builder == "COUPON_ORDER_USABILITY":
            oid = str(iv.get("order_id") or "")
            if not re.fullmatch(r"[0-9]{5,31}", oid):
                raise RequestUnbuildableError("VALUE_ORDERID")
            pid_s = str(iv.get("passenger_id") or "")
            if not _PID_15_RE.fullmatch(pid_s):
                raise RequestUnbuildableError("VALUE_PASSENGER_ID")
            uid_str = str(int(pid_s) + PASSPORT_BIT)
            cref = (
                decode_entity_ref(targets.get("coupon"), "c")
                if targets.get("coupon")
                else (
                    str(qp["coupon_id"]).strip()
                    if isinstance(qp.get("coupon_id"), str)
                    and re.fullmatch(r"[0-9A-Za-z_]{1,40}", qp["coupon_id"].strip())
                    else ""
                )
            ) or ""
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {"couponId": cref, "orderId": oid, "passengerId": pid_s, "uid": "@@LQ_UID@@"},
                ensure_ascii=False,
                separators=(",", ":"),
            ).replace('"@@LQ_UID@@"', uid_str)
        elif builder == "SCINVOICE_ORDER_DETAIL":
            oid = str(iv.get("order_id") or "")
            if not re.fullmatch(r"[0-9]{5,31}", oid):
                raise RequestUnbuildableError("VALUE_ORDERID")
            pid_s = str(iv.get("passenger_id") or "")
            if pid_s.isdigit() and PASSPORT_BIT < int(pid_s) < (PASSPORT_BIT << 1):
                pid_s = str(int(pid_s) - PASSPORT_BIT)
            if not _PID_15_RE.fullmatch(pid_s):
                raise RequestUnbuildableError("VALUE_PASSENGER_ID")
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = json.dumps(
                {"orderId": oid, "passengerId": pid_s},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        else:
            b_spec = dict(rq.get("body") or {})
            if page_param:
                b_spec[page_param] = page
            url = f"{base_url}{path_rest}{post_qs}"
            body_str = _render_json_body_spec(b_spec, resolver)
    except RequestUnbuildableError as exc:
        return {"ok": False, "reason": f"REQUEST_UNBUILDABLE:{exc}"}

    # Build HTTP headers & apply auth / request signing
    headers: dict[str, str] = {
        "Content-Type": (
            "application/x-www-form-urlencoded"
            if (auth in ("FORM_NONE", "SCINVOICE_EASTERLY_FORM") or builder == "FORM")
            else "application/json"
        )
    }
    for hline in call.get("headers") or []:
        if isinstance(hline, str) and ":" in hline:
            hk, hv = hline.split(":", 1)
            headers[hk.strip()] = hv.strip()

    if auth == "CALLER_OPTIMUS":
        headers["caller"] = "optimus-prime"
    elif auth == "KEEL_STATIC":
        ws_flag = _get_secret(secrets, "WORKSHEET_READ")
        if ws_flag and ws_flag.lower() != "on":
            return {"ok": False, "reason": "WORKSHEET_READ_OFF"}
        ws_caller = _get_secret(secrets, "WORKSHEET_CALLER")
        ws_auth = _get_secret(secrets, "WORKSHEET_AUTH")
        if require_secrets and (not ws_caller or not ws_auth):
            return {"ok": False, "reason": "SECRET_MISSING:WORKSHEET_AUTH"}
        headers["x-caller"] = ws_caller or "SANDBOX_CALLER"
        headers["x-flow-tenant-id"] = "didi"
        headers["x-authorization"] = ws_auth or "SANDBOX_AUTH"
    elif auth == "CASHES_STATIC":
        c_auth = _get_secret(secrets, "CASHIER_ES_AUTH")
        if require_secrets and not c_auth:
            return {"ok": False, "reason": "SECRET_MISSING:CASHIER_ES_AUTH"}
        headers["Authorization"] = c_auth or "SANDBOX_CASHES"
    elif auth == "EASTERLY_COMP_STATIC":
        ec_auth = _get_secret(secrets, "EASTERLY_COMP_AUTH")
        if require_secrets and not ec_auth:
            return {"ok": False, "reason": "SECRET_MISSING:EASTERLY_COMP_AUTH"}
        headers["x-caller"] = "optimus-prime"
        headers["x-flow-tenant-id"] = "didi"
        headers["x-authorization"] = ec_auth or "SANDBOX_EASTERLY_COMP"
    elif auth == "EASTERLY_SIGN":
        r_key = _get_secret(secrets, "REFUND_SIGN_KEY")
        if require_secrets and not r_key:
            return {"ok": False, "reason": "SECRET_MISSING:REFUND_SIGN_KEY"}
        if body_str:
            body_str = sign_easterly_body(body_str, r_key or "SANDBOX_REFUND_KEY", eff_now_ms)
    elif auth == "SCINVOICE_EASTERLY_FORM":
        r_key = _get_secret(secrets, "REFUND_SIGN_KEY")
        if require_secrets and not r_key:
            return {"ok": False, "reason": "SECRET_MISSING:REFUND_SIGN_KEY"}
        data_str = body_str or "{}"
        ts_sec = int(eff_now_ms // 1000)
        nonce_val = str(uuid.uuid4())
        rk = (r_key or "SANDBOX_REFUND_KEY").strip()
        raw_sign = f"{rk}&data={data_str}&from=easterly&nonce={nonce_val}&timestamp={ts_sec}"
        sig_upper = _md5_hex(_md5_hex(raw_sign)).upper()
        body_str = urlencode(
            {
                "data": data_str,
                "from": "easterly",
                "nonce": nonce_val,
                "timestamp": str(ts_sec),
                "sign": sig_upper,
            }
        )
    elif auth == "DIBOT_SIGN":
        d_key = _get_secret(secrets, "DIBOT_SIGN_KEY")
        if require_secrets and not d_key:
            return {"ok": False, "reason": "SECRET_MISSING:DIBOT_SIGN_KEY"}
        ts, sig = sign_dibot_headers(d_key or "SANDBOX_DIBOT_KEY", eff_now_ms)
        headers["ts"] = ts
        headers["x-caller"] = "dibot"
        headers["x-flow-tenant-id"] = "didi"
        headers["x-authorization"] = sig
    elif auth == "ORDER_GATEWAY":
        if cid == "driver.track_points" or "queryDriverPositionByDate" in path_rest:
            p1 = _get_secret(secrets, "TRACK_SIGN_PART1")
            p2 = _get_secret(secrets, "TRACK_SIGN_PART2")
            if require_secrets and (not p1 or not p2):
                return {"ok": False, "reason": "SECRET_MISSING:TRACK_SIGN"}
            ts, sig = sign_order_gateway(p1 or "SANDBOX_TR1", p2 or "SANDBOX_TR2", eff_now_ms)
            headers["ts"] = ts
            headers["x-caller"] = p1 or "SANDBOX_TR1"
            headers["x-flow-tenant-id"] = "didi"
            headers["x-authorization"] = sig
        else:
            p1 = _get_secret(secrets, "ORDER_SIGN_PART1")
            p2 = _get_secret(secrets, "ORDER_SIGN_PART2")
            if require_secrets and (not p1 or not p2):
                return {"ok": False, "reason": "SECRET_MISSING:ORDER_SIGN"}
            ts, sig = sign_order_gateway(p1 or "SANDBOX_OR1", p2 or "SANDBOX_OR2", eff_now_ms)
            headers["timestamp"] = ts
            headers["x-caller"] = p1 or "SANDBOX_OR1"
            headers["x-flow-tenant-id"] = "didi"
            headers["x-authorization"] = sig

    return {
        "ok": True,
        "capability_id": cid,
        "auth": auth,
        "method": method,
        "url": url,
        "headers": headers,
        "body": body_str,
        "content": body_str.encode("utf-8") if body_str is not None else None,
        "timeout_s": timeout_s,
    }


class FactFabricHttpTransport:
    """Connection-pooled `httpx.AsyncClient` transport implementing `fact_fabric.AsyncTransport`."""

    def __init__(
        self,
        caps_by_id: Mapping[str, dict[str, Any]],
        secrets: Mapping[str, Any] | None = None,
        *,
        city_dict: Mapping[int, dict[str, Any]] | None = None,
        base_urls: Mapping[str, str] | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.caps = caps_by_id
        self.secrets = dict(secrets or {})
        self.city_dict = city_dict
        self.base_urls = base_urls
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.AsyncClient(
                trust_env=False,
                limits=httpx.Limits(max_connections=64, max_keepalive_connections=32, keepalive_expiry=30.0),
                timeout=httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=5.0),
            )
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _send_rendered(self, rendered: dict[str, Any]) -> tuple[int, Any]:
        resp = await self._client.request(
            method=rendered["method"],
            url=rendered["url"],
            headers=rendered["headers"],
            content=rendered["content"],
            timeout=rendered["timeout_s"],
        )
        text = resp.text
        try:
            parsed: Any = json.loads(text) if text else {}
        except ValueError:
            parsed = text
        return resp.status_code, parsed

    async def __call__(self, capability_id: str, req_spec: dict[str, Any]) -> tuple[int, Any]:
        row_def = req_spec.get("row_def") if isinstance(req_spec.get("row_def"), Mapping) else self.caps.get(capability_id)
        if not isinstance(row_def, Mapping):
            return 400, {"errno": -1, "errmsg": f"UNKNOWN_CAPABILITY:{capability_id}"}

        # Multi-window / 30-min chunked execution for `driver.track_points` (`TRIP_FACTS` parity, <= 12 chunks)
        if capability_id == "driver.track_points":
            extra = req_spec.get("extra") if isinstance(req_spec.get("extra"), Mapping) else {}
            if not (extra.get("start_time") and extra.get("end_time")):
                order_row_raw = (
                    req_spec.get("order_row")
                    if isinstance(req_spec.get("order_row"), Mapping)
                    else extra.get("order_row")
                )
                order_ctx0 = _extract_order_context(order_row_raw)
                try:
                    cutoff_ms0 = parse_cutoff_ms(str(req_spec.get("cutoff_at") or ""))
                except RequestUnbuildableError:
                    cutoff_ms0 = int(time.time() * 1000)
                ws = compute_order_track_windows(order_ctx0, max(int(time.time() * 1000), cutoff_ms0))
                chunk_ms = 30 * 60_000
                chunk_specs: list[tuple[str, int, str, str, bool]] = []
                truncated_windows: set[str] = set()
                win_bounds: dict[str, tuple[int, int]] = {}
                for w_kind, w_from, w_to, w_cut in ws:
                    if w_kind in win_bounds:
                        prev_lo, prev_hi = win_bounds[w_kind]
                        win_bounds[w_kind] = (min(prev_lo, w_from), max(prev_hi, w_to))
                    else:
                        win_bounds[w_kind] = (w_from, w_to)
                    if w_cut:
                        truncated_windows.add(w_kind)
                    c_idx = 0
                    cur_ms = w_from
                    while cur_ms < w_to:
                        nxt_ms = min(w_to, cur_ms + chunk_ms)
                        if len(chunk_specs) < 12:
                            chunk_specs.append((w_kind, c_idx, beijing_str(cur_ms), beijing_str(nxt_ms), w_cut))
                        else:
                            truncated_windows.add(w_kind)
                        cur_ms = nxt_ms
                        c_idx += 1
                if len(chunk_specs) > 1:
                    rendered_chunks: list[tuple[str, int, dict[str, Any]]] = []
                    for w_kind, c_idx, s_str, e_str, _ in chunk_specs:
                        c_spec = dict(req_spec)
                        c_extra = dict(extra)
                        c_extra["start_time"] = s_str
                        c_extra["end_time"] = e_str
                        c_spec["extra"] = c_extra
                        rc = build_upstream_http_request(
                            row_def,
                            c_spec,
                            self.secrets,
                            base_urls=self.base_urls,
                            city_dict=self.city_dict,
                            page=1,
                            require_secrets=True,
                        )
                        if not rc.get("ok"):
                            return 499, {"errno": -1, "errmsg": str(rc.get("reason") or "REQUEST_UNBUILDABLE")}
                        rendered_chunks.append((w_kind, c_idx, rc))
                    chunk_results = await asyncio.gather(
                        *[self._send_rendered(rc) for _, _, rc in rendered_chunks],
                        return_exceptions=True,
                    )
                    win_buckets: dict[str, dict[str, Any]] = {}
                    any_partial = bool(truncated_windows)
                    all_traj: list[Any] = []
                    for (w_kind, _, _), cres in zip(rendered_chunks, chunk_results):
                        bkt = win_buckets.setdefault(w_kind, {"raw_items": [], "ok_count": 0, "fail_count": 0})
                        if isinstance(cres, tuple) and cres[0] == 200:
                            cbody = cres[1]
                            arr_c: list[Any] | None = None
                            if isinstance(cbody, list):
                                arr_c = cbody
                            elif isinstance(cbody, Mapping) and cbody.get("errno") in (None, 0, "0"):
                                cd = cbody.get("data")
                                if isinstance(cd, list):
                                    arr_c = cd
                                elif isinstance(cd, Mapping):
                                    for ka in ("driverTraj", "traj", "points", "list"):
                                        if isinstance(cd.get(ka), list):
                                            arr_c = cd[ka]
                                            break
                            if arr_c is not None:
                                bkt["ok_count"] += 1
                                bkt["raw_items"].extend(arr_c)
                                all_traj.extend(arr_c)
                            else:
                                bkt["fail_count"] += 1
                                any_partial = True
                        else:
                            bkt["fail_count"] += 1
                            any_partial = True
                    windows_out: dict[str, Any] = {}
                    for w_kind, bkt in win_buckets.items():
                        raw_items_w = bkt["raw_items"]
                        if bkt["fail_count"] > 0:
                            w_st = "PARTIAL" if bkt["ok_count"] > 0 else "FAILED"
                        elif w_kind in truncated_windows:
                            w_st = "TRUNCATED"
                        else:
                            w_st = "OK" if raw_items_w else "EMPTY"
                        bounds_w = win_bounds.get(w_kind)
                        windows_out[w_kind] = {
                            "status": w_st,
                            "n_raw": len(raw_items_w),
                            "raw_items": raw_items_w,
                            **(
                                {"from_ms": bounds_w[0], "to_ms": bounds_w[1]}
                                if bounds_w is not None
                                else {}
                            ),
                        }
                    for tw in truncated_windows:
                        windows_out.setdefault(tw, {"status": "TRUNCATED", "n_raw": 0, "raw_items": []})
                    return 200, {
                        "errno": 0,
                        "data": {
                            "driverTraj": all_traj,
                            "_windows": windows_out,
                            "_track_partial": any_partial,
                        },
                    }

        rendered = build_upstream_http_request(
            row_def,
            req_spec,
            self.secrets,
            base_urls=self.base_urls,
            city_dict=self.city_dict,
            page=1,
            require_secrets=True,
        )
        if not rendered.get("ok"):
            return 499, {"errno": -1, "errmsg": str(rendered.get("reason") or "REQUEST_UNBUILDABLE")}

        status1, body1 = await self._send_rendered(rendered)
        if status1 != 200 or not isinstance(body1, dict):
            return status1, body1

        # Automatic parallel Round-2 pagination for `passenger.coupons.list` (`total_count` -> pages 2..5 concurrently!)
        reg_key = f"{row_def.get('call_ref')}|{row_def.get('subject_entity')}"
        serve_meta = LEGACY_REGISTRY_SERVES.get(reg_key)
        max_pages = int((serve_meta or {}).get("max_pages") or 1)
        if max_pages > 1 and body1.get("errno") in (0, "0") and isinstance(body1.get("info"), list):
            pg = (row_def.get("service") or {}).get("paging") or {}
            page_size = max(1, int(pg.get("page_size") or 100))
            tot_raw = body1.get("total_count")
            total_count = int(tot_raw) if isinstance(tot_raw, int) else len(body1["info"])
            if total_count > page_size and len(body1["info"]) >= page_size:
                target_max = min(max_pages, math.ceil(total_count / page_size))
                if target_max >= 2:
                    page_reqs = [
                        build_upstream_http_request(
                            row_def,
                            req_spec,
                            self.secrets,
                            base_urls=self.base_urls,
                            city_dict=self.city_dict,
                            page=p,
                            require_secrets=True,
                        )
                        for p in range(2, target_max + 1)
                    ]
                    valid_reqs = [pr for pr in page_reqs if pr.get("ok")]
                    if valid_reqs:
                        page_results = await asyncio.gather(
                            *[self._send_rendered(pr) for pr in valid_reqs],
                            return_exceptions=True,
                        )
                        merged_info = list(body1["info"])
                        all_pages_ok = True
                        for pres in page_results:
                            if isinstance(pres, tuple) and pres[0] == 200 and isinstance(pres[1], dict) and isinstance(pres[1].get("info"), list):
                                merged_info.extend(pres[1]["info"])
                            else:
                                all_pages_ok = False
                        out_body = dict(body1)
                        out_body["info"] = merged_info
                        out_body["_all_pages_ok"] = all_pages_ok
                        return 200, out_body

        return status1, body1
