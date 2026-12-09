"""Fact Fabric v2.0 — Native Python `asyncio` Capability & Fact Execution Kernel.

Implements the approved Capability & Fact Fabric v2.0 runtime engine:
  1. Ephemeral Bounded RAM LRU Session Fact Snapshot Pool (64 MiB cap, strict `valid_for_s` TTL,
     cross-session `GLOBAL_DICT` cache, `INVALIDATES` write-action eviction hook, and `asyncio`
     Singleflight deduplication — ZERO persistent `session.storage` KV writes per 11-04 ruling).
  2. Dynamic 4-Edge Capability DAG Scheduler (zero round barriers, `COVERS` superset pruning via
     `target_capability`, reactive `DERIVES_FROM` single-anchor & bounded `fan_out` dispatch across
     all 11 business target types and Wave-2 2-hop chains, fail-closed `OWNED_BY_SUBJECT` anchor
     ownership gate, per-capability `asyncio.wait_for` hard `timeout_ms` cutoff, and `FALLBACK_TO`
     degradation on `TIMEOUT` / `HTTP_5XX`).
  3. Closed 16-Operator Pure Extraction & List-Aggregation Pipeline (`AF-02`) + `city_pricing_opening_catalog`
     static master dictionary lookup + seamless integration with `catalog_engine.normalizers_v2`.
  4. 100% `locate-query/v2` schema & three-valued Kleene `UNKNOWN` parity (`AF-07`).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
import time
from typing import Any

from catalog_engine.city_dict_371 import BUNDLED_371_CITY_DICT
from catalog_engine.fact_value_labels import FactValueLabels

CN_TZ = timezone(timedelta(hours=8))
LETTERS = "abcdefghij"
PASSPORT_BIT = 1 << 48
SCHEMA_V2 = "locate-query/v2"
REQUEST_SCHEMA_V1 = "locate-query-request/v1"
REQUEST_SCHEMA_V2 = "locate-query-request/v2"
MAX_FACT_LIST_ITEMS = 20
MAX_TRACK_FACT_ITEMS = 240
ROWS_PER_SECTION_MAX = 500
ORDER_PROVIDER_ROW_CAP = 60

_DIGITS_RE = re.compile(r"^[1-9][0-9]{0,31}$")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")
_LONG_DIGITS_RE = re.compile(r"[0-9]{15}")
_WALL_TIME_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?$")
_PII_CARD_OR_PHONE_TOKEN_RE = re.compile(r"(?<![0-9A-Za-z])(?:\d{17}[\dXx]|\d{11,})(?![0-9A-Za-z])")
_FREE_TEXT_PII_RE = re.compile(r"(?<![0-9A-Za-z])(?:\d{17}[\dXx]|1[3-9]\d{9})(?![0-9A-Za-z])")
_EXPLICIT_PII_KEY_RE = re.compile(
    r"(?:^|[._])(?:[a-z0-9_]*_)?(?:phone|phone_no|phone_num|mobile|tel|telephone|contact|contact_phone|contact_tel|id_card|idcard|cert_no|bank_card|card_no|account_no)$",
    re.IGNORECASE,
)
_BUSINESS_ID_KEY_RE = re.compile(
    r"(?:^|[._])(?:id|ids|uid|pid|oid|xid|rid|batchid|batch_id|orderid|order_id|order_ids|couponid|coupon_id|coupon_ids|estimate_id|application_id|out_order_id|out_trade_id|out_trade_no|order_no|serial_no|trade_no|titan_id|trace_id|traceid|deduct_coupon_id|pay_order_id|bill_id|activity_id|activityid|act_id|worksheet_id|worksheet_ids|case_id|case_ids|driver_id|rule_id|dict_id|code|no|time|ts|epoch)$",
    re.IGNORECASE,
)
_MISSING = object()

# Legacy LOCATE / locate_query.js binding & source metadata (100% aligned with capability_bindings.json + runtime-plan.json)
LEGACY_BINDING_SPECS: dict[str, dict[str, Any]] = {
    "registry:foundation-coupon/getAllCoupons|PASSENGER": {
        "source_capability_id": "coupon.list",
        "via": None,
        "plan_entity": "coupon",
        "id_prefix": "c",
        "history_gap": True,
        "is_paged": True,
        "status_field": "status",
        "event_time": "bind_time",
        "times": (
            ("bind_time", "bind_time"),
            ("enable_time", "enable_time"),
            ("expire_time", "expire_time"),
            ("spend_time", "spend_time"),
        ),
        "keys": (("order", "orderid"),),
        "label_templates": ("{name}", "优惠券 · 类型{coupon_type} · {expire_time} 到期", "优惠券"),
    },
    "registry:uemc-vision/getOrderList|PASSENGER": {
        "source_capability_id": "order.list",
        "via": "FETCH.trip",
        "plan_entity": "order",
        "id_prefix": "o",
        "history_gap": False,
        "is_paged": False,
        "provider_cap": ORDER_PROVIDER_ROW_CAP,
        "status_none": True,
        "status_text_field": "status",
        "event_time": "created",
        "times": (
            ("created", "moments.created"),
            ("finished", "moments.finished"),
            ("cancelled", "moments.cancelled"),
        ),
        "keys": (),
        "label_templates": ("{product}", "{product_name}", "{business_type_name}", "订单"),
    },
    "registry:gulfstream-pay/getBillResult|ORDER": {
        "source_capability_id": "bill.detail",
        "via": None,
        "plan_entity": "bill",
        "id_prefix": "o",
        "exists_field": "passenger_bill",
        "self_order_key": True,
        "label_templates": ("账单",),
    },
    "registry:kefu-keel/pageQueryByCondition|PASSENGER": {
        "source_capability_id": "worksheet.list",
        "via": None,
        "plan_entity": "worksheet",
        "id_prefix": "w",
        "is_paged": True,
        "status_field": "process_state",
        "event_time": "created",
        "times": (("created", "create_time"), ("updated", "update_time")),
        "keys": (("order", "order_id"),),
        "label_templates": ("工单 · {create_time}", "工单 · {update_time}", "工单"),
    },
    "registry:kefu-keel/pageQueryByCondition|ORDER": {
        "source_capability_id": "worksheet.list",
        "via": None,
        "plan_entity": "worksheet",
        "id_prefix": "w",
        "is_paged": True,
        "status_field": "process_state",
        "event_time": "created",
        "times": (("created", "create_time"), ("updated", "update_time")),
        "keys": (("order", "order_id"),),
        "self_order_key_fallback": True,
        "label_templates": ("工单 · {create_time}", "工单 · {update_time}", "工单"),
    },
    "registry:query-engine/bubble8905|PASSENGER": {
        "source_capability_id": "estimate.list",
        "via": None,
        "plan_entity": "estimate",
        "id_prefix": "e",
        "is_paged": False,
        "no_source_total": True,
        "event_time": "bubble",
        "times": (("bubble", "bubble_time_s"),),
        "label_templates": ("冒泡 · {bubble_time_s}", "冒泡"),
    },
    "registry:foundation-coupon/getAllCards|PASSENGER": {
        "source_capability_id": "card.list",
        "via": None,
        "plan_entity": "card",
        "id_prefix": "k",
        "is_paged": True,
        "status_field": "status",
        "event_time": "bind_time",
        "times": (
            ("bind_time", "bind_time"),
            ("enable_time", "enable_time"),
            ("expire_time", "expire_time"),
        ),
        "label_templates": ("{card_name}", "{name}", "卡"),
    },
    "registry:phoenix-asset/queryAllBonusRecord|PASSENGER": {
        "source_capability_id": "fund.list",
        "via": None,
        "plan_entity": "fund",
        "id_prefix": "f",
        "event_time": "created",
        "times": (("created", "create_time"),),
        "label_templates": ("{transaction_name}", "返车费"),
    },
    "registry:phoenix-asset/getBonusBalance|PASSENGER": {
        "source_capability_id": "fund.balance",
        "via": None,
        "plan_entity": "fund_balance",
        "id_prefix": "p",
        "subject_key": True,
        "label_templates": ("返车费余额",),
    },
    "registry:marketing-tether/get_user_act|PASSENGER": {
        "source_capability_id": "activity.list",
        "via": None,
        "plan_entity": "activity",
        "id_prefix": "a",
        "is_paged": True,
        "status_field": "status",
        "event_time": "last_action_time",
        "times": (
            ("start_time", "start_time"),
            ("end_time", "end_time"),
            ("last_view_time", "last_view_time"),
            ("last_action_time", "last_action_time"),
            ("final_time", "final_time"),
        ),
        "label_templates": ("{xid_activity_name}", "{activity_name}", "{name}", "营销活动"),
    },
    "registry:memberx/userCenter|PASSENGER": {
        "source_capability_id": "account.level",
        "via": None,
        "plan_entity": "account_level",
        "id_prefix": "p",
        "subject_key": True,
        "label_templates": ("{level_name_new}", "{level_name}", "会员等级"),
    },
    "registry:memberx/mlMemberUserInfo|PASSENGER": {
        "source_capability_id": "account.growth",
        "via": None,
        "plan_entity": "account_growth",
        "id_prefix": "g",
        "row_id_digits": True,
        "label_templates": ("成长值 · {date}", "成长值"),
    },
    "registry:noah/newRepeatTimes|PASSENGER": {
        "source_capability_id": "contacts.times",
        "via": None,
        "plan_entity": "contacts_times",
        "id_prefix": "p",
        "subject_key": True,
        "label_templates": ("近 20 天在线进线",),
    },
    "registry:janus-solution/queryDriverPositionByDate|ORDER": {
        "source_capability_id": "driver.track_points",
        "via": "FETCH.trip",
        "plan_entity": "track",
        "id_prefix": "o",
        "self_order_key": True,
        "label_templates": ("行程点位与司机轨迹",),
    },
}

LEGACY_CID_FALLBACK: dict[str, str] = {
    "passenger.coupons.list": "registry:foundation-coupon/getAllCoupons|PASSENGER",
    "passenger.orders.list": "registry:uemc-vision/getOrderList|PASSENGER",
    "passenger.order.bill": "registry:gulfstream-pay/getBillResult|ORDER",
    "passenger.worksheets.list": "registry:kefu-keel/pageQueryByCondition|PASSENGER",
    "passenger.order.worksheets": "registry:kefu-keel/pageQueryByCondition|ORDER",
    "passenger.estimates.list": "registry:query-engine/bubble8905|PASSENGER",
    "passenger.cards.list": "registry:foundation-coupon/getAllCards|PASSENGER",
    "passenger.activities.list": "registry:marketing-tether/get_user_act|PASSENGER",
    "passenger.account.level": "registry:memberx/userCenter|PASSENGER",
    "passenger.account.growth": "registry:memberx/mlMemberUserInfo|PASSENGER",
    "driver.track_points": "registry:janus-solution/queryDriverPositionByDate|ORDER",
}

RELATION_SPECS: dict[tuple[str, str], tuple[str, str, str, str, str, str, str | None]] = {
    ("coupon", "order"): (
        "R02",
        "coupon",
        "order",
        "USED_ON",
        "orderid",
        "MEASURED",
        "$.info[?(@.couponid==目标券)].orderid",
    ),
    ("bill", "order"): (
        "R04",
        "order",
        "bill",
        "PRODUCES",
        "order_id",
        "MEASURED",
        None,
    ),
    ("worksheet", "order"): (
        "R09",
        "worksheet",
        "order",
        "ABOUT",
        "order_id",
        "MEASURED",
        None,
    ),
}

# All 15 subject/domain entity prefixes (covering all 12 catalog `subject_entity` classes + city/product/card)
ENTITY_PREFIXES: dict[str, str] = {
    "PASSENGER": "p",
    "ORDER": "o",
    "COUPON": "c",
    "COUPON_BATCH": "b",
    "ACTIVITY": "a",
    "CARD": "k",
    "WORKSHEET": "w",
    "ESTIMATE": "e",
    "INVOICE": "i",
    "DRIVER": "d",
    "LIABILITY_CASE": "l",
    "CITY": "g",
    "PRODUCT": "m",
    "SCENE": "s",
    "PAYMENT": "o",
}

# All 12 `targets` / `anchor` prefixes (100% aligned with `locate_query.js:409-410`)
TARGET_PREFIXES: dict[str, str] = {
    "order": "o",
    "coupon": "c",
    "estimate": "e",
    "activity": "a",
    "coupon_batch": "b",
    "card": "k",
    "worksheet": "w",
    "city": "g",
    "product": "m",
    "invoice": "i",
    "driver": "d",
    "liability_case": "l",
}

SUBJECT_ENTITY_TO_TARGET_KEY: dict[str, str] = {
    "ORDER": "order",
    "PAYMENT": "order",
    "COUPON": "coupon",
    "COUPON_BATCH": "coupon_batch",
    "ACTIVITY": "activity",
    "CARD": "card",
    "WORKSHEET": "worksheet",
    "ESTIMATE": "estimate",
    "INVOICE": "invoice",
    "DRIVER": "driver",
    "LIABILITY_CASE": "liability_case",
}

KEYTYPE_TO_TARGET_KEY: dict[str, tuple[str, str]] = {
    "order_id": ("order", "o"),
    "coupon_id": ("coupon", "c"),
    "coupon_batch_id": ("coupon_batch", "b"),
    "activity_id": ("activity", "a"),
    "estimate_id": ("estimate", "e"),
    "worksheet_id": ("worksheet", "w"),
    "invoice_app_id": ("invoice", "i"),
    "driver_id": ("driver", "d"),
    "liability_case_id": ("liability_case", "l"),
    "city_id": ("city", "g"),
    "product_id": ("product", "m"),
}

# Built-in fallback 2-hop DERIVES_FROM rules for Wave-1 & Wave-2 subject entities (used alongside `fabric_v2.graph.derives_from`)
DEFAULT_SUBJECT_DERIVATIONS: dict[str, list[dict[str, Any]]] = {
    "COUPON_BATCH": [
        {"key_type": "coupon_batch_id", "from_capability": "coupon.detail"},
        {"key_type": "coupon_batch_id", "from_capability": "passenger.coupons.list"},
    ],
    "ESTIMATE": [
        {"key_type": "estimate_id", "from_capability": "passenger.estimates.list"},
    ],
    "WORKSHEET": [
        {"key_type": "worksheet_id", "from_capability": "passenger.worksheets.list"},
        {"key_type": "worksheet_id", "from_capability": "passenger.order.worksheets"},
    ],
    "INVOICE": [
        {"key_type": "invoice_app_id", "from_capability": "passenger.invoices.history"},
    ],
    "DRIVER": [
        {"key_type": "driver_id", "from_capability": "passenger.orders.list"},
    ],
    "LIABILITY_CASE": [
        {"key_type": "liability_case_id", "from_capability": "order.ihap_cc.cases"},
        {"key_type": "liability_case_id", "from_capability": "passenger.ihap_cc.reported_cases"},
        {"key_type": "liability_case_id", "from_capability": "order.governance_cases"},
    ],
    "ACTIVITY": [
        {"key_type": "activity_id", "from_capability": "passenger.activities.list"},
    ],
    "COUPON": [
        {"key_type": "coupon_id", "from_capability": "passenger.coupons.list"},
    ],
}

# Transport callable signature: async (capability_id, request_spec) -> (http_status, parsed_or_raw_body)
AsyncTransport = Callable[[str, dict[str, Any]], Awaitable[tuple[int, Any]]]


def _load_normalizers_v2() -> tuple[Callable[..., Any] | None, Callable[..., Any] | None, Callable[..., Any] | None]:
    try:
        from catalog_engine.normalizers_v2 import (  # noqa: PLC0415
            extract_foreign_keys_from_rows,
            preprocess_upstream_response,
            project_derived_order_facts,
        )

        return preprocess_upstream_response, extract_foreign_keys_from_rows, project_derived_order_facts
    except Exception:  # noqa: BLE001
        return None, None, None


def _code_norm(v: Any) -> str | None:
    """Canonical text of a code for set membership: bools as true/false, integral floats as ints, strings stripped."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() else str(v)
    s = str(v).strip()
    return s.lower() if s.lower() in ("true", "false") else (s or None)


def _code_sets_boolean(quality: str, val: Any, true_values: Any, false_values: Any) -> dict[str, Any]:
    """Strict three-valued membership: declared true code -> True, declared false code -> False, else UNKNOWN."""
    key = _code_norm(val) if quality == "KNOWN" else None
    if key is None:
        return {"quality": "UNKNOWN", "value": None}
    if key in {_code_norm(x) for x in (true_values or [])}:
        return {"quality": "KNOWN", "value": True}
    if key in {_code_norm(x) for x in (false_values or [])}:
        return {"quality": "KNOWN", "value": False}
    return {"quality": "UNKNOWN", "value": None, "reason": "CODE_NOT_DECLARED"}


def encode_ref(raw: Any, prefix: str) -> str | None:
    """Encode a raw entity ID into a letter-obfuscated reference (`o-...`, `p-...`, etc.)."""
    if isinstance(raw, bool) or raw is None or not prefix:
        return None
    s = str(raw).strip()
    if not s or s == "0":
        return None
    if _DIGITS_RE.match(s):
        return prefix + "-" + "".join(LETTERS[int(ch)] for ch in s)
    if _TOKEN_RE.match(s) and not _LONG_DIGITS_RE.search(s):
        return prefix + "-x" + s
    return None


def decode_ref(ref: Any, expected_prefix: str | None = None) -> str | None:
    """Decode a letter-obfuscated reference back to raw ID digits/token."""
    if not isinstance(ref, str) or len(ref) < 3 or ref[1] != "-":
        return None
    pfx, body = ref[0], ref[2:]
    if expected_prefix and pfx != expected_prefix:
        return None
    if body.startswith("x") and len(body) > 1:
        tok = body[1:]
        return tok if (_TOKEN_RE.match(tok) and not _LONG_DIGITS_RE.search(tok)) else None
    if body and all("a" <= ch <= "j" for ch in body):
        digits = "".join(str(ord(ch) - ord("a")) for ch in body)
        return digits if _DIGITS_RE.match(digits) else None
    return None


def _iso_utc(ms: float | int) -> str:
    dt = datetime.fromtimestamp(float(ms) / 1000.0, timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms) % 1000:03d}Z"


def _parse_cutoff_ms(cutoff_at: str, fallback_ms: int) -> int:
    s = cutoff_at.strip()
    if not s:
        return fallback_ms
    if s.isdigit():
        n = int(s)
        return n * 1000 if n < 100_000_000_000 else n
    try:
        iso_s = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=CN_TZ)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return fallback_ms


# ---------------------------------------------------------------------------
# 1. Closed 16-Operator Pure Extraction & List-Aggregation Engine (AF-02)
# ---------------------------------------------------------------------------

CANONICAL_16_PURE_OPERATORS = frozenset(
    {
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
)

COMPAT_PURE_OPERATOR_ALIASES = frozenset(
    {
        "coalesce",
        "to_int",
        "to_float",
        "fen_to_yuan",
        "cent_to_yuan_str",
        "clean_zero_time",
        "ts_to_iso",
        "encode_ref",
        "decode_ref",
        "split_csv",
        "slice_head",
        "list_count",
        "list_filter_count",
        "list_pluck_unique",
        "dict_lookup",
    }
)

CLOSED_PURE_OPERATORS = CANONICAL_16_PURE_OPERATORS | COMPAT_PURE_OPERATOR_ALIASES


def _extract_dot_path_raw(obj: Any, dotted: str) -> Any:
    if not dotted:
        return obj
    cur = obj
    for seg in dotted.split("."):
        if isinstance(cur, Mapping) and seg in cur:
            cur = cur[seg]
        elif isinstance(cur, list) and seg.isdigit() and int(seg) < len(cur):
            cur = cur[int(seg)]
        else:
            return _MISSING
    return cur


def extract_dot_path(obj: Any, dotted: str) -> Any:
    """Extract a dot-separated field path from a nested dict/list without throwing."""
    got = _extract_dot_path_raw(obj, dotted)
    return None if got is _MISSING else got


def _to_epoch_ms(val: Any) -> int | None:
    if val is None or isinstance(val, bool) or val == "":
        return None
    if isinstance(val, (int, float)):
        if val <= 0:
            return None
        return int(val * 1000) if val < 100_000_000_000 else int(val)
    s = str(val).strip()
    if not s or s[:4] in ("0000", "1970", "1971"):
        return None
    if s.isdigit():
        n = int(s)
        if n <= 0:
            return None
        return n * 1000 if len(s) <= 10 else n
    try:
        iso_s = s[:-1] + "+00:00" if s.endswith("Z") else s.replace(" ", "T", 1)
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=CN_TZ)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _matches_where(item: Any, arg: Mapping[str, Any]) -> bool:
    fld = str(arg.get("field") or "")
    target = extract_dot_path(item, fld) if (fld and isinstance(item, Mapping)) else item
    if "eq" in arg and target != arg["eq"]:
        return False
    if "ne" in arg and target == arg["ne"]:
        return False
    if "in" in arg and isinstance(arg["in"], (list, tuple, set)) and target not in arg["in"]:
        return False
    if "gt" in arg:
        try:
            if float(target) <= float(arg["gt"]):
                return False
        except (TypeError, ValueError):
            return False
    if "gte" in arg:
        try:
            if float(target) < float(arg["gte"]):
                return False
        except (TypeError, ValueError):
            return False
    return True


def apply_pure_operator_chain(
    val: Any,
    ops: list[str | dict[str, Any]],
    *,
    row_obj: dict[str, Any] | None = None,
    all_rows: list[dict[str, Any]] | None = None,
    city_dict: Mapping[int, dict[str, Any]] | None = None,
    cutoff_ms: int | None = None,
) -> Any:
    """Execute a closed declarative chain of pure extraction / list-aggregation operators (`AF-02`)."""
    cur = val
    for step in ops:
        op_name = step if isinstance(step, str) else str(step.get("op") or "")
        arg = step if isinstance(step, dict) else {}
        if op_name not in CLOSED_PURE_OPERATORS:
            raise ValueError(f"Unsupported non-closed operator: {op_name!r}")

        if op_name == "jsonpath":
            p = arg.get("path")
            if isinstance(p, str) and row_obj is not None:
                cur = extract_dot_path(row_obj, p)
        elif op_name in ("coalesce_sparse", "coalesce"):
            if cur in (None, "") and row_obj is not None:
                for alt in arg.get("paths") or []:
                    cand = extract_dot_path(row_obj, str(alt))
                    if cand not in (None, ""):
                        cur = cand
                        break
            if cur in (None, "") and "default" in arg:
                cur = arg["default"]
        elif op_name == "to_int":
            if cur is not None and not isinstance(cur, bool):
                try:
                    cur = int(str(cur).strip())
                except (ValueError, TypeError):
                    cur = None
        elif op_name == "to_float":
            if cur is not None and not isinstance(cur, bool):
                try:
                    cur = float(str(cur).strip())
                except (ValueError, TypeError):
                    cur = None
        elif op_name in ("cent_to_yuan", "fen_to_yuan"):
            if cur is not None and not isinstance(cur, bool):
                try:
                    cur = round(float(cur) / 100.0, 2)
                except (ValueError, TypeError):
                    cur = None
        elif op_name == "cent_to_yuan_str":
            if cur is not None and not isinstance(cur, bool):
                try:
                    s = f"{float(cur) / 100.0:.2f}".rstrip("0").rstrip(".")
                    cur = f"{s}元"
                except (ValueError, TypeError):
                    cur = None
        elif op_name == "clean_zero_time":
            if isinstance(cur, str):
                parts = [p.strip() for p in cur.split(",") if p.strip()]
                last = parts[-1] if parts else ""
                cur = None if (not last or last[:4] in ("0000", "1970", "1971")) else last
        elif op_name == "ts_to_iso":
            ms = _to_epoch_ms(cur)
            cur = datetime.fromtimestamp(ms / 1000.0, CN_TZ).isoformat(timespec="seconds") if ms is not None else None
        elif op_name == "ts_to_ms":
            cur = _to_epoch_ms(cur)
        elif op_name == "pii_mask_tail":
            if isinstance(cur, str):
                if len(cur) >= 11 and (cur.isdigit() or re.fullmatch(r"\d{17}[\dXx]", cur)):
                    cur = f"尾号{cur[-4:]}"
                else:
                    cur = _PII_CARD_OR_PHONE_TOKEN_RE.sub(lambda m: f"尾号{m.group(0)[-4:]}", cur)
        elif op_name == "exists_non_empty":
            if isinstance(cur, (list, dict, str)):
                cur = len(cur) > 0
            else:
                cur = bool(cur) if cur is not None else False
        elif op_name in ("array_len", "list_count"):
            if isinstance(cur, list):
                cur = len(cur)
            elif all_rows is not None and (op_name == "list_count" or arg.get("use_all_rows")):
                cur = len(all_rows)
            elif cur is None:
                cur = 0
        elif op_name in ("array_count_where", "list_filter_count"):
            src_list = cur if isinstance(cur, list) else (all_rows if (all_rows is not None and arg) else None)
            if isinstance(src_list, list):
                if any(k in arg for k in ("field", "eq", "ne", "in", "gt", "gte")):
                    cur = sum(1 for it in src_list if _matches_where(it, arg))
                else:
                    cur = len(src_list)
        elif op_name == "array_latest_by":
            if isinstance(cur, list):
                if not cur:
                    cur = None
                else:
                    sort_fld = str(arg.get("sort_by") or "").lstrip("-")
                    if sort_fld:
                        ranked = sorted(
                            cur,
                            key=lambda it: (
                                _to_epoch_ms(extract_dot_path(it, sort_fld))
                                or (
                                    float(extract_dot_path(it, sort_fld))
                                    if isinstance(extract_dot_path(it, sort_fld), (int, float))
                                    else -1
                                )
                            )
                            if isinstance(it, Mapping)
                            else -1,
                            reverse=True,
                        )
                        chosen = ranked[0]
                    else:
                        chosen = cur[0]
                    pick_fld = arg.get("pick")
                    cur = extract_dot_path(chosen, str(pick_fld)) if (pick_fld and isinstance(chosen, Mapping)) else chosen
        elif op_name == "array_sum_field":
            src_list = cur if isinstance(cur, list) else (all_rows if (all_rows is not None and arg.get("field")) else None)
            if isinstance(src_list, list):
                fld = str(arg.get("field") or "")
                total = 0.0
                has_int_only = True
                for it in src_list:
                    raw_v = extract_dot_path(it, fld) if (fld and isinstance(it, Mapping)) else it
                    if raw_v is None or isinstance(raw_v, bool):
                        continue
                    try:
                        fv = float(raw_v)
                        if not isinstance(raw_v, int) and not (isinstance(raw_v, str) and raw_v.lstrip("-").isdigit()):
                            has_int_only = False
                        total += fv
                    except (TypeError, ValueError):
                        continue
                cur = int(total) if has_int_only else round(total, 2)
        elif op_name in ("array_distinct_join", "list_pluck_unique"):
            src_list = cur if isinstance(cur, list) else (all_rows if all_rows is not None else [])
            fld = str(arg.get("field") or "")
            limit_n = int(arg.get("limit") or 20)
            seen: list[Any] = []
            for it in src_list:
                v0 = extract_dot_path(it, fld) if (fld and isinstance(it, Mapping)) else it
                if v0 not in (None, "") and v0 not in seen:
                    seen.append(v0)
            sliced = seen[:limit_n]
            if op_name == "array_distinct_join" and "sep" in arg:
                cur = str(arg["sep"]).join(str(x) for x in sliced)
            elif op_name == "array_distinct_join" and isinstance(step, str):
                cur = ",".join(str(x) for x in sliced)
            else:
                cur = sliced
        elif op_name == "time_window_count":
            src_list = cur if isinstance(cur, list) else (all_rows or [])
            fld = str(arg.get("time_field") or arg.get("field") or "create_time")
            win_ms = int(float(arg.get("window_days") or 7) * 86_400_000)
            ref_ms = cutoff_ms if cutoff_ms is not None else int(time.time() * 1000)
            lo_ms = ref_ms - win_ms
            cnt = 0
            for it in src_list:
                tms = _to_epoch_ms(extract_dot_path(it, fld) if isinstance(it, Mapping) else it)
                if tms is not None and lo_ms <= tms <= ref_ms:
                    cnt += 1
            cur = cnt
        elif op_name == "bitmask_test":
            mask = int(arg.get("mask") or 1)
            if cur is not None and not isinstance(cur, bool):
                try:
                    cur = (int(str(cur).strip()) & mask) != 0
                except (TypeError, ValueError):
                    cur = None
        elif op_name in ("lookup_catalog_dict", "dict_lookup"):
            if city_dict and cur is not None:
                try:
                    entry = city_dict.get(int(cur))
                    cur = entry.get(str(arg.get("key") or "city_name")) if isinstance(entry, Mapping) else None
                except (ValueError, TypeError):
                    cur = None
        elif op_name == "errno_empty_map":
            empty_codes = set(arg.get("empty_codes") or [102, "102", 80100, "80100", 80501, "80501", 40010, "40010"])
            if cur in empty_codes:
                cur = arg.get("to", 0)
        elif op_name == "math_diff_nonneg":
            minuend_path = arg.get("minuend")
            subtrahend_path = arg.get("subtrahend")
            a_val = extract_dot_path(row_obj, str(minuend_path)) if (minuend_path and row_obj) else cur
            b_val = extract_dot_path(row_obj, str(subtrahend_path)) if (subtrahend_path and row_obj) else arg.get("sub", 0)
            try:
                diff = float(a_val) - float(b_val)
                res_n = max(0.0, diff)
                cur = int(res_n) if (isinstance(a_val, int) and isinstance(b_val, int)) else round(res_n, 2)
            except (TypeError, ValueError):
                cur = None
        elif op_name == "encode_ref":
            cur = encode_ref(cur, str(arg.get("prefix") or "o"))
        elif op_name == "decode_ref":
            cur = decode_ref(cur, arg.get("prefix"))
        elif op_name == "split_csv":
            if isinstance(cur, str):
                cur = [s.strip() for s in cur.split(str(arg.get("sep") or ",")) if s.strip()]
        elif op_name == "slice_head":
            if isinstance(cur, list):
                cur = cur[: int(arg.get("limit") or 20)]
    return cur


# ---------------------------------------------------------------------------
# 2. Ephemeral Bounded RAM LRU Session Fact Snapshot Pool + Singleflight
# ---------------------------------------------------------------------------


class EphemeralFactSnapshotPool:
    """In-process bounded RAM LRU snapshot cache + `asyncio` Singleflight deduplicator.

    Strictly lives in ephemeral Python process RAM — ZERO Dify `session.storage` KV writes.
    """

    def __init__(self, *, max_bytes: int = 64 * 1024 * 1024, default_ttl_s: int = 120) -> None:
        self.max_bytes = max(4096, int(max_bytes))
        self.default_ttl_s = max(1, int(default_ttl_s))
        self._entries: OrderedDict[tuple[str, ...], tuple[float, int, dict[str, Any]]] = OrderedDict()
        self._used_bytes = 0
        self._inflight: dict[tuple[str, ...], asyncio.Task[dict[str, Any]]] = {}
        self.hits = 0
        self.misses = 0
        self.singleflight_joins = 0
        self.evictions = 0

    @property
    def used_bytes(self) -> int:
        return self._used_bytes

    @property
    def size(self) -> int:
        return len(self._entries)

    def get(self, key: tuple[str, ...], *, now_mono: float | None = None) -> dict[str, Any] | None:
        now = time.monotonic() if now_mono is None else now_mono
        rec = self._entries.get(key)
        if rec is None:
            self.misses += 1
            return None
        exp, sz, payload = rec
        if now > exp:
            self._entries.pop(key, None)
            self._used_bytes = max(0, self._used_bytes - sz)
            self.misses += 1
            return None
        self._entries.move_to_end(key)
        self.hits += 1
        return deepcopy(payload)

    def put(
        self,
        key: tuple[str, ...],
        payload: dict[str, Any],
        *,
        ttl_s: int | None = None,
        now_mono: float | None = None,
    ) -> None:
        eff_ttl = self.default_ttl_s if ttl_s is None else max(0, int(ttl_s))
        if eff_ttl <= 0:
            return
        encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        sz = len(encoded)
        if sz > self.max_bytes:
            return
        now = time.monotonic() if now_mono is None else now_mono
        if key in self._entries:
            _, old_sz, _ = self._entries.pop(key)
            self._used_bytes = max(0, self._used_bytes - old_sz)
        while self._entries and self._used_bytes + sz > self.max_bytes:
            _, (_, victim_sz, _) = self._entries.popitem(last=False)
            self._used_bytes = max(0, self._used_bytes - victim_sz)
            self.evictions += 1
        self._entries[key] = (now + eff_ttl, sz, deepcopy(payload))
        self._used_bytes += sz

    async def get_or_fetch(
        self,
        key: tuple[str, ...],
        ttl_s: int | None,
        fetcher: Callable[[], Awaitable[dict[str, Any]]],
    ) -> tuple[dict[str, Any], bool]:
        """Return `(section_dict, from_cache_or_singleflight)` with Singleflight deduplication."""
        cached = self.get(key)
        if cached is not None:
            return cached, True
        existing_task = self._inflight.get(key)
        if existing_task is not None:
            self.singleflight_joins += 1
            res = await existing_task
            return deepcopy(res), True

        async def _runner() -> dict[str, Any]:
            res0 = await fetcher()
            if res0.get("state") == "READ" and res0.get("status") == "OK":
                self.put(key, res0, ttl_s=ttl_s)
            return res0

        task = asyncio.create_task(_runner())
        self._inflight[key] = task
        try:
            res = await task
            return deepcopy(res), False
        finally:
            if self._inflight.get(key) is task:
                self._inflight.pop(key, None)

    def evict_capabilities(
        self,
        subject_ref: str,
        capability_ids: set[str],
        *,
        storage_scope: str | None = None,
    ) -> int:
        """Evict all cached snapshots for `(subject_ref, capability_id in capability_ids)`."""
        to_remove: list[tuple[str, ...]] = []
        for k in self._entries:
            if len(k) >= 6:
                # v1.2.1 7-tuple: (storage_scope, bundle_id, subject_ref, cid, cutoff_at, anchor_ref, ctx_fp)
                if storage_scope is not None and k[0] != storage_scope:
                    continue
                if k[2] == subject_ref and k[3] in capability_ids:
                    to_remove.append(k)
            elif len(k) >= 4 and k[1] == subject_ref and k[3] in capability_ids:
                to_remove.append(k)
        for k in to_remove:
            _, sz, _ = self._entries.pop(k)
            self._used_bytes = max(0, self._used_bytes - sz)
            self.evictions += 1
        return len(to_remove)


# ---------------------------------------------------------------------------
# 3. Built-in Foreign-Key Extractor & Sanitizer Helpers
# ---------------------------------------------------------------------------


def _is_explicit_pii_key(field_key: str) -> bool:
    if not field_key:
        return False
    low = field_key.lower()
    if low.endswith(("_count", "_times", "_turns", "_time", "_ts")):
        return False
    return bool(_EXPLICIT_PII_KEY_RE.search(field_key))


def _is_business_id_key(field_key: str) -> bool:
    if not field_key or _is_explicit_pii_key(field_key):
        return False
    return bool(_BUSINESS_ID_KEY_RE.search(field_key))


def _mask_string_for_key(s: str, field_key: str) -> str:
    if not s:
        return s
    if _is_explicit_pii_key(field_key):
        if len(s) >= 11 and (s.isdigit() or re.fullmatch(r"\d{17}[\dXx]", s)):
            return f"尾号{s[-4:]}"
        return _PII_CARD_OR_PHONE_TOKEN_RE.sub(lambda m: f"尾号{m.group(0)[-4:]}", s)
    if _is_business_id_key(field_key):
        return s
    return _FREE_TEXT_PII_RE.sub(lambda m: f"尾号{m.group(0)[-4:]}", s)


def _sanitize_nested_complex(obj: Any, *, field_key: str = "", depth: int = 0) -> Any:
    if depth > 12:
        return None
    if obj is None or isinstance(obj, (bool, int, float)):
        return obj
    if isinstance(obj, str):
        s = obj[:200] if len(obj) > 200 else obj
        return _mask_string_for_key(s, field_key)
    if isinstance(obj, list):
        lim = MAX_TRACK_FACT_ITEMS if field_key == "track.points" else 50
        return [_sanitize_nested_complex(x, field_key=field_key, depth=depth + 1) for x in obj[:lim]]
    if isinstance(obj, Mapping):
        return {
            str(dk): _sanitize_nested_complex(dv, field_key=str(dk), depth=depth + 1)
            for dk, dv in obj.items()
        }
    return str(obj)[:200]


def _sanitize_raw_fact_value(
    v: Any,
    *,
    allow_complex: bool = False,
    field_key: str = "",
) -> Any:
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        s = v[:200] if len(v) > 200 else v
        return _mask_string_for_key(s, field_key)
    if isinstance(v, list) and all(x is None or isinstance(x, (bool, int, float, str)) for x in v):
        sliced = v[:MAX_FACT_LIST_ITEMS]
        return [_sanitize_raw_fact_value(x, allow_complex=False, field_key=field_key) for x in sliced]
    if allow_complex and isinstance(v, (list, dict)):
        cleaned = _sanitize_nested_complex(v, field_key=field_key)
        s = json.dumps(cleaned, ensure_ascii=False, separators=(",", ":"))
        if len(s) <= 24000:
            return cleaned
    return _MISSING


def _wall_time_ms(val: Any) -> tuple[str, int] | None:
    """Parse Beijing wall time `YYYY-MM-DD HH:MM(:SS)` (or ISO timestamp >= year 2000) into `(clean_str, epoch_ms)`."""
    if not isinstance(val, str):
        return None
    s = val.strip()
    if not s or s[:4] in ("0000", "1970", "1971"):
        return None
    m = _WALL_TIME_RE.match(s)
    if m:
        yr = int(m.group(1))
        if yr < 2000:
            return None
        sec = m.group(6) or "00"
        try:
            dt = datetime.fromisoformat(
                f"{m.group(1)}-{m.group(2)}-{m.group(3)}T{m.group(4)}:{m.group(5)}:{sec}+08:00"
            )
            wall_s = f"{m.group(1)}-{m.group(2)}-{m.group(3)} {m.group(4)}:{m.group(5)}:{sec}" if m.group(6) else s
            return wall_s, int(dt.timestamp() * 1000)
        except ValueError:
            return None
    ms = _to_epoch_ms(s)
    if ms is not None:
        dt_cn = datetime.fromtimestamp(ms / 1000.0, CN_TZ)
        if dt_cn.year >= 2000:
            return dt_cn.strftime("%Y-%m-%d %H:%M:%S"), ms
    return None


_PLUTUS_BIZ_TO_PID: dict[str, str] = {"260": "3", "258": "1", "257": "11", "259": "9"}


def _resolve_plutus_product_str(pid_raw: Any, biz_raw: Any) -> str | None:
    for cand, is_pid in ((pid_raw, True), (biz_raw, False)):
        if cand is None or isinstance(cand, bool):
            continue
        s = str(cand).strip()
        if not s or s == "0":
            continue
        if is_pid and s.isdigit() and int(s) > 0:
            return _PLUTUS_BIZ_TO_PID.get(s, s)
        if s in _PLUTUS_BIZ_TO_PID:
            return _PLUTUS_BIZ_TO_PID[s]
    return None


def _short_scalar_text(val: Any, max_len: int = 60) -> str | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return str(val)[:max_len]
    if isinstance(val, float):
        if val.is_integer():
            return str(int(val))[:max_len]
        return str(val)[:max_len]
    if isinstance(val, str):
        s = val.strip()
        return s[:max_len] if s else None
    return None


def _render_label_templates(
    templates: tuple[str, ...] | list[str],
    item: Mapping[str, Any],
    facts: Mapping[str, Any],
) -> str | None:
    fact_suffix_map: dict[str, Any] = {}
    for fk, fv in facts.items():
        if "." in fk:
            fact_suffix_map.setdefault(fk.split(".", 1)[1], fv)
    for tpl in templates:
        ok = True

        def _repl(m: re.Match[str]) -> str:
            nonlocal ok
            fname = m.group(1)
            cand = extract_dot_path(item, fname)
            if cand in (None, "") and isinstance(item.get("raw"), Mapping):
                cand = item["raw"].get(fname)
            if cand in (None, ""):
                cand = fact_suffix_map.get(fname)
            txt = _short_scalar_text(cand, 60)
            if txt is None:
                ok = False
                return ""
            return txt

        rendered = re.sub(r"\{([A-Za-z0-9_]+)\}", _repl, tpl)
        if ok and rendered.strip():
            return rendered.strip()
    return None


def _compute_network_digest(node_ids: list[str], relations: list[dict[str, Any]]) -> str:
    edges = sorted(f"{x['from']}|{x['type']}|{x['to']}" for x in relations)
    payload = json.dumps(
        {"nodes": sorted(node_ids), "relations": edges},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"sha256:{hashlib.sha256(payload.encode('utf-8')).hexdigest()}"


def _builtin_extract_foreign_keys(
    cid: str,
    out_rows: list[dict[str, Any]],
    raw_items: list[dict[str, Any]],
) -> dict[str, list[str]]:
    """Deterministic fallback foreign-key extractor across all 11 canonical key types."""
    fks: dict[str, list[str]] = {k: [] for k in KEYTYPE_TO_TARGET_KEY}

    def _push(ktype: str, val: Any) -> None:
        if val is None or isinstance(val, bool):
            return
        if isinstance(val, list):
            for elem in val:
                _push(ktype, elem)
            return
        s = str(val).strip()
        if not s or s in ("0", "null", "None"):
            return
        dec = decode_ref(s)
        raw_s = dec if dec else s
        if raw_s and raw_s != "0" and raw_s not in fks[ktype]:
            fks[ktype].append(raw_s)

    for r in out_rows:
        if not isinstance(r, Mapping) or r.get("owner_check") == "NOT_OWNED":
            continue
        if r.get("_batch_id"):
            _push("coupon_batch_id", r["_batch_id"])
        if r.get("_xid"):
            _push("activity_id", r["_xid"])
        facts = r.get("facts") if isinstance(r.get("facts"), Mapping) else {}
        for fk, fv in facts.items():
            if fk in ("coupon.batchid", "coupon.batch_id"):
                _push("coupon_batch_id", fv)
            elif fk in ("estimate.estimate_id",):
                _push("estimate_id", fv)
            elif fk in ("activity.act_id", "activity.xid"):
                _push("activity_id", fv)

    for it in raw_items:
        if not isinstance(it, Mapping):
            continue
        raw_sub = it.get("raw") if isinstance(it.get("raw"), Mapping) else it
        for src in (it, raw_sub):
            for k in ("order_id", "orderId", "oid"):
                if k in src:
                    _push("order_id", src[k])
            for k in ("couponid", "coupon_id", "couponId"):
                if k in src:
                    _push("coupon_id", src[k])
            for k in ("batchid", "batch_id", "batchId"):
                if k in src:
                    _push("coupon_batch_id", src[k])
            for k in ("xid", "act_id", "activity_id"):
                if k in src:
                    _push("activity_id", src[k])
            for k in ("estimate_id", "eid"):
                if k in src:
                    ev = src[k]
                    if isinstance(ev, str) and ev.startswith("[") and ev.endswith("]"):
                        for tok in re.findall(r"[A-Za-z0-9_]{3,64}", ev):
                            _push("estimate_id", tok)
                    else:
                        _push("estimate_id", ev)
            for k in ("worksheet_id", "ark_worksheet_id", "ticket_id"):
                if k in src:
                    _push("worksheet_id", src[k])
            if cid in ("passenger.worksheets.list", "passenger.order.worksheets") and "id" in src:
                _push("worksheet_id", src["id"])
            for k in ("application_id", "applicationId", "apply_id", "invoice_id"):
                if k in src:
                    _push("invoice_app_id", src[k])
            if cid == "passenger.invoices.history" and "id" in src:
                _push("invoice_app_id", src["id"])
            for k in ("driver_id", "driverId", "did"):
                if k in src:
                    _push("driver_id", src[k])
            for k in ("case_id", "caseId", "cc_case_id", "appeal_id", "case_ids"):
                if k in src:
                    _push("liability_case_id", src[k])
            for nested_arr_key in ("list", "cases", "records", "items"):
                nested_arr = src.get(nested_arr_key)
                if isinstance(nested_arr, list):
                    for nit in nested_arr:
                        if isinstance(nit, Mapping):
                            for ck in ("case_id", "caseId", "cc_case_id", "appeal_id", "id"):
                                if ck in nit and ("ihap" in cid or "governance" in cid or "liability" in cid):
                                    _push("liability_case_id", nit[ck])
                            for wk in ("worksheet_id", "ark_worksheet_id"):
                                if wk in nit:
                                    _push("worksheet_id", nit[wk])
            if cid in ("order.ihap_cc.cases", "passenger.ihap_cc.reported_cases", "order.governance_cases") and "id" in src:
                _push("liability_case_id", src["id"])
            for k in ("area", "city_id", "district"):
                if k in src:
                    _push("city_id", src[k])
            for k in ("product_id", "business_id"):
                if k in src:
                    _push("product_id", src[k])

    return {k: v for k, v in fks.items() if v}


# ---------------------------------------------------------------------------
# 4. Dynamic 4-Edge Capability DAG Scheduler & Fact Fabric Executor
# ---------------------------------------------------------------------------


class FactFabricKernel:
    """Asynchronous DAG capability & fact executor backed by `master_catalog_v1.json`."""

    def __init__(
        self,
        catalog_rows: list[dict[str, Any]],
        *,
        bundle_id: str = "cat_000078_db9c3777",
        content_sha256: str = "",
        city_opening_rows: list[dict[str, Any]] | None = None,
        info_catalog_rows: list[dict[str, Any]] | None = None,
        fact_catalog_rows: list[dict[str, Any]] | None = None,
        snapshot_pool: EphemeralFactSnapshotPool | None = None,
        storage_scope: str = "default",
        value_label_rows: list[dict[str, Any]] | None = None,
        value_label_binding_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        self.bundle_id = bundle_id
        self.storage_scope = str(storage_scope or "default")
        self.content_sha256 = content_sha256 or hashlib.sha256(
            json.dumps(catalog_rows, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        ver_m = re.match(r"^cat_(\d{6})_", bundle_id)
        self.catalog_version = int(ver_m.group(1)) if ver_m else 1
        self.pool = snapshot_pool if snapshot_pool is not None else EphemeralFactSnapshotPool()
        self.caps: dict[str, dict[str, Any]] = {
            str(r["capability_id"]): r
            for r in catalog_rows
            if isinstance(r, dict) and r.get("capability_id")
        }
        merged_city_dict: dict[int, dict[str, Any]] = {
            k: dict(v) for k, v in BUNDLED_371_CITY_DICT.items()
        }
        for r in city_opening_rows or []:
            if isinstance(r, dict) and isinstance(r.get("area"), int):
                area_i = int(r["area"])
                entry = dict(merged_city_dict.get(area_i) or {})
                entry.update(r)
                merged_city_dict[area_i] = entry
        self.city_dict: dict[int, dict[str, Any]] = merged_city_dict
        self.info_catalog: dict[str, dict[str, Any]] = {
            str(r["info_id"]): r
            for r in (info_catalog_rows or [])
            if isinstance(r, dict) and r.get("info_id")
        }
        self.fact_catalog: dict[str, dict[str, Any]] = {
            str(r["fact_id"]): r
            for r in (fact_catalog_rows or [])
            if isinstance(r, dict) and r.get("fact_id")
        }
        # Code -> Chinese labels owned by the catalog (fact_value_label_catalog / _binding); sent as `fact_labels`
        # next to each row's raw `facts`, which stay untouched.
        self.value_labels = FactValueLabels(
            value_label_rows,
            value_label_binding_rows,
            {"city_pricing_opening_catalog": list(self.city_dict.values())},
        )
        # Pre-index INVALIDATES reverse map: handle_capability_id -> set(query_capability_id)
        self.handle_invalidations: dict[str, set[str]] = {}
        for cid, row in self.caps.items():
            sv = row.get("service") or {}
            for hid in sv.get("invalidated_by") or []:
                raw_h = str(hid)
                clean_h = raw_h.split(":", 1)[1] if raw_h.startswith("ACTION_RECEIPT:") else raw_h
                self.handle_invalidations.setdefault(clean_h, set()).add(cid)
                self.handle_invalidations.setdefault(raw_h, set()).add(cid)

    def evaluate_basic_facts(
        self,
        raw_infos: dict[str, Any],
        *,
        fact_ids: list[str] | None = None,
        request_ctx: dict[str, Any] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Deterministically evaluate explicitly imported basic facts (`fact_catalog`) with strict 3-value `UNKNOWN` semantics."""
        targets = fact_ids if fact_ids is not None else list(self.fact_catalog.keys())
        req = request_ctx or {}
        out: dict[str, dict[str, Any]] = {}

        def _extract_info(ik: str) -> tuple[str, Any]:
            if ik not in raw_infos:
                return ("UNKNOWN", None)
            entry = raw_infos[ik]
            if isinstance(entry, dict) and "quality" in entry:
                q = str(entry.get("quality") or "UNKNOWN")
                return ("KNOWN", entry.get("value")) if q == "KNOWN" else ("UNKNOWN", None)
            if entry is None:
                return ("UNKNOWN", None)
            return ("KNOWN", entry)

        for fid in targets:
            spec_row = self.fact_catalog.get(fid)
            if not spec_row:
                out[fid] = {"quality": "UNKNOWN", "value": None, "reason": "FACT_UNREGISTERED"}
                continue
            dspec = spec_row.get("derivation_spec") or {}
            mode = str(dspec.get("mode") or "PASSTHROUGH")

            if mode == "PASSTHROUGH":
                src = str(dspec.get("source_info") or fid)
                q, val = _extract_info(src)
                out[fid] = {"quality": q, "value": val if q == "KNOWN" else None}
            elif mode == "REQUEST_KEY_KNOWN":
                rk = str(dspec.get("request_key") or "object.id")
                rv = req.get(rk)
                if isinstance(rv, dict) and "quality" in rv:
                    known = rv.get("quality") == "KNOWN" and str(rv.get("value") or "").strip() != ""
                else:
                    known = rv is not None and str(rv).strip() != ""
                out[fid] = {"quality": "KNOWN", "value": bool(known)}
            elif mode == "REQUEST_OBJECT_KIND_KNOWN":
                want_kind = str(dspec.get("object_kind") or "")
                rk_kind = req.get("object.kind")
                rk_id = req.get("object.id")
                k_val = rk_kind.get("value") if isinstance(rk_kind, dict) else rk_kind
                i_val = rk_id.get("value") if isinstance(rk_id, dict) else rk_id
                matched = str(k_val or "") == want_kind and i_val is not None and str(i_val).strip() != ""
                out[fid] = {"quality": "KNOWN", "value": bool(matched)}
            elif mode == "CODE_MAP":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                if q != "KNOWN":
                    out[fid] = {"quality": "UNKNOWN", "value": None}
                else:
                    cmap = dspec.get("code_map") or {}
                    mapped = cmap.get(str(val), dspec.get("unmapped_value"))
                    out[fid] = {"quality": "KNOWN" if mapped is not None else "UNKNOWN", "value": mapped}
            elif mode == "IN_SET_BOOLEAN":
                # Codes in true_values -> True, in false_values -> False, any other code -> UNKNOWN (never a silent False).
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                out[fid] = _code_sets_boolean(q, val, dspec.get("true_values"), dspec.get("false_values"))
            elif mode == "EQ_VALUE_BOOLEAN":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                tgt = dspec.get("target_value")
                if dspec.get("other_values_false"):
                    if q != "KNOWN" or _code_norm(val) is None:
                        out[fid] = {"quality": "UNKNOWN", "value": None}
                    else:
                        out[fid] = {"quality": "KNOWN", "value": _code_norm(val) == _code_norm(tgt)}
                else:
                    out[fid] = _code_sets_boolean(q, val, [tgt], dspec.get("false_values"))
            elif mode == "PASSTHROUGH_BOOLEAN":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                out[fid] = _code_sets_boolean(q, val, [True, 1, "true"], [False, 0, "false"])
            elif mode == "PRIORITY_CODE_BOOLEAN":
                # First source whose code is declared (true or false) decides; undeclared codes fall through; none -> UNKNOWN.
                srcs = dspec.get("sources")
                if not srcs:
                    srcs = [
                        {"info_id": x, "true_values": dspec.get("true_values"), "false_values": dspec.get("false_values")}
                        for x in (dspec.get("source_priority") or [])
                    ]
                resolved: dict[str, Any] = {"quality": "UNKNOWN", "value": None}
                for sdef in srcs:
                    q, val = _extract_info(str(sdef.get("info_id") or ""))
                    r = _code_sets_boolean(q, val, sdef.get("true_values"), sdef.get("false_values"))
                    if r["quality"] == "KNOWN":
                        resolved = r
                        break
                out[fid] = resolved
            elif mode == "TRUTHY_CODE_BOOLEAN":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                if q != "KNOWN":
                    out[fid] = {"quality": "UNKNOWN", "value": None}
                else:
                    tset = {str(x).lower() for x in (dspec.get("true_values") or [True, 1, "1", "true"])}
                    fset = {str(x).lower() for x in (dspec.get("false_values") or [False, 0, "0", "false"])}
                    sv = str(val).lower()
                    if sv in tset:
                        out[fid] = {"quality": "KNOWN", "value": True}
                    elif sv in fset:
                        out[fid] = {"quality": "KNOWN", "value": False}
                    else:
                        out[fid] = {"quality": "UNKNOWN", "value": None}
            elif mode in ("GT_ZERO_BOOLEAN", "NE_ZERO_BOOLEAN"):
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                try:
                    num = float(val) if q == "KNOWN" and not isinstance(val, bool) else None
                except (TypeError, ValueError):
                    num = None
                if num is None:
                    out[fid] = {"quality": "UNKNOWN", "value": None}
                else:
                    out[fid] = {"quality": "KNOWN", "value": (num > 0 if mode == "GT_ZERO_BOOLEAN" else num != 0)}
            elif mode == "NE_SENTINEL_BOOLEAN":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                if q != "KNOWN":
                    out[fid] = {"quality": "UNKNOWN", "value": None}
                else:
                    sentinels = {str(x) for x in (dspec.get("empty_sentinels") or ["NONE", ""])}
                    out[fid] = {"quality": "KNOWN", "value": str(val) not in sentinels}
            elif mode == "NON_EMPTY_ARRAY_BOOLEAN":
                src = str(dspec.get("source_info") or "")
                q, val = _extract_info(src)
                if q != "KNOWN" or not isinstance(val, list):
                    out[fid] = {"quality": "UNKNOWN", "value": None}
                else:
                    out[fid] = {"quality": "KNOWN", "value": len(val) > 0}
            else:
                out[fid] = {"quality": "UNKNOWN", "value": None}
        return out

    def evict_on_write_handle(
        self,
        subject_ref: str,
        handle_capability_id: str,
        *,
        storage_scope: str | None = None,
    ) -> int:
        """Evict cached passenger query snapshots invalidated by an executed write handle (`AF-05`)."""
        targets = self.handle_invalidations.get(handle_capability_id) or set()
        if not targets:
            return 0
        raw_pid = decode_ref(subject_ref, "p")
        norm_ref = subject_ref
        if raw_pid and raw_pid.isdigit():
            pid_int = int(raw_pid)
            if PASSPORT_BIT < pid_int < (PASSPORT_BIT * 2):
                raw_pid = str(pid_int - PASSPORT_BIT)
            norm_ref = encode_ref(raw_pid, "p") or subject_ref
        eff_scope = storage_scope if storage_scope is not None else self.storage_scope
        return self.pool.evict_capabilities(norm_ref, targets, storage_scope=eff_scope)

    def _is_connected_for(self, row: dict[str, Any], reader: str) -> bool:
        sv = row.get("service") or {}
        readers = sv.get("readers")
        if isinstance(readers, list) and reader not in readers:
            return False
        call = sv.get("call")
        return isinstance(call, dict) and bool(call.get("host_path"))

    def _edges_of(self, cid: str) -> dict[str, Any]:
        row = self.caps.get(cid) or {}
        sv = row.get("service") or {}
        fb = sv.get("fabric_v2") or {}
        if isinstance(fb.get("graph"), dict):
            return fb["graph"]
        return fb.get("edges") if isinstance(fb.get("edges"), dict) else {}

    def _scope_of(self, cid: str) -> str:
        row = self.caps.get(cid) or {}
        sv = row.get("service") or {}
        fb = sv.get("fabric_v2") or {}
        return str(fb.get("scope") or fb.get("execution_scope") or "SUBJECT_ENTITY")

    def _timeout_s(self, cid: str) -> float:
        row = self.caps.get(cid) or {}
        fl = (row.get("service") or {}).get("failure") or {}
        tms = fl.get("timeout_ms")
        return (int(tms) / 1000.0) if isinstance(tms, int) and tms > 0 else 5.0

    def _ttl_s(self, cid: str) -> int:
        if self._scope_of(cid) == "GLOBAL_DICT":
            return 1800
        row = self.caps.get(cid) or {}
        fl = (row.get("service") or {}).get("failure") or {}
        vfs = fl.get("valid_for_s")
        return int(vfs) if isinstance(vfs, int) and vfs >= 0 else 120

    def _binding_spec_for_row(self, row_def: Mapping[str, Any]) -> dict[str, Any] | None:
        reg_key = f"{row_def.get('call_ref')}|{row_def.get('subject_entity')}"
        if reg_key in LEGACY_BINDING_SPECS:
            return LEGACY_BINDING_SPECS[reg_key]
        cid = str(row_def.get("capability_id") or "")
        fb_key = LEGACY_CID_FALLBACK.get(cid)
        return LEGACY_BINDING_SPECS.get(fb_key) if fb_key else None

    def _source_meta_for_row(self, row_def: Mapping[str, Any]) -> tuple[str, str | None, str]:
        """Return `(source_capability_id, source_via, plan_entity)` aligned with `locate_query.js`."""
        cid = str(row_def.get("capability_id") or "")
        bspec = self._binding_spec_for_row(row_def)
        if bspec is not None:
            return (
                str(bspec["source_capability_id"]),
                bspec.get("via"),
                str(bspec.get("plan_entity") or str(row_def.get("entity") or "object").lower()),
            )
        call = ((row_def.get("service") or {}).get("call") or {}) if isinstance(row_def.get("service"), Mapping) else {}
        if call.get("auth") == "DERIVED_ORDER_ANCHOR":
            return cid, "FETCH.trip", str(row_def.get("entity") or "order").lower()
        return cid, None, str(row_def.get("entity") or row_def.get("subject_entity") or "object").lower()

    @staticmethod
    def _order_ctx_fingerprint_fields(order_row: Mapping[str, Any] | None) -> dict[str, Any]:
        if not isinstance(order_row, Mapping):
            return {}
        essential_keys = (
            "area",
            "district",
            "county",
            "product_id",
            "business_id",
            "driver_id",
            "type",
            "channel",
            "airport_type",
            "railway_type",
            "carpool_type",
            "new_time",
            "assigned_time",
            "arrive_time",
            "begin_charge_time",
            "finish_time",
            "cancelled_time",
        )
        out: dict[str, Any] = {}
        raw = order_row.get("raw") if isinstance(order_row.get("raw"), Mapping) else order_row
        tctx = order_row.get("_track_ctx") if isinstance(order_row.get("_track_ctx"), Mapping) else {}
        for k in essential_keys:
            val = raw.get(k) if k in raw else (order_row.get(k) if k in order_row else tctx.get(k))
            if val not in (None, ""):
                out[k] = val
        if isinstance(tctx.get("moments"), Mapping) and tctx["moments"]:
            out["moments"] = dict(tctx["moments"])
        return out

    def _snapshot_key(
        self,
        cid: str,
        subject_ref: str,
        cutoff_at: str,
        anchor_ref: str,
        *,
        storage_scope: str | None = None,
        targets: Mapping[str, Any] | None = None,
        query_params: Mapping[str, Any] | None = None,
        extra_params: Mapping[str, Any] | None = None,
    ) -> tuple[str, ...]:
        eff_scope = str(storage_scope or self.storage_scope or "default")
        is_global = self._scope_of(cid) == "GLOBAL_DICT"
        eff_targets: dict[str, str] = {}
        if isinstance(targets, Mapping):
            for tk, tv in targets.items():
                if tv not in (None, ""):
                    if is_global and tk not in ("city", "product", "activity"):
                        continue
                    eff_targets[str(tk)] = str(tv)
        if isinstance(extra_params, Mapping):
            dtr = extra_params.get("derived_targets_raw")
            if isinstance(dtr, Mapping):
                for dtk, dtv in dtr.items():
                    if dtv not in (None, "") and str(dtk) not in eff_targets:
                        if is_global and dtk not in ("city", "product", "activity"):
                            continue
                        eff_targets[str(dtk)] = str(dtv)
            if extra_params.get("xid") not in (None, ""):
                eff_targets.setdefault("xid", str(extra_params["xid"]))

        eff_qp: dict[str, Any] = {}
        if isinstance(query_params, Mapping):
            for qk, qv in query_params.items():
                if qk != "requested_infos" and qv is not None:
                    eff_qp[str(qk)] = qv

        order_row = None
        if isinstance(extra_params, Mapping):
            order_row = (
                extra_params.get("order_row")
                if isinstance(extra_params.get("order_row"), Mapping)
                else (extra_params.get("order_ctx") if isinstance(extra_params.get("order_ctx"), Mapping) else None)
            )
        ord_fp = self._order_ctx_fingerprint_fields(order_row)
        fp_blob = json.dumps(
            {"targets": eff_targets, "params": eff_qp, "order_ctx": ord_fp},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        ctx_fp = hashlib.sha256(fp_blob.encode("utf-8")).hexdigest()
        if is_global:
            return (eff_scope, self.bundle_id, "GLOBAL_DICT", cid, "", anchor_ref, ctx_fp)
        return (eff_scope, self.bundle_id, subject_ref, cid, cutoff_at, anchor_ref, ctx_fp)

    def _prefix_for_row(self, row_def: dict[str, Any]) -> str:
        bspec = self._binding_spec_for_row(row_def)
        if bspec is not None and bspec.get("id_prefix"):
            return str(bspec["id_prefix"])
        cid = str(row_def.get("capability_id") or "")
        subj = str(row_def.get("subject_entity") or "").upper()
        if cid in ("passenger.orders.list", "driver.track_points") or subj in ("ORDER", "PAYMENT"):
            return "o"
        if cid == "passenger.coupons.list" or subj == "COUPON" or cid.startswith("coupon."):
            return "c"
        if subj == "COUPON_BATCH" or cid.startswith("coupon_batch."):
            return "b"
        if cid == "passenger.account.growth":
            return "g"
        if subj == "ACTIVITY" or "activity" in cid or "activities" in cid:
            return "a"
        if subj == "ESTIMATE" or "estimate" in cid:
            return "e"
        if subj == "WORKSHEET" or "worksheet" in cid:
            return "w"
        if subj == "INVOICE" or "invoice" in cid:
            return "i"
        if subj == "DRIVER" or cid.startswith("driver."):
            return "d"
        if subj == "LIABILITY_CASE" or cid.startswith("liability_case."):
            return "l"
        if "card" in cid:
            return "k"
        return ENTITY_PREFIXES.get(subj, "x")

    @staticmethod
    def _project_section_requested_infos(
        cid: str,
        sec: dict[str, Any],
        requested_infos: set[str] | None,
    ) -> dict[str, Any]:
        """Filter `facts` (and `facts_cut`) on a freshly copied section AFTER SnapshotPool fetch (`[P0-A1]`)."""
        if requested_infos is None or cid == "passenger.orders.list":
            return sec
        if sec.get("state") != "READ" or not isinstance(sec.get("rows"), list):
            return sec
        keep_extra = {"estimate.estimate_id"} if cid == "passenger.estimates.list" else set()
        allowed_keys = requested_infos | keep_extra
        proj_rows: list[dict[str, Any]] = []
        for r0 in sec["rows"]:
            if not isinstance(r0, dict):
                proj_rows.append(r0)
                continue
            rcopy = deepcopy(r0)
            if isinstance(rcopy.get("facts"), dict):
                new_facts = {fk: fv for fk, fv in rcopy["facts"].items() if fk in allowed_keys}
                if new_facts:
                    rcopy["facts"] = new_facts
                else:
                    rcopy.pop("facts", None)
            if isinstance(rcopy.get("facts_cut"), list):
                new_cut = [ck for ck in rcopy["facts_cut"] if ck in allowed_keys]
                if new_cut:
                    rcopy["facts_cut"] = new_cut
                else:
                    rcopy.pop("facts_cut", None)
            proj_rows.append(rcopy)
        out_sec = deepcopy(sec)
        out_sec["rows"] = proj_rows
        return out_sec

    def _extract_section_rows(
        self,
        row_def: dict[str, Any],
        parsed_body: Any,
        subject_digits: str,
        anchor_ref: str | None,
        requested_infos: set[str] | None,
        cutoff_ms: int,
        *,
        orig_parsed_body: Any = None,
    ) -> tuple[list[dict[str, Any]], int | None, bool, list[dict[str, Any]], dict[str, list[str]]]:
        """Extract normalized `locate-query/v2` rows, Kleene typed facts, and foreign keys."""
        sv = row_def.get("service") or {}
        call = sv.get("call") or {}
        fb = sv.get("fabric_v2") or {}
        op_map = (
            fb.get("operators")
            if isinstance(fb.get("operators"), dict)
            else (fb.get("op_map") if isinstance(fb.get("op_map"), dict) else {})
        )
        info_defs = row_def.get("info_defs") or row_def.get("infos") or []
        cid = str(row_def["capability_id"])
        ent = str(row_def.get("entity") or row_def.get("subject_entity") or "OBJECT")
        pfx = self._prefix_for_row(row_def)

        # Fail-closed AF-02 validation on every declared operator chain in `op_map`
        for _iid_chk, ops_chk in op_map.items():
            if isinstance(ops_chk, list):
                for stp in ops_chk:
                    op_n = stp if isinstance(stp, str) else str(stp.get("op") or "")
                    if op_n not in CLOSED_PURE_OPERATORS:
                        raise ValueError(f"Unsupported non-closed operator on {cid}.{_iid_chk}: {op_n!r}")

        bspec = self._binding_spec_for_row(row_def)
        _, _, plan_entity = self._source_meta_for_row(row_def)
        is_paged = bool(
            (bspec.get("is_paged") if bspec is not None else False)
            or (bool(sv.get("paging")) and cid not in ("passenger.orders.list", "passenger.estimates.list"))
        )
        all_pages_ok = True
        for b_cand in (orig_parsed_body, parsed_body):
            if isinstance(b_cand, Mapping) and "_all_pages_ok" in b_cand and b_cand["_all_pages_ok"] is False:
                all_pages_ok = False

        shape = call.get("shape") or ("rows" if row_def.get("kind") == "LIST" else "object")
        if shape == "object":
            root_path = ".".join(call.get("root") or [])
            src_obj = extract_dot_path(parsed_body, root_path) if root_path else parsed_body
            if isinstance(src_obj, list) and cid == "driver.track_points":
                src_obj = {"data": src_obj}
            if not isinstance(src_obj, dict) and isinstance(parsed_body, dict) and not root_path:
                src_obj = parsed_body
            raw_items = [src_obj] if isinstance(src_obj, dict) else []
            source_total: int | None = None if cid == "driver.track_points" else len(raw_items)
        else:
            rpath = ".".join(call.get("rows_path") or [])
            arr = extract_dot_path(parsed_body, rpath) if rpath else parsed_body
            raw_items = [x for x in arr if isinstance(x, dict)] if isinstance(arr, list) else []
            if bspec is not None and (bspec.get("no_source_total") or cid == "passenger.orders.list"):
                source_total = None
            else:
                tot_raw = (
                    parsed_body.get("total_count")
                    if isinstance(parsed_body, dict) and "total_count" in parsed_body
                    else (
                        extract_dot_path(parsed_body, "data.total")
                        if isinstance(parsed_body, dict)
                        else None
                    )
                )
                if tot_raw is not None and not isinstance(tot_raw, bool):
                    try:
                        source_total = int(tot_raw)
                        if cid != "passenger.orders.list":
                            is_paged = True
                    except (ValueError, TypeError):
                        source_total = len(raw_items)
                else:
                    source_total = len(raw_items)

        out_rows: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        id_field = str(call.get("row_id_field") or "id")
        keep_all_for_order_list = cid == "passenger.orders.list"
        use_row_id_digits = bool(bspec and bspec.get("row_id_digits"))
        use_subject_key = bool(bspec and bspec.get("subject_key"))
        subject_ref_self = encode_ref(subject_digits, "p")

        orig_root_obj: Mapping[str, Any] | None = None
        if shape == "object" and isinstance(orig_parsed_body, Mapping):
            root_p0 = ".".join(call.get("root") or [])
            cand_orig = extract_dot_path(orig_parsed_body, root_p0) if root_p0 else orig_parsed_body
            if isinstance(cand_orig, Mapping):
                orig_root_obj = cand_orig

        for idx, item in enumerate(raw_items):
            if cid == "driver.track_points" and anchor_ref and anchor_ref.startswith("o-"):
                iref = anchor_ref
            elif use_subject_key and subject_ref_self:
                iref = subject_ref_self
            else:
                raw_id = (
                    item.get("ref")
                    or item.get(id_field)
                    or item.get("order_id")
                    or item.get("couponid")
                    or item.get("worksheet_id")
                    or item.get("estimate_id")
                    or item.get("application_id")
                    or item.get("_raw_application_id")
                    or item.get("applicationId")
                    or item.get("case_id")
                    or item.get("driver_id")
                    or anchor_ref
                    or str(idx + 1)
                )
                if isinstance(raw_id, str) and re.fullmatch(r"[a-z]-([a-j]{1,32}|x[A-Za-z0-9_]{1,64})", raw_id):
                    iref = raw_id
                else:
                    enc_cand: str | None = None
                    if use_row_id_digits and raw_id is not None:
                        digits_only = re.sub(r"[^0-9]", "", str(raw_id))
                        if digits_only:
                            enc_cand = encode_ref(digits_only, pfx)
                    if enc_cand is None and raw_id is not None:
                        enc_cand = encode_ref(raw_id, pfx)
                    if enc_cand is None and raw_id is not None:
                        # Strip hyphens / punctuation (e.g. "2026-10", UUIDs) before encode_ref so distinct rows never collide
                        digits_clean = re.sub(r"[^0-9]", "", str(raw_id))
                        alnum_clean = re.sub(r"[^a-z0-9]", "", str(raw_id).lower())
                        if alnum_clean and alnum_clean.isdigit():
                            enc_cand = encode_ref(alnum_clean, pfx)
                        elif alnum_clean:
                            enc_cand = encode_ref(alnum_clean[:63], pfx)
                            if enc_cand is None and digits_clean:
                                enc_cand = encode_ref(digits_clean[:31], pfx)
                            if enc_cand is None:
                                short_h = hashlib.sha1(str(raw_id).encode("utf-8")).hexdigest()[:16]
                                enc_cand = f"{pfx}-x{short_h}"
                    iref = enc_cand or anchor_ref or f"{pfx}-x{idx + 1}"

            owner_check = (
                "OWNED_BY_SUBJECT"
                if (row_def.get("subject_entity") == "PASSENGER" or cid == "driver.track_points")
                else "UNKNOWN"
            )
            row_pid = item.get("passenger_id") if isinstance(item, dict) else None
            if row_pid is None and isinstance(item.get("raw"), dict):
                row_pid = item["raw"].get("passenger_id")
            if row_pid is not None and str(row_pid).strip() and decode_ref(str(row_pid), "p") is None:
                if str(row_pid).strip() != subject_digits:
                    owner_check = "NOT_OWNED"
                    conflicts.append(
                        {
                            "kind": "OWNER_MISMATCH",
                            "node_id": f"{plan_entity}:{iref}",
                            "note": "按本人读的列表里出现不属本人的行；内容不出",
                        }
                    )
            if owner_check == "NOT_OWNED":
                out_rows.append(
                    {
                        "id_ref": iref,
                        "label": "（不属本人，内容不出）",
                        "status": None,
                        "after_cutoff": None,
                        "owner_check": "NOT_OWNED",
                        "keys": {},
                    }
                )
                continue

            facts: dict[str, Any] = {}
            cut_fields: list[str] = []
            for inf in info_defs:
                if not isinstance(inf, dict) or not inf.get("info_id"):
                    continue
                iid = str(inf["info_id"])
                if requested_infos is not None and not keep_all_for_order_list and iid not in requested_infos:
                    continue
                fld = str(inf.get("field") or "").strip()
                norm_fld = fld
                if shape == "object" and call.get("root"):
                    rpfx = ".".join(call["root"]) + "."
                    if norm_fld.startswith(rpfx):
                        norm_fld = norm_fld[len(rpfx) :]
                elif shape == "rows" and call.get("rows_path"):
                    rpfx = ".".join(call["rows_path"]) + "."
                    if norm_fld.startswith(rpfx):
                        norm_fld = norm_fld[len(rpfx) :]

                v = _extract_dot_path_raw(item, norm_fld) if norm_fld else _MISSING
                if v is _MISSING and norm_fld.startswith("raw."):
                    v = _extract_dot_path_raw(item, norm_fld[4:])
                if v is _MISSING and fld and fld != norm_fld and isinstance(parsed_body, Mapping):
                    v = _extract_dot_path_raw(parsed_body, fld)
                if v is _MISSING and fld == "errno" and shape == "object":
                    v = 0

                # Execute explicit parameterized operator steps (dicts) + PII tail masking
                decl_ops = op_map.get(iid)
                if isinstance(decl_ops, list):
                    exec_ops = [
                        s
                        for s in decl_ops
                        if isinstance(s, dict) or s == "pii_mask_tail"
                    ]
                    if exec_ops and v is not _MISSING:
                        v = apply_pure_operator_chain(
                            v,
                            exec_ops,
                            row_obj=item,
                            all_rows=raw_items,
                            city_dict=self.city_dict,
                            cutoff_ms=cutoff_ms,
                        )

                if v is _MISSING:
                    continue
                if (
                    iid != "track.points"
                    and isinstance(v, list)
                    and all(x is None or isinstance(x, (bool, int, float, str)) for x in v)
                ):
                    if len(v) > MAX_FACT_LIST_ITEMS:
                        cut_fields.append(iid)
                v_clean = _sanitize_raw_fact_value(v, allow_complex=True, field_key=iid)
                if v_clean is _MISSING:
                    continue
                if iid == "coupon.order_id":
                    so = "" if v_clean is None else str(v_clean).strip()
                    v_clean = "" if (not so or so == "0") else (encode_ref(so, "o") or so)
                elif inf.get("type") == "string" and isinstance(v_clean, (int, float)) and not isinstance(v_clean, bool):
                    v_clean = str(v_clean)
                facts[iid] = v_clean

            # Compute meaningful instance-level row.label matching locate_query.js
            row_label: str | None = None
            if bspec is not None and bspec.get("label_templates"):
                row_label = _render_label_templates(bspec["label_templates"], item, facts)
            if not row_label and isinstance(item, Mapping):
                for lbl_k in (
                    "product_name",
                    "product",
                    "card_name",
                    "xid_activity_name",
                    "activity_name",
                    "name",
                    "batch_name",
                    "goods_name",
                    "transaction_name",
                    "title",
                ):
                    cand_lbl = _short_scalar_text(item.get(lbl_k), 60)
                    if cand_lbl:
                        row_label = cand_lbl
                        break
            if not row_label:
                row_label = str(row_def.get("name") or cid)

            # Row status & status_text aligned with locate_query.js
            row_status: Any = None
            row_status_text: str | None = None
            if isinstance(item, Mapping):
                if bspec is not None and bspec.get("status_none"):
                    row_status = None
                    st_txt_fld = bspec.get("status_text_field")
                    if st_txt_fld:
                        row_status_text = _short_scalar_text(extract_dot_path(item, str(st_txt_fld)), 60)
                else:
                    st_fld = str(bspec.get("status_field")) if (bspec and bspec.get("status_field")) else "status"
                    raw_st = extract_dot_path(item, st_fld)
                    st_txt = _short_scalar_text(raw_st, 40)
                    if st_txt is not None:
                        row_status = int(st_txt) if re.fullmatch(r"-?[0-9]{1,9}", st_txt) else st_txt

            # Row times & boolean after_cutoff aligned with locate_query.js
            row_times: dict[str, str] = {}
            event_ms: int | None = None
            if isinstance(item, Mapping):
                if bspec is not None and bspec.get("times"):
                    ev_name = bspec.get("event_time")
                    for t_name, t_fld in bspec["times"]:
                        wt = _wall_time_ms(extract_dot_path(item, t_fld))
                        if wt is not None:
                            row_times[t_name] = wt[0]
                            if t_name == ev_name:
                                event_ms = wt[1]
                else:
                    for cand_tk, out_tk in (
                        ("moments.created", "created"),
                        ("new_time", "created"),
                        ("create_time", "created"),
                        ("bind_time", "bind_time"),
                        ("apply_time", "created"),
                        ("clean_apply_time", "created"),
                        ("bubble_time_s", "bubble"),
                    ):
                        wt = _wall_time_ms(extract_dot_path(item, cand_tk))
                        if wt is not None and out_tk not in row_times:
                            row_times[out_tk] = wt[0]
                            if event_ms is None:
                                event_ms = wt[1]
            if event_ms is None and cid == "passenger.orders.list" and facts.get("order.new_time"):
                wt_fb = _wall_time_ms(facts.get("order.new_time"))
                if wt_fb is not None:
                    row_times.setdefault("created", wt_fb[0])
                    event_ms = wt_fb[1]
            after_cutoff_val: bool | None = (event_ms > cutoff_ms) if (event_ms is not None and cutoff_ms > 0) else None

            # Row foreign-key links (`keys`) for R02 (coupon->order), R09 (worksheet->order), R04 (bill->order), track->order
            row_keys: dict[str, str] = {}
            if isinstance(item, Mapping):
                if bspec is not None and bspec.get("keys"):
                    for k_ent, k_fld in bspec["keys"]:
                        k_val = extract_dot_path(item, k_fld)
                        if k_val in (None, "", "0", 0) and k_ent == "order":
                            k_val = facts.get("coupon.orderid") or facts.get("coupon.order_id") or item.get("order_id")
                        k_pfx = TARGET_PREFIXES.get(k_ent, "x")
                        if isinstance(k_val, str) and k_val.startswith(f"{k_pfx}-") and decode_ref(k_val, k_pfx):
                            row_keys[k_ent] = k_val
                        else:
                            k_enc = encode_ref(k_val, k_pfx)
                            if k_enc:
                                row_keys[k_ent] = k_enc
                elif cid in ("coupon.detail",):
                    oid_c = item.get("orderid") or item.get("order_id") or facts.get("coupon.order_id")
                    if isinstance(oid_c, str) and oid_c.startswith("o-") and decode_ref(oid_c, "o"):
                        row_keys["order"] = oid_c
                    else:
                        o_enc = encode_ref(oid_c, "o")
                        if o_enc:
                            row_keys["order"] = o_enc
                if (
                    bspec is not None
                    and (bspec.get("self_order_key") or (bspec.get("self_order_key_fallback") and "order" not in row_keys))
                    and anchor_ref
                    and anchor_ref.startswith("o-")
                ):
                    row_keys["order"] = anchor_ref

            row_entry: dict[str, Any] = {
                "id_ref": iref,
                "label": row_label,
                "status": row_status,
                "after_cutoff": after_cutoff_val,
                "owner_check": owner_check,
                "keys": row_keys,
            }
            if row_status_text is not None:
                row_entry["status_text"] = row_status_text
            if row_times:
                row_entry["times"] = row_times
            if bspec is not None and bspec.get("exists_field") and isinstance(item, Mapping):
                ex_fld = str(bspec["exists_field"])
                chk_src = orig_root_obj if orig_root_obj is not None else item
                ex_obj = chk_src.get(ex_fld)
                row_entry["exists"] = isinstance(ex_obj, Mapping) and len(ex_obj) > 0
            if cid == "driver.track_points" and isinstance(item, Mapping):
                row_entry["points"] = deepcopy(item.get("_points") if isinstance(item.get("_points"), Mapping) else {})
                row_entry["track"] = deepcopy(item.get("_track") if isinstance(item.get("_track"), Mapping) else {})
                row_entry["track_partial"] = bool(item.get("_track_partial"))
            if facts:
                row_entry["facts"] = facts
            if cut_fields:
                row_entry["facts_cut"] = cut_fields
            if isinstance(item, dict):
                if item.get("batchid") or item.get("batch_id"):
                    row_entry["_batch_id"] = str(item.get("batchid") or item.get("batch_id"))
                if item.get("xid") or item.get("act_id"):
                    row_entry["_xid"] = str(item.get("xid") or item.get("act_id"))
                if cid == "passenger.orders.list":
                    raw_ord_copy = deepcopy(item.get("raw") if isinstance(item.get("raw"), dict) else item)
                    if isinstance(item.get("_track_ctx"), dict):
                        raw_ord_copy["_track_ctx"] = deepcopy(item["_track_ctx"])
                    if isinstance(item.get("moments"), dict):
                        raw_ord_copy["moments"] = deepcopy(item["moments"])
                    row_entry["_raw_order"] = raw_ord_copy
                    row_entry["_order_ctx"] = deepcopy(
                        item["_track_ctx"] if isinstance(item.get("_track_ctx"), dict) else raw_ord_copy
                    )
                    if isinstance(item.get("data"), dict):
                        row_entry["_derived_data"] = deepcopy(item["data"])
            out_rows.append(row_entry)

        # Enforce ROWS_PER_SECTION_MAX = 500 (never dropping the anchor row if present beyond index 499)
        truncated = False
        if len(out_rows) > ROWS_PER_SECTION_MAX:
            truncated = True
            kept = out_rows[:ROWS_PER_SECTION_MAX]
            if anchor_ref and not any(r.get("id_ref") == anchor_ref for r in kept):
                 tail_hit = next((r for r in out_rows[ROWS_PER_SECTION_MAX:] if r.get("id_ref") == anchor_ref), None)
                 if tail_hit is not None:
                     kept[-1] = tail_hit
            out_rows = kept

        provider_cap = int(bspec["provider_cap"]) if (bspec and bspec.get("provider_cap")) else None
        provider_capped = bool(provider_cap is not None and len(raw_items) >= provider_cap)
        track_incomplete = bool(
            cid == "driver.track_points"
            and any(isinstance(r, Mapping) and r.get("track_partial") is True for r in out_rows)
        )
        complete = (
            bool(all_pages_ok)
            and not truncated
            and not provider_capped
            and not track_incomplete
            and (source_total <= len(out_rows) if (source_total is not None and is_paged) else True)
        )

        fk_scan_items = list(raw_items)
        if orig_parsed_body is not None and orig_parsed_body is not parsed_body:
            if shape == "object":
                root_p = ".".join(call.get("root") or [])
                orig_obj = extract_dot_path(orig_parsed_body, root_p) if root_p else orig_parsed_body
                if isinstance(orig_obj, dict):
                    fk_scan_items.append(orig_obj)
            else:
                rpath_p = ".".join(call.get("rows_path") or [])
                orig_arr = extract_dot_path(orig_parsed_body, rpath_p) if rpath_p else orig_parsed_body
                if isinstance(orig_arr, list):
                    fk_scan_items.extend(x for x in orig_arr if isinstance(x, dict))

        derived_fks = _builtin_extract_foreign_keys(cid, out_rows, fk_scan_items)
        _, ext_fk_fn, _ = _load_normalizers_v2()
        if ext_fk_fn is not None:
            try:
                ext_fks = ext_fk_fn(cid, out_rows, fk_scan_items)
                if isinstance(ext_fks, Mapping):
                    for kt, vals in ext_fks.items():
                        if isinstance(vals, list) and vals:
                            merged_l = list(derived_fks.get(kt, []))
                            for val0 in vals:
                                s0 = str(val0).strip()
                                if s0 and s0 not in merged_l:
                                    merged_l.append(s0)
                            if merged_l:
                                derived_fks[kt] = merged_l
            except Exception:  # noqa: BLE001
                pass

        return out_rows, source_total, complete, conflicts, derived_fks

    @staticmethod
    def _strip_internal_fields(section: dict[str, Any]) -> dict[str, Any]:
        out = {k: v for k, v in section.items() if not k.startswith("_")}
        if isinstance(out.get("rows"), list):
            out["rows"] = [
                {rk: rv for rk, rv in r0.items() if not rk.startswith("_")}
                if isinstance(r0, dict)
                else r0
                for r0 in out["rows"]
            ]
        return out

    async def execute(
        self,
        request: dict[str, Any],
        transport: AsyncTransport,
        *,
        now_ms: int | None = None,
        storage_scope: str | None = None,
    ) -> dict[str, Any]:
        """Execute a `locate-query-request/v2` request over the 4-edge Capability DAG."""
        t_start = int(time.time() * 1000) if now_ms is None else int(now_ms)
        t_perf0 = time.perf_counter()
        eff_storage_scope = str(storage_scope or self.storage_scope or "default")

        if isinstance(request, dict) and request.get("schema") == REQUEST_SCHEMA_V1:
            return self._rejected_envelope(request, "REQUEST_V1_RETIRED", t_start)
        if not isinstance(request, dict) or request.get("schema") != REQUEST_SCHEMA_V2:
            return self._rejected_envelope(request, "REQUEST_SCHEMA", t_start)

        reader = str(request.get("reader") or "LOCATE")
        if reader not in ("LOCATE", "SOLUTION"):
            return self._rejected_envelope(request, "READER_INVALID", t_start)

        subj_obj = request.get("subject") if isinstance(request.get("subject"), dict) else {}
        raw_pid = decode_ref(subj_obj.get("fetch_key_ref"), "p")
        if not raw_pid or not raw_pid.isdigit():
            return self._rejected_envelope(request, "SUBJECT_REF_INVALID", t_start)
        pid_int = int(raw_pid)
        if PASSPORT_BIT < pid_int < (PASSPORT_BIT * 2):
            raw_pid = str(pid_int - PASSPORT_BIT)
        subject_ref = encode_ref(raw_pid, "p") or ""
        cutoff_at = str(request.get("cutoff_at") or "").strip()
        if not cutoff_at:
            return self._rejected_envelope(request, "CUTOFF_MISSING", t_start)
        cutoff_ms = _parse_cutoff_ms(cutoff_at, t_start)

        read_when = request.get("read_when")
        if read_when is not None:
            if request.get("capabilities") is not None or read_when not in ("OPEN", "CONFIRMED", "ON_USE"):
                return self._rejected_envelope(request, "READ_WHEN_INVALID", t_start)
            asked = [
                cid
                for cid, r in self.caps.items()
                if (r.get("service") or {}).get("read_when") == read_when
                and (
                    not isinstance((r.get("service") or {}).get("readers"), list)
                    or reader in (r.get("service") or {}).get("readers", [])
                )
            ]
        else:
            raw_caps = request.get("capabilities")
            if not isinstance(raw_caps, list) or not raw_caps:
                return self._rejected_envelope(request, "CAPABILITIES_INVALID", t_start)
            asked = [str(c["capability_id"] if isinstance(c, dict) else c) for c in raw_caps]

        if any(cid not in self.caps for cid in asked):
            return self._rejected_envelope(request, "CAPABILITY_UNKNOWN", t_start)
        if len(set(asked)) != len(asked):
            return self._rejected_envelope(request, "CAPABILITY_DUPLICATE", t_start)

        effective_params_raw = (
            request.get("query_params")
            if isinstance(request.get("query_params"), Mapping)
            else request.get("params")
        )
        effective_params: dict[str, Any] = (
            dict(effective_params_raw) if isinstance(effective_params_raw, Mapping) else {}
        )

        req_infos_raw = (
            request.get("requested_infos")
            if request.get("requested_infos") is not None
            else effective_params.get("requested_infos")
        )
        requested_infos: set[str] | None = None
        if req_infos_raw is not None:
            if not isinstance(req_infos_raw, list) or any(
                not isinstance(x, str) or not x.strip() for x in req_infos_raw
            ):
                return self._rejected_envelope(request, "REQUESTED_INFOS_INVALID", t_start)
            requested_infos = {x.strip() for x in req_infos_raw}

        # Parse all 12 anchor & target entity types (`anchor.status` strictly in FOUND | NOT_OWNED | UNKNOWN)
        anchor_in = request.get("anchor") if isinstance(request.get("anchor"), dict) else None
        anchor_type: str | None = None
        anchor_ref: str | None = None
        anchor_out: dict[str, Any] | None = None
        targets: dict[str, str] = {}
        if anchor_in:
            atype = str(anchor_in.get("entity_type") or "")
            pfx = TARGET_PREFIXES.get(atype)
            dec = decode_ref(anchor_in.get("id_ref"), pfx) if pfx else None
            if not dec or not pfx:
                return self._rejected_envelope(request, "ANCHOR_REF_INVALID", t_start)
            anchor_type = atype
            anchor_ref = encode_ref(dec, pfx)
            assert anchor_ref is not None
            targets[atype] = anchor_ref
            anchor_out = {
                "node_id": f"{atype}:{anchor_ref}",
                "status": "UNKNOWN",
            }
        raw_targets = request.get("targets")
        if isinstance(raw_targets, dict):
            for tk, tv in raw_targets.items():
                pfx = TARGET_PREFIXES.get(tk)
                dec = decode_ref(tv, pfx) if pfx else None
                if not dec or not pfx:
                    return self._rejected_envelope(request, "TARGET_REF_INVALID", t_start)
                targets[tk] = encode_ref(dec, pfx) or ""

        anchor_snapshot = request.get("anchor_snapshot") if isinstance(request.get("anchor_snapshot"), dict) else None
        has_verified_order_snapshot = bool(
            anchor_snapshot
            and anchor_snapshot.get("entity_type") == "order"
            and anchor_snapshot.get("id_ref") == targets.get("order")
            and anchor_snapshot.get("owner_check") == "OWNED_BY_SUBJECT"
        )

        if anchor_type == "order" and "passenger.orders.list" not in asked and not has_verified_order_snapshot:
            return self._rejected_envelope(request, "ANCHOR_LIST_NOT_REQUESTED", t_start)

        targets_raw: dict[str, str] = {
            tk: dec for tk, tv in targets.items() for dec in (decode_ref(tv),) if dec
        }
        query_params: dict[str, Any] = {
            k: v for k, v in effective_params.items() if k != "requested_infos"
        }

        # 1) COVERS pruning: identify capabilities covered by a superset capability also in `asked`
        covered_by_superset: dict[str, str] = {}
        asked_set = set(asked)
        for sup_cid in asked:
            if not self._is_connected_for(self.caps[sup_cid], reader):
                continue
            for cov in self._edges_of(sup_cid).get("covers") or []:
                sub_cid = (
                    (cov.get("target_capability") or cov.get("capability_id") or cov.get("target"))
                    if isinstance(cov, dict)
                    else str(cov)
                )
                if not sub_cid or sub_cid not in asked_set or sub_cid == sup_cid:
                    continue
                sup_infos = {
                    str(i["info_id"])
                    for i in (self.caps[sup_cid].get("info_defs") or self.caps[sup_cid].get("infos") or [])
                    if isinstance(i, dict) and i.get("info_id")
                }
                if isinstance(cov, dict) and isinstance(cov.get("covered_infos"), list):
                    sup_infos |= {str(x) for x in cov["covered_infos"] if x}
                sub_infos = {
                    str(i["info_id"])
                    for i in (self.caps[sub_cid].get("info_defs") or self.caps[sub_cid].get("infos") or [])
                    if isinstance(i, dict) and i.get("info_id")
                }
                eff_sub = (sub_infos & requested_infos) if requested_infos is not None else sub_infos
                if eff_sub and eff_sub <= sup_infos:
                    covered_by_superset[sub_cid] = sup_cid

        sections: dict[str, dict[str, Any]] = {}
        gaps: list[dict[str, Any]] = []
        conflicts: list[dict[str, Any]] = []
        reads_counter = 0
        tasks: dict[str, asyncio.Task[dict[str, Any]]] = {}
        preprocess_fn, _, project_derived_fn = _load_normalizers_v2()

        def _append_gap(g: dict[str, Any]) -> None:
            if g not in gaps:
                gaps.append(g)

        def _append_conflict(c_entry: dict[str, Any]) -> None:
            if c_entry not in conflicts:
                conflicts.append(c_entry)

        async def _call_single(
            cid: str, eff_anchor_ref: str, extra_params: dict[str, Any] | None = None
        ) -> dict[str, Any]:
            nonlocal reads_counter
            row = self.caps[cid]
            fl = (row.get("service") or {}).get("failure") or {}
            src_cid, src_via, _ = self._source_meta_for_row(row)
            base = {
                "entity": row.get("entity"),
                "kind": row.get("kind"),
                "name": row.get("name"),
            }
            if not self._is_connected_for(row, reader):
                return {**base, "state": "NOT_CONNECTED", "reason": "NOT_CONNECTED", "rows": []}

            snap_key = self._snapshot_key(
                cid,
                subject_ref,
                cutoff_at,
                eff_anchor_ref,
                storage_scope=eff_storage_scope,
                targets=targets,
                query_params=query_params,
                extra_params=extra_params,
            )

            async def _network_fetch() -> dict[str, Any]:
                nonlocal reads_counter
                reads_counter += 1
                read_id = f"r{reads_counter}"
                sent_ms = int(t_start + (time.perf_counter() - t_perf0) * 1000)
                eff_anchor_id = decode_ref(eff_anchor_ref) if eff_anchor_ref else None
                eff_targets_raw = dict(targets_raw)
                eff_targets = dict(targets)
                if extra_params and isinstance(extra_params.get("derived_targets_raw"), Mapping):
                    for dtk, dtv in extra_params["derived_targets_raw"].items():
                        if dtv and dtk not in eff_targets_raw:
                            eff_targets_raw[str(dtk)] = str(dtv)
                            tpfx = TARGET_PREFIXES.get(str(dtk))
                            if tpfx and str(dtk) not in eff_targets:
                                enc_t = encode_ref(str(dtv), tpfx)
                                if enc_t:
                                    eff_targets[str(dtk)] = enc_t

                order_row_ctx = None
                if extra_params:
                    order_row_ctx = (
                        extra_params.get("order_row")
                        if isinstance(extra_params.get("order_row"), Mapping)
                        else (
                            extra_params.get("order_ctx")
                            if isinstance(extra_params.get("order_ctx"), Mapping)
                            else None
                        )
                    )

                req_spec: dict[str, Any] = {
                    "capability_id": cid,
                    "subject_digits": raw_pid,
                    "account_uid": str(int(raw_pid) + PASSPORT_BIT),
                    "subject_ref": subject_ref,
                    "anchor_ref": eff_anchor_ref or None,
                    "anchor_id": eff_anchor_id,
                    "targets": eff_targets,
                    "targets_raw": eff_targets_raw,
                    "query_params": dict(query_params),
                    "cutoff_at": cutoff_at,
                    "cutoff_ms": cutoff_ms,
                    "extra": extra_params or {},
                }
                if order_row_ctx is not None:
                    req_spec["order_row"] = order_row_ctx

                t_sec = self._timeout_s(cid)
                try:
                    http_status, body = await asyncio.wait_for(transport(cid, req_spec), timeout=t_sec)
                except asyncio.TimeoutError:
                    return self._failed_section(row, read_id, sent_ms, "TIMEOUT", "TIMEOUT", fl)
                except Exception as exc:  # noqa: BLE001
                    return self._failed_section(
                        row, read_id, sent_ms, "FAILED", f"HTTP_ERROR:{type(exc).__name__}", fl
                    )

                if http_status != 200:
                    err_reason = f"HTTP_{http_status}"
                    if http_status == 499 and isinstance(body, Mapping) and body.get("errmsg"):
                        err_reason = str(body["errmsg"])[:64]
                    return self._failed_section(
                        row, read_id, sent_ms, "FAILED", err_reason, fl, http_status=http_status
                    )

                try:
                    parsed = json.loads(body) if isinstance(body, str) else body
                except ValueError:
                    return self._failed_section(row, read_id, sent_ms, "FAILED", "BAD_JSON_RESPONSE", fl)

                orig_parsed = parsed
                call = (row.get("service") or {}).get("call") or {}
                if preprocess_fn is not None:
                    ord_norm_ctx = (
                        extra_params.get("order_ctx")
                        if (extra_params and isinstance(extra_params.get("order_ctx"), Mapping))
                        else order_row_ctx
                    )
                    is_ok, fail_reason, parsed = preprocess_fn(
                        row,
                        parsed,
                        subject_digits=raw_pid,
                        anchor_id=eff_anchor_id,
                        targets_raw=eff_targets_raw,
                        cutoff_ms=cutoff_ms,
                        city_dict=self.city_dict,
                        order_ctx=ord_norm_ctx,
                    )
                    if not is_ok:
                        return self._failed_section(
                            row, read_id, sent_ms, "FAILED", fail_reason or "UPSTREAM_ERRNO", fl
                        )
                else:
                    # Built-in dual-shape fallback when normalizers_v2 is not loaded
                    if (
                        call.get("auth") == "ORDER_GATEWAY"
                        and isinstance(parsed, dict)
                        and "list_status" not in parsed
                        and parsed.get("errno") in (0, "0")
                    ):
                        raw_olist = (
                            ((parsed.get("data") or {}).get("orderList") or [])
                            if isinstance(parsed.get("data"), dict)
                            else []
                        )
                        parsed = {
                            "list_status": "OK",
                            "recent": [
                                {**it, "ref": encode_ref(it.get("order_id"), "o"), "raw": it}
                                for it in raw_olist
                                if isinstance(it, dict) and it.get("order_id") is not None
                            ],
                        }
                    ok_spec = call.get("ok") or {}
                    if isinstance(ok_spec, dict) and ok_spec.get("path"):
                        ok_val = extract_dot_path(parsed, ".".join(ok_spec["path"]))
                        benign_empty = bool(
                            cid == "passenger.orders.list" and ok_val in (102, "102")
                        )
                        if not benign_empty and ok_val not in (ok_spec.get("values") or [0, "0"]):
                            return self._failed_section(
                                row, read_id, sent_ms, "FAILED", f"UPSTREAM_ERRNO:{ok_val}", fl
                            )

                # ALWAYS extract full info_defs (`requested_infos=None`) BEFORE caching into SnapshotPool (`[P0-A1]`)!
                rows, stot, complete, row_conflicts, derived_fks = self._extract_section_rows(
                    row,
                    parsed,
                    raw_pid,
                    eff_anchor_ref or subject_ref,
                    None,
                    cutoff_ms,
                    orig_parsed_body=orig_parsed,
                )
                return {
                    **base,
                    "state": "READ",
                    "status": "OK",
                    "reason": None,
                    "read": {
                        "read_at": _iso_utc(sent_ms),
                        "source_total": stot,
                        "complete": complete,
                        "window_days": call.get("window_days"),
                        "timeout_ms": fl.get("timeout_ms"),
                        "valid_for_s": fl.get("valid_for_s"),
                    },
                    "source": {
                        "capability_id": src_cid,
                        "host_path": call.get("host_path"),
                        "call_ref": row.get("call_ref"),
                        "via": src_via,
                        "reads": [
                            {
                                "read_id": read_id,
                                "page": 1,
                                "status": "OK" if complete else "PARTIAL",
                                "read_at": _iso_utc(sent_ms),
                                "source_total": stot,
                                "rows": len(rows),
                                "complete": complete,
                                "reason": None,
                            }
                        ],
                    },
                    "rows": rows,
                    "_derived_fks": derived_fks,
                    "_row_conflicts": row_conflicts,
                }

            sec, from_cache = await self.pool.get_or_fetch(snap_key, self._ttl_s(cid), _network_fetch)
            for rc_entry in sec.get("_row_conflicts") or []:
                if isinstance(rc_entry, dict):
                    _append_conflict(deepcopy(rc_entry))
            sec = self._project_section_requested_infos(cid, sec, requested_infos)
            if from_cache and isinstance(sec.get("read"), dict):
                sec["read"]["cache_hit"] = True

            # FALLBACK_TO automatic degradation on transient TIMEOUT or HTTP_5xx!
            if sec.get("state") == "READ" and sec.get("status") in ("TIMEOUT", "FAILED"):
                reason_s = str(sec.get("reason") or "")
                is_transient = (
                    sec.get("status") == "TIMEOUT"
                    or reason_s.startswith("HTTP_5")
                    or "HTTP_ERROR" in reason_s
                )
                raw_fb = self._edges_of(cid).get("fallback_to")
                fb_targets = (
                    [raw_fb]
                    if isinstance(raw_fb, (dict, str))
                    else (raw_fb if isinstance(raw_fb, list) else [])
                )
                if is_transient and fb_targets:
                    first_fb = fb_targets[0]
                    fb_cid = (
                        (first_fb.get("capability_id") or first_fb.get("target_capability") or first_fb.get("target"))
                        if isinstance(first_fb, dict)
                        else str(first_fb)
                    )
                    if fb_cid in self.caps and self._is_connected_for(self.caps[fb_cid], reader):
                        fb_sec = await _ensure_task(fb_cid)
                        if fb_sec.get("state") == "READ" and fb_sec.get("status") == "OK":
                            fb_rows = [
                                r0
                                for r0 in (fb_sec.get("rows") or [])
                                if not eff_anchor_ref or r0.get("id_ref") == eff_anchor_ref
                            ]
                            proj_sec = deepcopy(fb_sec)
                            proj_sec.update(base)
                            proj_sec["rows"] = fb_rows
                            proj_sec["degraded_from"] = {
                                "primary": cid,
                                "reason": reason_s,
                                "fallback": fb_cid,
                            }
                            return proj_sec
            return sec

        async def _derive_fk_from_edges(
            edges: list[dict[str, Any]], want_key_type: str
        ) -> tuple[str | None, dict[str, Any] | None]:
            """Resolve a foreign key raw ID (and parent section) from upstream `DERIVES_FROM` parents."""
            for d_edge in edges:
                if not isinstance(d_edge, dict):
                    continue
                edge_kt = str(d_edge.get("key_type") or "")
                if edge_kt and edge_kt != want_key_type:
                    continue
                parent_cid = str(
                    d_edge.get("from_capability") or d_edge.get("target") or d_edge.get("from") or ""
                )
                if not parent_cid or parent_cid not in self.caps:
                    continue
                if parent_cid not in asked_set and not (
                    parent_cid == "coupon.detail" and targets.get("coupon")
                ):
                    continue
                p_sec = await _ensure_task(parent_cid)
                if p_sec.get("state") != "READ" or p_sec.get("status") != "OK":
                    continue
                # Prefer matching anchor order row when deriving driver_id / city_id from passenger.orders.list
                if parent_cid == "passenger.orders.list" and targets.get("order"):
                    matched_ord = next(
                        (
                            r0
                            for r0 in (p_sec.get("rows") or [])
                            if isinstance(r0, dict)
                            and r0.get("id_ref") == targets["order"]
                            and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                        ),
                        None,
                    )
                    if matched_ord and isinstance(matched_ord.get("_raw_order"), dict):
                        ro = matched_ord["_raw_order"]
                        if want_key_type == "driver_id":
                            dv = ro.get("driver_id") or ro.get("driverId") or ro.get("did")
                            if dv and str(dv).strip() not in ("", "0"):
                                return str(dv).strip(), p_sec
                        elif want_key_type == "city_id":
                            cv = ro.get("area") or ro.get("city_id") or ro.get("district")
                            if cv and str(cv).strip() not in ("", "0"):
                                return str(cv).strip(), p_sec
                p_fks = p_sec.get("_derived_fks") if isinstance(p_sec.get("_derived_fks"), Mapping) else {}
                vals = p_fks.get(want_key_type)
                if isinstance(vals, list) and vals:
                    return str(vals[0]), p_sec
            return None, None

        async def _run_capability_node(cid: str) -> dict[str, Any]:
            row = self.caps[cid]
            base = {"entity": row.get("entity"), "kind": row.get("kind"), "name": row.get("name")}
            if not self._is_connected_for(row, reader):
                return {**base, "state": "NOT_CONNECTED", "reason": "NOT_CONNECTED", "rows": []}

            # 1) COVERS superset reuse (single-index lookup, zero KeyError!)
            if cid in covered_by_superset:
                sup_cid = covered_by_superset[cid]
                sup_sec = await _ensure_task(sup_cid)
                if sup_sec.get("state") == "READ" and sup_sec.get("status") == "OK":
                    sub_info_ids = {
                        str(i["info_id"])
                        for i in (row.get("info_defs") or row.get("infos") or [])
                        if isinstance(i, dict) and i.get("info_id")
                    }
                    if requested_infos is not None:
                        sub_info_ids &= requested_infos
                    t_key0 = SUBJECT_ENTITY_TO_TARGET_KEY.get(str(row.get("subject_entity") or "").upper(), "")
                    t_ref = targets.get(t_key0) or anchor_ref
                    matched_rows = []
                    for sr in sup_sec.get("rows") or []:
                        if t_ref and sr.get("id_ref") != t_ref and row.get("kind") != "LIST":
                            continue
                        rcopy = deepcopy(sr)
                        if isinstance(rcopy.get("facts"), dict) and sub_info_ids:
                            rcopy["facts"] = {k: v for k, v in rcopy["facts"].items() if k in sub_info_ids}
                        matched_rows.append(rcopy)
                    proj = deepcopy(sup_sec)
                    proj.update(base)
                    proj["rows"] = matched_rows
                    proj["covered_by"] = sup_cid
                    return proj

            subj_ent = str(row.get("subject_entity") or "PASSENGER").upper()
            derives = list(self._edges_of(cid).get("derives_from") or [])

            # 2) Order-anchored capabilities (`ORDER` + `payment.flow`): fail-closed `OWNED_BY_SUBJECT` check!
            if (subj_ent == "ORDER" or cid == "payment.flow") and cid != "passenger.orders.list":
                ord_ref = targets.get("order") or (anchor_ref if anchor_type == "order" else None)
                if not ord_ref:
                    return {**base, "state": "NOT_READ", "reason": "NEEDS_ORDER_ANCHOR", "rows": []}
                call = (row.get("service") or {}).get("call") or {}
                rq = call.get("request") if isinstance(call.get("request"), dict) else {}
                builder = rq.get("builder")

                if call.get("auth") == "DERIVED_ORDER_ANCHOR":
                    if has_verified_order_snapshot and "passenger.orders.list" not in asked_set:
                        snap_row = {
                            "id_ref": ord_ref,
                            "label": str(row.get("name") or cid),
                            "status": anchor_snapshot.get("status") if anchor_snapshot else None,
                            "after_cutoff": None,
                            "owner_check": "OWNED_BY_SUBJECT",
                            "keys": {},
                            "facts": deepcopy(anchor_snapshot.get("facts") or {}) if anchor_snapshot else {},
                        }
                        return {
                            **base,
                            "state": "READ",
                            "status": "OK",
                            "reason": None,
                            "read": {"read_at": _iso_utc(t_start), "source_total": 1, "complete": True},
                            "source": {
                                "capability_id": cid,
                                "host_path": call.get("host_path"),
                                "call_ref": row.get("call_ref"),
                                "via": "anchor_snapshot",
                                "reads": [],
                            },
                            "rows": [snap_row],
                        }
                    olist_sec = await _ensure_task("passenger.orders.list")
                    owned_hit = next(
                        (
                            r0
                            for r0 in (olist_sec.get("rows") or [])
                            if r0.get("id_ref") == ord_ref and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                        ),
                        None,
                    )
                    if owned_hit is None:
                        return {**base, "state": "NOT_READ", "reason": "ANCHOR_NOT_OWNED", "rows": []}
                    proj_row = deepcopy(owned_hit)
                    if project_derived_fn is not None:
                        proj_facts = project_derived_fn(row, owned_hit, subject_ref, requested_infos)
                        if proj_facts:
                            proj_row["facts"] = proj_facts
                    return {
                        **base,
                        "state": "READ",
                        "status": "OK",
                        "reason": None,
                        "read": deepcopy(olist_sec.get("read")),
                        "source": {
                            "capability_id": cid,
                            "host_path": call.get("host_path"),
                            "call_ref": row.get("call_ref"),
                            "via": "passenger.orders.list",
                            "reads": [],
                        },
                        "rows": [proj_row],
                    }

                row_input_names = {
                    str(ip if isinstance(ip, str) else (ip.get("name") or ip.get("param") or ""))
                    for ip in (row.get("inputs") or [])
                }
                needs_order_row_context = (
                    (builder == "PLUTUS_ORDER_STRATEGY" and (not targets.get("city") or not targets.get("product")))
                    or (builder == "CASHIER_ES" and not targets.get("coupon_batch"))
                    or builder in ("OXYGEN_FEATURE", "ESP_INFO_QUERY")
                    or cid == "driver.track_points"
                    or (
                        bool(row_input_names & {"driver_id", "driverId"})
                        and not targets.get("driver")
                    )
                    or (
                        bool(row_input_names & {"district", "area", "area_id"})
                        and not targets.get("city")
                    )
                )
                if has_verified_order_snapshot and "passenger.orders.list" not in asked_set:
                    raw_ord = anchor_snapshot.get("raw_item") if isinstance(anchor_snapshot, dict) else None
                    snap_extra: dict[str, Any] = {}
                    if isinstance(raw_ord, dict):
                        snap_extra["order_row"] = raw_ord
                        snap_extra["order_ctx"] = raw_ord
                        snap_dtr: dict[str, str] = {}
                        s_drv = raw_ord.get("driver_id") or raw_ord.get("driverId") or raw_ord.get("did")
                        if s_drv and str(s_drv).strip() not in ("", "0"):
                            snap_dtr["driver"] = str(s_drv).strip()
                        s_city = raw_ord.get("area") or raw_ord.get("city_id") or raw_ord.get("district")
                        if s_city and str(s_city).strip() not in ("", "0"):
                            snap_dtr["city"] = str(s_city).strip()
                        s_prod = raw_ord.get("product_id") or raw_ord.get("business_id")
                        if s_prod and str(s_prod).strip() not in ("", "0"):
                            snap_dtr["product"] = str(s_prod).strip()
                        if snap_dtr:
                            snap_extra["derived_targets_raw"] = snap_dtr
                    return await _call_single(cid, ord_ref, snap_extra or None)

                if needs_order_row_context:
                    olist_sec = await _ensure_task("passenger.orders.list")
                    owned_hit = next(
                        (
                            r0
                            for r0 in (olist_sec.get("rows") or [])
                            if r0.get("id_ref") == ord_ref and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                        ),
                        None,
                    )
                    if owned_hit is None:
                        _append_gap(
                            {
                                "code": "KEY_MISSING",
                                "entity_type": str(row.get("entity") or "order").lower(),
                                "reason": "ANCHOR_NOT_FOUND_OR_NOT_OWNED",
                            }
                        )
                        return {**base, "state": "NOT_READ", "reason": "ANCHOR_NOT_OWNED", "rows": []}
                    raw_ord_obj = owned_hit.get("_raw_order") if isinstance(owned_hit.get("_raw_order"), dict) else {}
                    ord_track_ctx = (
                        owned_hit.get("_order_ctx")
                        if isinstance(owned_hit.get("_order_ctx"), dict)
                        else raw_ord_obj
                    )
                    extra_ctx: dict[str, Any] = {
                        "order_row": raw_ord_obj,
                        "order_ctx": ord_track_ctx,
                    }
                    derived_tr: dict[str, str] = {}
                    drv_from_ord = (
                        raw_ord_obj.get("driver_id")
                        or raw_ord_obj.get("driverId")
                        or raw_ord_obj.get("did")
                        or (ord_track_ctx.get("driver_id") if isinstance(ord_track_ctx, Mapping) else None)
                    )
                    if drv_from_ord and str(drv_from_ord).strip() not in ("", "0"):
                        derived_tr["driver"] = str(drv_from_ord).strip()
                    city_from_ord = raw_ord_obj.get("area") or raw_ord_obj.get("city_id") or raw_ord_obj.get("district")
                    if city_from_ord and str(city_from_ord).strip() not in ("", "0"):
                        derived_tr["city"] = str(city_from_ord).strip()
                    prod_from_ord = _resolve_plutus_product_str(
                        raw_ord_obj.get("product_id"),
                        raw_ord_obj.get("business_id") or (owned_hit.get("facts") or {}).get("order.business_id"),
                    )
                    if prod_from_ord:
                        derived_tr["product"] = prod_from_ord
                    if builder == "CASHIER_ES" and not targets.get("coupon_batch"):
                        b_raw, _ = await _derive_fk_from_edges(
                            derives + DEFAULT_SUBJECT_DERIVATIONS["COUPON_BATCH"], "coupon_batch_id"
                        )
                        if b_raw:
                            derived_tr["coupon_batch"] = b_raw
                    if derived_tr:
                        extra_ctx["derived_targets_raw"] = derived_tr
                    return await _call_single(cid, ord_ref, extra_ctx)

                # Speculative parallel dispatch alongside `passenger.orders.list`, gated fail-closed on ownership!
                olist_task = _ensure_task("passenger.orders.list")
                hop_sec, olist_sec = await asyncio.gather(_call_single(cid, ord_ref), olist_task)
                owned_hit = next(
                    (
                        r0
                        for r0 in (olist_sec.get("rows") or [])
                        if r0.get("id_ref") == ord_ref and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                    ),
                    None,
                )
                if owned_hit is None:
                    _append_gap(
                        {
                            "code": "KEY_MISSING",
                            "entity_type": str(row.get("entity") or "order").lower(),
                            "reason": "ANCHOR_NOT_FOUND_OR_NOT_OWNED",
                        }
                    )
                    return {**base, "state": "NOT_READ", "reason": "ANCHOR_NOT_OWNED", "rows": []}
                return hop_sec

            # 3) Bounded `fan_out` (`passenger.activity.events` over `passenger.activities.list`)
            sv_self = row.get("service") or {}
            row_fan_out = (
                row.get("fan_out")
                if isinstance(row.get("fan_out"), dict)
                else (sv_self.get("fan_out") if isinstance(sv_self.get("fan_out"), dict) else None)
            )
            for d_edge in derives:
                if not isinstance(d_edge, dict):
                    continue
                parent_cid = str(d_edge.get("from_capability") or d_edge.get("target") or d_edge.get("from") or "")
                fan_out = (
                    d_edge.get("fan_out")
                    if isinstance(d_edge.get("fan_out"), dict)
                    else (
                        row_fan_out
                        if d_edge.get("key_type") == "activity_id" or cid == "passenger.activity.events"
                        else None
                    )
                )
                if fan_out is None and cid == "passenger.activity.events" and parent_cid == "passenger.activities.list":
                    fan_out = {"max_items": 5}
                if isinstance(fan_out, dict) and not targets.get("activity") and parent_cid in asked_set:
                    p_sec = await _ensure_task(parent_cid)
                    max_items = max(1, min(10, int(fan_out.get("max_items") or 5)))
                    p_fks = p_sec.get("_derived_fks") if isinstance(p_sec.get("_derived_fks"), Mapping) else {}
                    xids = list(p_fks.get("activity_id") or [])[:max_items]
                    if not xids:
                        xids = [
                            str(r0.get("_xid"))
                            for r0 in (p_sec.get("rows") or [])
                            if isinstance(r0, dict) and r0.get("_xid")
                        ][:max_items]
                    if not xids:
                        return await _call_single(cid, subject_ref)
                    fan_secs = await asyncio.gather(
                        *[
                            _call_single(cid, encode_ref(x, "a") or subject_ref, {"xid": x, "derived_targets_raw": {"activity": x}})
                            for x in xids
                        ]
                    )
                    merged_rows: list[dict[str, Any]] = []
                    merged_reads: list[dict[str, Any]] = []
                    for fs in fan_secs:
                        merged_rows.extend(fs.get("rows") or [])
                        merged_reads.extend((fs.get("source") or {}).get("reads") or [])
                    first_ok = next((fs for fs in fan_secs if fs.get("status") == "OK"), fan_secs[0])
                    out_fan = deepcopy(first_ok)
                    out_fan["rows"] = merged_rows
                    if isinstance(out_fan.get("source"), dict):
                        out_fan["source"]["reads"] = merged_reads
                    return out_fan

            # 4) All 8 Direct-Target / 2-Hop Derived Entity Classes:
            #    COUPON, COUPON_BATCH, ACTIVITY, ESTIMATE, WORKSHEET, INVOICE, DRIVER, LIABILITY_CASE
            if subj_ent in (
                "COUPON",
                "COUPON_BATCH",
                "ACTIVITY",
                "ESTIMATE",
                "WORKSHEET",
                "INVOICE",
                "DRIVER",
                "LIABILITY_CASE",
            ):
                t_key = SUBJECT_ENTITY_TO_TARGET_KEY[subj_ent]
                t_pfx = TARGET_PREFIXES[t_key]
                t_ref = targets.get(t_key)
                derived_extra: dict[str, str] = {}

                if not t_ref:
                    want_kt = next(
                        (kt for kt, (tk, _) in KEYTYPE_TO_TARGET_KEY.items() if tk == t_key),
                        "",
                    )
                    cand_edges = derives + DEFAULT_SUBJECT_DERIVATIONS.get(subj_ent, [])
                    fk_raw, _ = await _derive_fk_from_edges(cand_edges, want_kt)
                    if fk_raw:
                        t_ref = encode_ref(fk_raw, t_pfx)
                        derived_extra[t_key] = fk_raw

                if not t_ref:
                    return {**base, "state": "NOT_READ", "reason": f"NEEDS_{subj_ent}_ANCHOR", "rows": []}

                # Secondary optional FK injection (e.g. `liability_case.appeal_status` also accepts `driverId`,
                # `coupon_batch.detail` also accepts `couponId`)
                if subj_ent == "LIABILITY_CASE" and "driver" not in targets_raw:
                    drv_raw, _ = await _derive_fk_from_edges(
                        DEFAULT_SUBJECT_DERIVATIONS["DRIVER"], "driver_id"
                    )
                    if drv_raw:
                        derived_extra["driver"] = drv_raw
                elif subj_ent == "COUPON_BATCH" and "coupon" not in targets_raw:
                    cpn_raw, _ = await _derive_fk_from_edges(
                        DEFAULT_SUBJECT_DERIVATIONS["COUPON"], "coupon_id"
                    )
                    if cpn_raw:
                        derived_extra["coupon"] = cpn_raw

                return await _call_single(
                    cid,
                    t_ref,
                    {"derived_targets_raw": derived_extra} if derived_extra else None,
                )

            # 5) City-derived PASSENGER / PLATFORM_RULE capabilities (`pricing.city_product_opening`, `passenger.welfare.rule_and_records`)
            if (
                cid in ("pricing.city_product_opening", "passenger.welfare.rule_and_records")
                and (
                    not targets.get("city")
                    or (cid == "pricing.city_product_opening" and not targets.get("product"))
                )
                and "passenger.orders.list" in asked_set
            ):
                city_raw, osec = await _derive_fk_from_edges(
                    derives + [{"key_type": "city_id", "from_capability": "passenger.orders.list"}],
                    "city_id",
                )
                extra_city: dict[str, Any] = {}
                derived_city_tr: dict[str, str] = {}
                if city_raw and not targets.get("city"):
                    derived_city_tr["city"] = city_raw
                if osec and (osec.get("rows") or []):
                    ord_target_ref = targets.get("order")
                    chosen_owned = None
                    if ord_target_ref:
                        chosen_owned = next(
                            (
                                r0
                                for r0 in osec["rows"]
                                if isinstance(r0, dict)
                                and r0.get("id_ref") == ord_target_ref
                                and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                            ),
                            None,
                        )
                    if chosen_owned is None:
                        chosen_owned = next(
                            (
                                r0
                                for r0 in osec["rows"]
                                if isinstance(r0, dict) and r0.get("owner_check") == "OWNED_BY_SUBJECT"
                            ),
                            None,
                        )
                    if chosen_owned and isinstance(chosen_owned.get("_raw_order"), dict):
                        ro_city = chosen_owned["_raw_order"]
                        extra_city["order_row"] = ro_city
                        if not targets.get("product"):
                            p_resolved = _resolve_plutus_product_str(
                                ro_city.get("product_id"),
                                ro_city.get("business_id") or (chosen_owned.get("facts") or {}).get("order.business_id"),
                            )
                            if p_resolved:
                                derived_city_tr["product"] = p_resolved
                if derived_city_tr:
                    extra_city["derived_targets_raw"] = derived_city_tr
                eff_city_ref = (
                    targets.get("city")
                    or (encode_ref(city_raw, "g") if city_raw else None)
                    or ("GLOBAL" if self._scope_of(cid) == "GLOBAL_DICT" else subject_ref)
                )
                return await _call_single(cid, eff_city_ref, extra_city or None)

            # 6) Standard PASSENGER / SCENE / GLOBAL_DICT capability (NEVER short-circuit `q_suffix` when `targets.city` is present!)
            if self._scope_of(cid) == "GLOBAL_DICT":
                q_suffix = (
                    f"q:{hashlib.sha1(json.dumps(query_params, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()[:12]}"
                    if query_params
                    else ""
                )
                base_ref = targets.get("city") or "GLOBAL"
                eff_ref = f"{base_ref}|{q_suffix}" if q_suffix else base_ref
            else:
                eff_ref = targets.get("city") or subject_ref
            return await _call_single(cid, eff_ref)

        def _ensure_task(cid: str) -> asyncio.Task[dict[str, Any]]:
            if cid not in tasks:
                tasks[cid] = asyncio.create_task(_run_capability_node(cid))
            return tasks[cid]

        # Kick off all requested capabilities concurrently — DAG edges coordinate dependencies with zero round barriers!
        for cid in asked:
            _ensure_task(cid)
        await asyncio.gather(*tasks.values())

        for cid in asked:
            sections[cid] = self.value_labels.annotate_section(self._strip_internal_fields(tasks[cid].result()))

        # Emit HISTORY_UNKNOWN for non-empty `passenger.coupons.list` and PARTIAL_LIST gaps for incomplete lists
        for cid, sec in sections.items():
            if sec.get("state") != "READ" or sec.get("status") != "OK":
                continue
            row_def = self.caps[cid]
            bspec = self._binding_spec_for_row(row_def)
            _, _, plan_entity = self._source_meta_for_row(row_def)
            sec_rows = sec.get("rows") or []
            if bspec is not None and bspec.get("history_gap") and len(sec_rows) > 0:
                _append_gap(
                    {
                        "code": "HISTORY_UNKNOWN",
                        "entity_type": plan_entity,
                        "note": "当前态，不是进线时点的状态",
                    }
                )
            rd_meta = sec.get("read") if isinstance(sec.get("read"), Mapping) else {}
            if rd_meta.get("complete") is False and cid != "driver.track_points":
                part_reason = (
                    "PROVIDER_ROW_CAP"
                    if (cid == "passenger.orders.list" and len(sec_rows) >= ORDER_PROVIDER_ROW_CAP)
                    else ("ROW_CAP" if len(sec_rows) >= ROWS_PER_SECTION_MAX else "PAGE_CAP")
                )
                _append_gap(
                    {
                        "code": "PARTIAL_LIST",
                        "entity_type": plan_entity,
                        "reason": part_reason,
                    }
                )

        # Update anchor status strictly in ("FOUND", "NOT_OWNED", "UNKNOWN") + emit KEY_MISSING gap on missing order anchor
        if anchor_out is not None and anchor_type and anchor_ref:
            if anchor_type == "order":
                if "passenger.orders.list" in sections:
                    osec = sections["passenger.orders.list"]
                    hit = next((r0 for r0 in (osec.get("rows") or []) if r0.get("id_ref") == anchor_ref), None)
                    if hit is not None:
                        anchor_out["status"] = (
                            "FOUND"
                            if hit.get("owner_check") == "OWNED_BY_SUBJECT"
                            else ("NOT_OWNED" if hit.get("owner_check") == "NOT_OWNED" else "UNKNOWN")
                        )
                    elif osec.get("status") == "OK":
                        anchor_out["status"] = "UNKNOWN"
                        ord_complete = bool((osec.get("read") or {}).get("complete"))
                        _append_gap(
                            {
                                "code": "KEY_MISSING",
                                "entity_type": "order",
                                "node_id": f"order:{anchor_ref}",
                                "reason": "NOT_IN_SUBJECT_30D_LIST" if ord_complete else "PARTIAL_LIST",
                            }
                        )
                elif has_verified_order_snapshot:
                    anchor_out["status"] = "FOUND"
            elif anchor_type == "coupon":
                for c_cid in ("passenger.coupons.list", "coupon.detail"):
                    csec = sections.get(c_cid)
                    if not isinstance(csec, Mapping) or csec.get("status") != "OK":
                        continue
                    c_hit = next((r0 for r0 in (csec.get("rows") or []) if r0.get("id_ref") == anchor_ref), None)
                    if c_hit is not None:
                        if c_hit.get("owner_check") == "NOT_OWNED":
                            anchor_out["status"] = "NOT_OWNED"
                        elif c_hit.get("owner_check") == "OWNED_BY_SUBJECT" or c_cid == "coupon.detail":
                            anchor_out["status"] = "FOUND"
                        break
            else:
                for s_cid, sec in sections.items():
                    if sec.get("state") != "READ" or sec.get("status") != "OK":
                        continue
                    _, _, p_ent = self._source_meta_for_row(self.caps[s_cid])
                    if p_ent == anchor_type or str(sec.get("entity") or "").lower() == anchor_type:
                        e_hit = next((r0 for r0 in (sec.get("rows") or []) if r0.get("id_ref") == anchor_ref), None)
                        if e_hit is not None:
                            anchor_out["status"] = "NOT_OWNED" if e_hit.get("owner_check") == "NOT_OWNED" else "FOUND"
                            break

        any_partial = any(
            s.get("status") in ("FAILED", "TIMEOUT")
            or (s.get("state") == "READ" and (s.get("read") or {}).get("complete") is False)
            for s in sections.values()
        )
        elapsed_ms = max(0, int((time.perf_counter() - t_perf0) * 1000))

        # Assemble canonical nodeIds, cross-entity relations (R02, R04, R09), and sha256-prefixed network_digest
        node_ids_set: set[str] = set()
        row_triples: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
        for s_cid, s in sections.items():
            if s.get("state") != "READ":
                continue
            _, _, plan_entity = self._source_meta_for_row(self.caps[s_cid])
            src_meta = s.get("source") if isinstance(s.get("source"), Mapping) else {}
            for r0 in s.get("rows") or []:
                if isinstance(r0, dict) and isinstance(r0.get("id_ref"), str) and r0["id_ref"]:
                    nid = f"{plan_entity}:{r0['id_ref']}"
                    node_ids_set.add(nid)
                    row_triples.append((plan_entity, r0, dict(src_meta)))

        relations: list[dict[str, Any]] = []
        for plan_entity, r0, src_meta in row_triples:
            r_keys = r0.get("keys") if isinstance(r0.get("keys"), Mapping) else {}
            from_nid = f"{plan_entity}:{r0['id_ref']}"
            for k_ent, k_ref in r_keys.items():
                rel_spec = RELATION_SPECS.get((plan_entity, str(k_ent)))
                if rel_spec is None:
                    continue
                target_nid = f"{k_ent}:{k_ref}"
                if target_nid not in node_ids_set:
                    continue
                rel_id, rel_from, _, rel_type, join_key, confidence, resp_path = rel_spec
                fwd = rel_from == plan_entity
                ev: dict[str, Any] = {
                    "capability_id": src_meta.get("capability_id"),
                    "host_path": src_meta.get("host_path"),
                }
                if resp_path:
                    ev["response_path"] = resp_path
                edge = {
                    "from": from_nid if fwd else target_nid,
                    "to": target_nid if fwd else from_nid,
                    "type": rel_type,
                    "relation_id": rel_id,
                    "join_key": join_key,
                    "confidence": confidence,
                    "evidence": ev,
                }
                if not any(
                    x["from"] == edge["from"] and x["to"] == edge["to"] and x["relation_id"] == rel_id
                    for x in relations
                ):
                    relations.append(edge)

        node_ids = sorted(node_ids_set)
        net_digest = _compute_network_digest(node_ids, relations)

        echo: dict[str, Any] = {
            "request_id": request.get("request_id"),
            "task_id": request.get("task_id"),
            "issue_key": request.get("issue_key"),
            "issue_id": request.get("issue_id"),
            "subject_digest": subj_obj.get("digest"),
            "cutoff_at": cutoff_at,
            "source_binding": request.get("source_binding") or {"scope_ref": None, "source_revision": None},
            "capabilities": list(asked),
        }
        if "reader" in request:
            echo["reader"] = reader
        if read_when is not None:
            echo["read_when"] = read_when

        return {
            "schema": SCHEMA_V2,
            "request_echo": echo,
            "provider": {
                "app_id": "fact-fabric-native/v2",
                "workflow_id": "fact-fabric-asyncio-dag",
                "workflow_run_id": str(request.get("request_id") or ""),
                "plan_revision": "fact-fabric-v2.0",
                "catalog": {
                    "source": "STORE",
                    "table": "support.trigger.capability.catalog",
                    "stored_as": "trigger.capability.catalog",
                    "version": self.catalog_version,
                    "content_sha256": self.content_sha256,
                    "read": {"op": "table"},
                    "note_code": None,
                },
                "run": {
                    "status": "PARTIAL" if any_partial else "OK",
                    "reason": None,
                    "reads_used": reads_counter,
                    "elapsed_ms": elapsed_ms,
                    "answered_at": _iso_utc(t_start + elapsed_ms),
                    "cache_hits": self.pool.hits,
                    "singleflight_joins": self.pool.singleflight_joins,
                },
            },
            "anchor": anchor_out,
            "capabilities": sections,
            "relations": relations,
            "gaps": gaps,
            "conflicts": conflicts,
            "network_digest": net_digest,
        }

    def _failed_section(
        self,
        row: dict[str, Any],
        read_id: str,
        sent_ms: int,
        status: str,
        reason: str,
        fl: dict[str, Any],
        *,
        http_status: int | None = None,
    ) -> dict[str, Any]:
        call = (row.get("service") or {}).get("call") or {}
        src_cid, src_via, _ = self._source_meta_for_row(row)
        rd_item: dict[str, Any] = {
            "read_id": read_id,
            "page": 1,
            "status": status,
            "read_at": _iso_utc(sent_ms),
            "source_total": None,
            "rows": None,
            "complete": False,
            "reason": reason,
        }
        if http_status is not None:
            rd_item["http_status"] = http_status
        return {
            "state": "READ",
            "status": status,
            "reason": reason,
            "entity": row.get("entity"),
            "kind": row.get("kind"),
            "name": row.get("name"),
            "read": {
                "read_at": _iso_utc(sent_ms),
                "source_total": None,
                "complete": False,
                "window_days": call.get("window_days"),
                "timeout_ms": fl.get("timeout_ms"),
                "valid_for_s": fl.get("valid_for_s"),
            },
            "source": {
                "capability_id": src_cid,
                "host_path": call.get("host_path"),
                "call_ref": row.get("call_ref"),
                "via": src_via,
                "reads": [rd_item],
            },
            "rows": [],
        }

    def _timeout_envelope(
        self,
        request: Any,
        reason: str = "RUN_BUDGET_EXCEEDED",
        now_ms: int | None = None,
        elapsed_ms: int = 45000,
    ) -> dict[str, Any]:
        t_now = int(time.time() * 1000) if now_ms is None else int(now_ms)
        req = request if isinstance(request, dict) else {}
        subj_obj = req.get("subject") if isinstance(req.get("subject"), dict) else {}
        raw_caps = req.get("capabilities") if isinstance(req.get("capabilities"), list) else []
        asked_ids = [str(c["capability_id"] if isinstance(c, dict) else c) for c in raw_caps if c]
        echo: dict[str, Any] = {
            "request_id": req.get("request_id"),
            "task_id": req.get("task_id"),
            "issue_key": req.get("issue_key"),
            "issue_id": req.get("issue_id"),
            "subject_digest": subj_obj.get("digest"),
            "cutoff_at": req.get("cutoff_at"),
            "source_binding": req.get("source_binding") or {"scope_ref": None, "source_revision": None},
            "capabilities": asked_ids,
        }
        if "reader" in req:
            echo["reader"] = req.get("reader")
        if req.get("read_when") is not None:
            echo["read_when"] = req.get("read_when")
        return {
            "schema": SCHEMA_V2,
            "request_echo": echo,
            "provider": {
                "app_id": "fact-fabric-native/v2",
                "workflow_id": "fact-fabric-asyncio-dag",
                "workflow_run_id": str(req.get("request_id") or ""),
                "plan_revision": "fact-fabric-v2.0",
                "catalog": {
                    "source": "STORE",
                    "table": "support.trigger.capability.catalog",
                    "stored_as": "trigger.capability.catalog",
                    "version": self.catalog_version,
                    "content_sha256": self.content_sha256,
                    "read": {"op": "table"},
                    "note_code": None,
                },
                "run": {
                    "status": "TIMEOUT",
                    "reason": reason,
                    "reads_used": 0,
                    "elapsed_ms": elapsed_ms,
                    "answered_at": _iso_utc(t_now),
                },
            },
            "anchor": None,
            "capabilities": {},
            "relations": [],
            "gaps": [{"code": "CALL_FAILED", "reason": reason}],
            "conflicts": [],
            "network_digest": _compute_network_digest([], []),
        }

    def _rejected_envelope(
        self,
        request: Any,
        reason: str,
        now_ms: int,
        *,
        catalog_note_code: str | None = None,
    ) -> dict[str, Any]:
        req = request if isinstance(request, dict) else {}
        return {
            "schema": SCHEMA_V2,
            "request_echo": {"request_id": req.get("request_id"), "capabilities": []},
            "provider": {
                "app_id": "fact-fabric-native/v2",
                "workflow_id": "fact-fabric-asyncio-dag",
                "workflow_run_id": str(req.get("request_id") or ""),
                "plan_revision": "fact-fabric-v2.0",
                "catalog": {
                    "source": "STORE",
                    "table": "support.trigger.capability.catalog",
                    "stored_as": "trigger.capability.catalog",
                    "version": None if catalog_note_code else self.catalog_version,
                    "content_sha256": None if catalog_note_code else self.content_sha256,
                    "read": {"op": "table"},
                    "note_code": catalog_note_code,
                },
                "run": {
                    "status": "REJECTED",
                    "reason": reason,
                    "reads_used": 0,
                    "elapsed_ms": 0,
                    "answered_at": _iso_utc(now_ms),
                },
            },
            "anchor": None,
            "capabilities": {},
            "relations": [],
            "gaps": [],
            "conflicts": [],
            "network_digest": _compute_network_digest([], []),
        }
