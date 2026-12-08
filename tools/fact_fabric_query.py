"""In-process native async Capability & Fact Fabric query tool for brianhu/data_catalog 1.2.1."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from dify_plugin import Tool

from catalog_engine.tools_dispatch import invoke_fact_fabric

MAX_INLINE_FABRIC_JSON_BYTES = 1536 * 1024  # 1.5 MiB: avoid triplicating huge responses across 3 messages
DIFY_STRING_LIMIT = 80_000  # Match locate_query.js L.string_limit & L.part_chars in JS UTF-16 code units
DIFY_PART_CHARS = 80_000


def _chunk_utf16_safe(u16_bytes: bytes, max_units: int) -> dict[str, str]:
    """Slice `u16_bytes` (UTF-16LE) on UTF-16 code-unit boundaries without splitting surrogate pairs."""
    items: dict[str, str] = {}
    total_bytes = len(u16_bytes)
    step_bytes = max(2, max_units * 2)
    pos = 0
    n = 0
    while pos < total_bytes:
        end = min(pos + step_bytes, total_bytes)
        if end < total_bytes and (end - pos) >= 2:
            last_unit = int.from_bytes(u16_bytes[end - 2 : end], "little")
            if 0xD800 <= last_unit <= 0xDBFF and (end - pos) > 2:
                # Step back one UTF-16 code unit so a surrogate pair (e.g. emoji) is never bisected
                end -= 2
        items[str(n)] = u16_bytes[pos:end].decode("utf-16-le")
        pos = end
        n += 1
    return items


def _serialize_locate_query_wire_outputs(
    result: dict[str, Any],
) -> tuple[str, str, dict[str, Any], int]:
    """Serialize `result` ONCE and measure/chunk by JS UTF-16 code units (`[P0-A6]` & `[P2-3]`)."""
    full_str = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
    utf8_bytes = full_str.encode("utf-8")
    u16_bytes = full_str.encode("utf-16-le")
    u16_chars = len(u16_bytes) // 2

    result_json = full_str
    parts: dict[str, Any] = {"count": 0, "chars": 0, "sha256": None, "items": {}}
    if u16_chars > DIFY_STRING_LIMIT:
        items = _chunk_utf16_safe(u16_bytes, DIFY_PART_CHARS)
        result_json = ""
        parts = {
            "count": len(items),
            "chars": u16_chars,
            "sha256": hashlib.sha256(utf8_bytes).hexdigest(),
            "items": items,
        }

    run_meta = (result.get("provider") or {}).get("run") or {}
    caps = result.get("capabilities") if isinstance(result.get("capabilities"), dict) else {}
    counts = {
        cid: len(sec.get("rows") or []) if isinstance(sec, dict) else 0
        for cid, sec in caps.items()
    }
    status_obj = {
        "status": run_meta.get("status") or "REJECTED",
        "reason": run_meta.get("reason"),
        "anchor": result.get("anchor"),
        "rows": counts,
        "relations": len(result.get("relations") or []),
        "gaps": len(result.get("gaps") or []),
        "conflicts": len(result.get("conflicts") or []),
        "reads_used": int(run_meta.get("reads_used") or 0),
        "chars": u16_chars,
        "parts": parts["count"],
    }
    status_json = json.dumps(status_obj, ensure_ascii=False, separators=(",", ":"))
    return result_json, status_json, parts, len(utf8_bytes)


def build_locate_query_wire_outputs(result: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    """Build `(result_json, status_json, result_parts)` 100% wire-compatible with `locate_query.js` & `open-reads.js`."""
    result_json, status_json, parts, _ = _serialize_locate_query_wire_outputs(result)
    return result_json, status_json, parts


class FactFabricQueryTool(Tool):
    def _invoke(self, tool_parameters):
        creds = getattr(getattr(self, "runtime", None), "credentials", None)
        sess_app_id = getattr(self.session, "app_id", None)
        eff_params = dict(tool_parameters or {})
        if sess_app_id and not eff_params.get("app_id"):
            eff_params["app_id"] = sess_app_id

        result = invoke_fact_fabric(
            self.session.storage,
            eff_params,
            credentials=creds,
        )
        run_meta = (result.get("provider") or {}).get("run") or {}
        run_status = str(run_meta.get("status") or "REJECTED")
        reads_used = int(run_meta.get("reads_used") or 0)
        result_json, status_json, result_parts, raw_bytes = _serialize_locate_query_wire_outputs(
            result
        )

        if raw_bytes <= MAX_INLINE_FABRIC_JSON_BYTES and result_parts["count"] == 0:
            yield self.create_json_message(result)
            yield self.create_variable_message("results", result)
            yield self.create_variable_message("status", run_status)
            yield self.create_variable_message("reads_used", reads_used)
            yield self.create_variable_message("result_json", result_json)
            yield self.create_variable_message("status_json", status_json)
            yield self.create_variable_message("result_parts", result_parts)
            return

        slim_summary = {
            "schema": result.get("schema"),
            "status": run_status,
            "reads_used": reads_used,
            "parts": result_parts["count"],
            "payload_bytes": raw_bytes,
            "note": "Large locate-query/v2 envelope emitted via result_json / result_parts.",
        }
        yield self.create_json_message(slim_summary)
        yield self.create_variable_message("results", slim_summary)
        yield self.create_variable_message("status", run_status)
        yield self.create_variable_message("reads_used", reads_used)
        yield self.create_variable_message("result_json", result_json)
        yield self.create_variable_message("status_json", status_json)
        yield self.create_variable_message("result_parts", result_parts)
