"""Controlled master-data governance admin tool for brianhu/data_catalog 1.1.1."""

import json

from dify_plugin import Tool

from catalog_engine.tools_dispatch import invoke_admin

MAX_INLINE_ADMIN_JSON_BYTES = (
    1536 * 1024
)  # 1.5 MiB: avoid triplicating large exports across 3 messages
MAX_STDIO_SAFE_JSON_BYTES = 4 * 1024 * 1024  # 4 MiB: guard Dify 5 MiB stdio line cap


class CatalogAdminTool(Tool):
    def _invoke(self, tool_parameters):
        creds = getattr(getattr(self, "runtime", None), "credentials", None)
        app_id = getattr(self.session, "app_id", None)
        result = invoke_admin(
            self.session.storage, tool_parameters, credentials=creds, app_id=app_id
        )
        status_code = int(result.get("status_code", 200))
        raw_json = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
        raw_bytes = len(raw_json.encode("utf-8"))
        if raw_bytes <= MAX_INLINE_ADMIN_JSON_BYTES:
            yield self.create_json_message(result)
            yield self.create_variable_message("results", result)
            yield self.create_variable_message("status_code", status_code)
            yield self.create_variable_message("result_json", raw_json)
            return
        if raw_bytes <= MAX_STDIO_SAFE_JSON_BYTES:
            inner = (
                result.get("result") if isinstance(result.get("result"), dict) else {}
            )
            manifest = (
                inner.get("manifest") if isinstance(inner.get("manifest"), dict) else {}
            )
            summary = {
                "status": result.get("status", "SUCCEEDED"),
                "status_code": status_code,
                "omitted_inline_objects": True,
                "payload_bytes": raw_bytes,
                "bundle_id": manifest.get("bundle_id"),
                "object_count": len(inner.get("objects") or {}),
                "note": "Full payload is emitted once in result_json to avoid multi-MB stdio triplication.",
            }
            yield self.create_json_message(summary)
            yield self.create_variable_message("results", summary)
            yield self.create_variable_message("status_code", status_code)
            yield self.create_variable_message("result_json", raw_json)
            return
        too_large = {
            "status": "FAILED",
            "status_code": 413,
            "error": {
                "code": "EXPORT_TOO_LARGE_FOR_TOOL_STDIO",
                "message": f"Admin tool payload ({raw_bytes} bytes) exceeds 4 MiB Dify stdio safety limit; use HTTP POST /v1/admin instead.",
            },
        }
        yield self.create_json_message(too_large)
        yield self.create_variable_message("results", too_large)
        yield self.create_variable_message("status_code", 413)
        yield self.create_variable_message(
            "result_json",
            json.dumps(too_large, ensure_ascii=False, separators=(",", ":")),
        )
