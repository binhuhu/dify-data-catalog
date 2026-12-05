"""Read-only HTTP Master Data Service Endpoint for brianhu/data_catalog 1.0.0."""

from __future__ import annotations

import hmac
import json
from typing import Any

from dify_plugin import Endpoint
from werkzeug import Request, Response

from catalog_engine.tools_dispatch import (
    invoke_admin,
    invoke_lookup,
    invoke_query,
    invoke_schema,
)


def _json_response(payload: dict[str, Any], status: int = 200) -> Response:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    resp = Response(body, status=status, content_type="application/json; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


def _auth_ok(r: Request, settings: dict[str, Any]) -> bool:
    token = (settings or {}).get("api_token")
    if not token:
        return True
    auth = r.headers.get("Authorization") or ""
    if not auth.startswith("Bearer "):
        return False
    return hmac.compare_digest(auth[7:].strip(), str(token))


class DataCatalogApiEndpoint(Endpoint):
    def _invoke(
        self, r: Request, values: dict[str, Any], settings: dict[str, Any]
    ) -> Response:
        if not _auth_ok(r, settings):
            return _json_response(
                {
                    "status": "FAILED",
                    "error": {
                        "code": "UNAUTHORIZED",
                        "message": "Invalid Bearer token.",
                    },
                },
                401,
            )

        path = (r.path or "").rstrip("/")
        storage = self.session.storage

        if r.method == "GET" and path.endswith("/v1/status"):
            res = invoke_admin(storage, {"op": "STATUS"})
            return _json_response(res, int(res.get("status_code", 200)))

        if r.method == "GET" and path.endswith("/v1/tables"):
            res = invoke_schema(
                storage, {"op": "LIST_TABLES", "bundle_id": r.args.get("bundle_id")}
            )
            return _json_response(
                res,
                200
                if res.get("status") == "SUCCEEDED"
                else int(res.get("status_code", 400)),
            )

        if r.method == "GET" and path.endswith("/v1/reference-snapshot"):
            res = invoke_schema(
                storage,
                {"op": "REFERENCE_SNAPSHOT", "bundle_id": r.args.get("bundle_id")},
            )
            return _json_response(
                res,
                200
                if res.get("status") == "SUCCEEDED"
                else int(res.get("status_code", 400)),
            )

        if r.method == "POST" and path.endswith(("/v1/lookup", "/v1/query")):
            if r.content_length is not None and r.content_length > 1024 * 1024:
                return _json_response(
                    {
                        "status": "FAILED",
                        "error": {
                            "code": "PAYLOAD_TOO_LARGE",
                            "message": "Request body exceeds 1 MiB.",
                        },
                    },
                    413,
                )
            body = r.get_json(silent=True)
            if not isinstance(body, dict):
                return _json_response(
                    {
                        "status": "FAILED",
                        "error": {
                            "code": "INVALID_JSON_BODY",
                            "message": "Expected a JSON object body.",
                        },
                    },
                    400,
                )
            res = (
                invoke_lookup(storage, body)
                if path.endswith("/v1/lookup")
                else invoke_query(storage, body)
            )
            return _json_response(
                res,
                200
                if res.get("status") == "SUCCEEDED"
                else int(res.get("status_code", 400)),
            )

        return _json_response(
            {
                "status": "FAILED",
                "error": {
                    "code": "NOT_FOUND",
                    "message": f"Unknown route {r.method} {path}.",
                },
            },
            404,
        )
