"""Full CRUD + Read-Only SQLite + Idempotency HTTP Master Data Service Endpoint for brianhu/data_catalog 1.2.0."""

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
    invoke_unique_guard,
)

MAX_READ_WRITE_BODY = 1024 * 1024  # 1 MiB
MAX_BULK_ADMIN_BODY = 4 * 1024 * 1024  # 4 MiB for TABLE_UPSERT / IMPORT_SNAPSHOT


def _json_response(payload: dict[str, Any], status: int = 200) -> Response:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    resp = Response(body, status=status, content_type="application/json; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


def _extract_bearer(r: Request) -> str | None:
    auth = r.headers.get("Authorization") or ""
    if not auth.startswith("Bearer "):
        return None
    tok = auth[7:].strip()
    return tok or None


def _read_auth_ok(r: Request, settings: dict[str, Any]) -> bool:
    cfg = settings or {}
    read_tok = str(cfg.get("api_token") or "").strip()
    if not read_tok:
        return True
    provided = _extract_bearer(r)
    if not provided:
        return False
    if hmac.compare_digest(provided, read_tok):
        return True
    write_tok = str(cfg.get("write_api_token") or "").strip()
    return bool(write_tok and hmac.compare_digest(provided, write_tok))


def _write_auth_error(r: Request, settings: dict[str, Any]) -> Response | None:
    cfg = settings or {}
    write_tok = str(cfg.get("write_api_token") or "").strip()
    if not write_tok:
        return _json_response(
            {
                "status": "FAILED",
                "status_code": 403,
                "error": {
                    "code": "WRITE_TOKEN_NOT_CONFIGURED",
                    "message": "Configure write_api_token in Endpoint settings to enable HTTP write/delete operations.",
                },
            },
            403,
        )
    provided = _extract_bearer(r)
    if not provided or not hmac.compare_digest(provided, write_tok):
        return _json_response(
            {
                "status": "FAILED",
                "status_code": 401,
                "error": {
                    "code": "UNAUTHORIZED",
                    "message": "Invalid or missing write Bearer token.",
                },
            },
            401,
        )
    return None


def _parse_post_body(
    r: Request, max_bytes: int
) -> tuple[dict[str, Any] | None, Response | None]:
    if r.content_length is not None and r.content_length > max_bytes:
        return None, _json_response(
            {
                "status": "FAILED",
                "status_code": 413,
                "error": {
                    "code": "PAYLOAD_TOO_LARGE",
                    "message": f"Request body exceeds {max_bytes} bytes.",
                },
            },
            413,
        )
    raw = r.get_data(cache=True)
    if len(raw) > max_bytes:
        return None, _json_response(
            {
                "status": "FAILED",
                "status_code": 413,
                "error": {
                    "code": "PAYLOAD_TOO_LARGE",
                    "message": f"Request body exceeds {max_bytes} bytes.",
                },
            },
            413,
        )
    body = r.get_json(silent=True)
    if not isinstance(body, dict):
        return None, _json_response(
            {
                "status": "FAILED",
                "status_code": 400,
                "error": {
                    "code": "INVALID_JSON_BODY",
                    "message": "Expected a JSON object body.",
                },
            },
            400,
        )
    return body, None


def _dispatch_resp(res: dict[str, Any]) -> Response:
    code = 200 if res.get("status") == "SUCCEEDED" else int(res.get("status_code", 400))
    return _json_response(res, code)


class DataCatalogApiEndpoint(Endpoint):
    def _invoke(
        self, r: Request, values: dict[str, Any], settings: dict[str, Any]
    ) -> Response:
        try:
            return self._handle(r, settings or {})
        except Exception:
            return _json_response(
                {
                    "status": "FAILED",
                    "status_code": 500,
                    "error": {
                        "code": "INTERNAL_SERVER_ERROR",
                        "message": "Internal server error.",
                    },
                },
                500,
            )

    def _handle(self, r: Request, settings: dict[str, Any]) -> Response:
        path = (r.path or "").rstrip("/")
        storage = self.session.storage

        # 1. GET read routes
        if r.method == "GET" and path.endswith(
            (
                "/v1/status",
                "/v1/tables",
                "/v1/tables/describe",
                "/v1/history",
                "/v1/reference-snapshot",
            )
        ):
            if not _read_auth_ok(r, settings):
                return _json_response(
                    {
                        "status": "FAILED",
                        "status_code": 401,
                        "error": {
                            "code": "UNAUTHORIZED",
                            "message": "Invalid Bearer token.",
                        },
                    },
                    401,
                )
            if path.endswith("/v1/status"):
                return _dispatch_resp(invoke_admin(storage, {"op": "STATUS"}))
            if path.endswith("/v1/tables"):
                return _dispatch_resp(
                    invoke_schema(
                        storage,
                        {"op": "LIST_TABLES", "bundle_id": r.args.get("bundle_id")},
                    )
                )
            if path.endswith("/v1/tables/describe"):
                return _dispatch_resp(
                    invoke_schema(
                        storage,
                        {
                            "op": "DESCRIBE_TABLE",
                            "table": r.args.get("table"),
                            "bundle_id": r.args.get("bundle_id"),
                        },
                    )
                )
            if path.endswith("/v1/history"):
                return _dispatch_resp(
                    invoke_admin(
                        storage,
                        {
                            "op": "HISTORY",
                            "payload_json": {"limit": r.args.get("limit")},
                        },
                    )
                )
            return _dispatch_resp(
                invoke_schema(
                    storage,
                    {"op": "REFERENCE_SNAPSHOT", "bundle_id": r.args.get("bundle_id")},
                )
            )

        # 2. POST read routes (/v1/lookup, /v1/query)
        if r.method == "POST" and path.endswith(("/v1/lookup", "/v1/query")):
            if not _read_auth_ok(r, settings):
                return _json_response(
                    {
                        "status": "FAILED",
                        "status_code": 401,
                        "error": {
                            "code": "UNAUTHORIZED",
                            "message": "Invalid Bearer token.",
                        },
                    },
                    401,
                )
            body, err = _parse_post_body(r, MAX_READ_WRITE_BODY)
            if err is not None:
                return err
            assert body is not None
            res = (
                invoke_lookup(storage, body)
                if path.endswith("/v1/lookup")
                else invoke_query(storage, body)
            )
            return _dispatch_resp(res)

        # 3. POST /v1/unique-guard (CHECK uses read auth; CLAIM / RELEASE require write_api_token)
        if r.method == "POST" and path.endswith("/v1/unique-guard"):
            body, err = _parse_post_body(r, MAX_READ_WRITE_BODY)
            if err is not None:
                return err
            assert body is not None
            op = str(body.get("op") or "CHECK").strip().upper()
            if op == "CHECK":
                if not _read_auth_ok(r, settings):
                    return _json_response(
                        {
                            "status": "FAILED",
                            "status_code": 401,
                            "error": {
                                "code": "UNAUTHORIZED",
                                "message": "Invalid Bearer token.",
                            },
                        },
                        401,
                    )
            else:
                werr = _write_auth_error(r, settings)
                if werr is not None:
                    return werr
            return _dispatch_resp(invoke_unique_guard(storage, body))

        # 4. POST write, delete, rollback & admin routes (strictly require write_api_token)
        if r.method == "POST" and path.endswith(
            (
                "/v1/tables/upsert",
                "/v1/rows/upsert",
                "/v1/rows/delete",
                "/v1/tables/delete",
                "/v1/rollback",
                "/v1/admin",
            )
        ):
            werr = _write_auth_error(r, settings)
            if werr is not None:
                return werr
            max_sz = (
                MAX_BULK_ADMIN_BODY
                if path.endswith(("/v1/tables/upsert", "/v1/admin"))
                else MAX_READ_WRITE_BODY
            )
            body, err = _parse_post_body(r, max_sz)
            if err is not None:
                return err
            assert body is not None

            route_op_map = {
                "/v1/tables/upsert": "TABLE_UPSERT",
                "/v1/rows/upsert": "ROW_UPSERT",
                "/v1/rows/delete": "ROW_DELETE",
                "/v1/tables/delete": "TABLE_DELETE",
                "/v1/rollback": "ROLLBACK",
            }
            matched_op = next(
                (
                    op_name
                    for suffix, op_name in route_op_map.items()
                    if path.endswith(suffix)
                ),
                None,
            )
            if matched_op is not None:
                admin_params = {
                    "op": matched_op,
                    "actor_id": body.get("actor_id"),
                    "expected_seq": body.get("expected_seq"),
                    "payload_json": body,
                }
            elif "payload_json" in body:
                admin_params = body
            else:
                admin_params = {
                    "op": body.get("op"),
                    "actor_id": body.get("actor_id"),
                    "expected_seq": body.get("expected_seq"),
                    "payload_json": body,
                }
            return _dispatch_resp(invoke_admin(storage, admin_params))

        return _json_response(
            {
                "status": "FAILED",
                "status_code": 404,
                "error": {
                    "code": "NOT_FOUND",
                    "message": f"Unknown route {r.method} {path}.",
                },
            },
            404,
        )
