"""Structured filter & safe read-only SQLite JOIN query tool for brianhu/data_catalog 1.0.0."""

import json

from dify_plugin import Tool

from catalog_engine.tools_dispatch import invoke_query


class CatalogQueryTool(Tool):
    def _invoke(self, tool_parameters):
        result = invoke_query(self.session.storage, tool_parameters)
        yield self.create_json_message(result)
        yield self.create_variable_message("results", result)
        yield self.create_variable_message(
            "status", str(result.get("status", "FAILED"))
        )
        yield self.create_variable_message("count", int(result.get("count", 0)))
        yield self.create_variable_message(
            "result_json", json.dumps(result, ensure_ascii=False)
        )
