"""Schema inspection & DMN reference_snapshot export tool for brianhu/data_catalog 1.0.0."""

import json

from dify_plugin import Tool

from catalog_engine.tools_dispatch import invoke_schema


class CatalogSchemaTool(Tool):
    def _invoke(self, tool_parameters):
        result = invoke_schema(self.session.storage, tool_parameters)
        yield self.create_json_message(result)
        yield self.create_variable_message("results", result)
        yield self.create_variable_message(
            "status", str(result.get("status", "FAILED"))
        )
        yield self.create_variable_message(
            "result_json", json.dumps(result, ensure_ascii=False)
        )
