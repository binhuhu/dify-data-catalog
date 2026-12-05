"""Controlled master-data governance admin tool for brianhu/data_catalog 1.0.0."""

import json

from dify_plugin import Tool

from catalog_engine.tools_dispatch import invoke_admin


class CatalogAdminTool(Tool):
    def _invoke(self, tool_parameters):
        creds = getattr(getattr(self, "runtime", None), "credentials", None)
        app_id = getattr(self.session, "app_id", None)
        result = invoke_admin(
            self.session.storage, tool_parameters, credentials=creds, app_id=app_id
        )
        yield self.create_json_message(result)
        yield self.create_variable_message("results", result)
        yield self.create_variable_message(
            "status_code", int(result.get("status_code", 200))
        )
        yield self.create_variable_message(
            "result_json", json.dumps(result, ensure_ascii=False)
        )
