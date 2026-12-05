"""Provider credential validation for brianhu/data_catalog 1.0.0."""

from dify_plugin import ToolProvider
from dify_plugin.errors.tool import ToolProviderCredentialValidationError

from catalog_engine.tools_dispatch import APP_ID_RE


class DataCatalogProvider(ToolProvider):
    def _validate_credentials(self, credentials):
        creds = credentials if isinstance(credentials, dict) else {}
        maint = creds.get("maintenance_app_id")
        if maint is None or (isinstance(maint, str) and maint.strip() == ""):
            return
        if not (isinstance(maint, str) and APP_ID_RE.fullmatch(maint)):
            raise ToolProviderCredentialValidationError(
                "maintenance_app_id 须为小写 36 位 UUID（形如 00000000-0000-4000-8000-000000000000）。"
            )
