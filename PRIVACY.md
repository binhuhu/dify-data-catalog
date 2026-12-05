# Privacy Policy — `brianhu/data_catalog` 1.0.0

- **No External Network Calls**: All relational table lookups, in-memory SQLite read-only queries, and uniqueness checks run locally inside the Dify plugin runtime.
- **Native Dify Storage Only**: Table snapshots, immutable objects, release history, and per-key uniqueness records are stored exclusively inside the workspace's own Dify `session.storage`.
- **No Telemetry or Third-Party Sharing**: No catalog records or query parameters leave the hosting Dify / AgentHub environment.
