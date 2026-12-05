# `brianhu/data_catalog` 1.1.1 — Dify 原生主数据关系表与幂等守卫服务

零外部数据库、100% 直跑 Dify 原生 1 GiB 持久化存储的结构化关系表与参考主数据服务（与纯策略引擎 `brianhu/dmn_core` 1.1.2 彻底物理拆解）。

## 承接的数据域

- **主数据与关系表**（强 Schema & 唯一索引校验、原子快照、按主键增改删行 & 1 秒回滚）：
  - `scene_intent`（场景与意图定义）
  - `product_business_mode`（品类 → 业务模式映射）
  - `mode_service_channel`（业务模式 → 服务渠道映射，如 `M_P_Live_Chat`）
  - `capability_catalog`（能力目录与原值字典）
  - `issue_identity_rules`（各场景 Issue 唯一性口径与去重窗口定义表）
  - `supplement_requirements` / `resource_targets` 等一切纯关系/字典表
- **运行时 Issue 唯一性守卫（`catalog_unique_guard`）**：
  - 独立分键存储 `cat:v1:uniq:<namespace>:<sha256(key)>`（不混入主数据大表快照），支持 `CHECK / CLAIM / RELEASE` 与 TTL 窗口；
  - 单进程互斥、跨副本尽力幂等（`BEST_EFFORT_KV_IDEMPOTENCY`）；适合无后端库阶段的试点与中低量级闭环，未来切外部 PG/Redis 仅替换底层 Adapter。

## 5 个工作流工具 + 读写分离鉴权完整 CRUD REST Endpoint

1. `catalog_lookup`：O(1) 主键精确查询。
2. `catalog_query`：结构化筛选（`FILTER`）或内存只读 SQLite 多表 `SELECT / JOIN`（`SQL`，经 `set_authorizer` 严格阻断一切写语句）。
3. `catalog_schema`：查表清单、列与主键定义、一键导出供 `brianhu/dmn_core` 1.0.0 使用的 `reference_snapshot`。
4. `catalog_unique_guard`：独立分键运行时唯一性幂等守卫（`CHECK / CLAIM / RELEASE`）。
5. `catalog_admin`（全 `form` 锁死）：建表/整表替换、按主键批量增改行、单键/多键删行、删表、1 秒回滚、离线导出/导入备份、两阶段 GC。
6. **完整 CRUD HTTP REST Endpoint**（读写双密钥分离：读接口可选 `api_token`，写删接口强制校验 `write_api_token`）：
   - 读接口：`GET /v1/status`、`GET /v1/tables`、`GET /v1/tables/describe`、`GET /v1/history`、`GET /v1/reference-snapshot`、`POST /v1/lookup`、`POST /v1/query`
   - 写/删/回滚/去重接口（需 `Authorization: Bearer <write_api_token>`）：
     - `POST /v1/tables/upsert`（建表或整表替换）
     - `POST /v1/rows/upsert`（按主键批量增改行）
     - `POST /v1/rows/delete`（按单主键 `key` 或多主键 `keys` 删行）
     - `POST /v1/tables/delete`（删表）
     - `POST /v1/rollback`（1 秒原子回滚）
     - `POST /v1/unique-guard`（`CHECK` 走读权限；`CLAIM / RELEASE` 校验 `write_api_token`）
     - `POST /v1/admin`（快照导出/导入与两阶段 GC）

## 打包命令

```bash
dify plugin package . -o brianhu-data_catalog-1.1.1.difypkg
```

## 1.1.1 修订

- 修复按请求重建 `session.storage` 包装器时的 `_CatalogCache` 作用域推导、指针缓存统计与 LRU 均衡淘汰，杜绝重复快照清单挤占热表缓存。
- `IssueUniqueGuard` 增加过期索引与 `CLAIM` 时机性自动清理，并在 `catalog_unique_guard` 与 `catalog_admin` 中支持显式 `PURGE_EXPIRED`。
- `ROLLBACK` 支持可选 `expected_seq` 乐观锁，并防止大体积 `EXPORT_SNAPSHOT` 在 Tool 模式下三倍重复序列化。
