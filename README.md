# `brianhu/data_catalog` 1.0.0 — Dify 原生主数据关系表服务

零外部数据库、100% 直跑 Dify / AgentHub 原生 1 GiB 持久化存储的结构化关系表与参考主数据服务（与纯策略引擎 `brianhu/dmn_core` 1.0.0 彻底物理拆解）。

## 承接的数据域

- **主数据与关系表**（低频写、高频读、强 Schema & 唯一索引校验、原子快照 & 1 秒回滚）：
  - `scene_intent`（场景与意图定义）
  - `product_business_mode`（品类 → 业务模式映射）
  - `mode_service_channel`（业务模式 → 服务渠道映射，如 `M_P_Live_Chat`）
  - `capability_catalog`（能力目录与原值字典）
  - `issue_identity_rules`（各场景 Issue 唯一性口径与去重窗口定义表）
  - `supplement_requirements` / `resource_targets` 等一切纯关系/字典表
- **运行时 Issue 唯一性守卫（`catalog_unique_guard`）**：
  - 独立分键存储 `cat:v1:uniq:<namespace>:<sha256(key)>`（不混入主数据大表快照），支持 `CHECK / CLAIM / RELEASE` 与 TTL 窗口；
  - 单进程互斥、跨副本尽力幂等（`BEST_EFFORT_KV_IDEMPOTENCY`）；适合无后端库阶段的试点与中低量级闭环，未来切外部 PG/Redis 仅替换底层 Adapter。

## 5 个工具 + 只读 REST Endpoint

1. `catalog_lookup`：O(1) 主键精确查询。
2. `catalog_query`：结构化筛选（`FILTER`）或内存只读 SQLite 多表 `SELECT / JOIN`（`SQL`，经 `set_authorizer` 严格阻断一切写语句）。
3. `catalog_schema`：查表清单、列与主键定义、一键导出供 `brianhu/dmn_core` 1.0.0 使用的 `reference_snapshot`。
4. `catalog_unique_guard`：独立分键运行时唯一性幂等守卫。
5. `catalog_admin`（全 `form` 锁死）：建表/整表替换、按主键批量增改行、删行、1 秒回滚、离线导出/导入备份。
6. **只读 HTTP Endpoint**（`/v1/status`、`/v1/tables`、`/v1/lookup`、`/v1/query`、`/v1/reference-snapshot`）：开启后全工作区任意工作流、外部应用与 Copilot 均可通过 HTTP 把它当成轻量主数据微服务调用。

## 打包命令

```bash
dify plugin package . -o brianhu-data_catalog-1.0.0.difypkg
```
