# `brianhu/data_catalog` 1.2.0 — Dify 原生主数据关系表与统一事实取数底座服务

零外部数据库、100% 直跑 Dify 原生 1 GiB 持久化存储的结构化关系表与参考主数据服务（与纯策略引擎 `brianhu/dmn_core` 1.1.4 彻底物理拆解）。

## 承接的数据域（14 张标准主数据关系表 + 独立幂等守卫）

- **14 张标准主数据与关系表**（强 Schema & 唯一索引校验、原子快照、按主键增改删行 & 1 秒回滚，完整种子见 `seeds/master_catalog_v1.json`）：
  1. `scene_intent`（场景与意图定义主表）
  2. `intent_type_dict`（标准意图类型字典表）
  3. `product_business_mode`（品类 → 业务模式映射表）
  4. `sub_product_catalog`（子品类与业务线编码字典表）
  5. `mode_service_channel`（业务模式 → 服务渠道映射表，如 `M_P_Live_Chat`）
  6. `service_channel_catalog`（全渠道进线与服务承接信息主表，含来源别名与 SLA/Copilot 开关）
  7. `capability_catalog`（查询能力目录与原值字典，`face = QUERY`，含 Fact Fabric v2 四边图谱与 KeyType 契约）
  8. `handle_capability_catalog`（处置能力目录与七格安全约束主表，`face = ACTION`，收敛 Gaia SOP Agent 与人工擎天柱 Optimus SOP 已用标准处置能力）
  9. `issue_identity_rules`（各场景 Issue 唯一性口径与去重窗口定义表）
  10. `supplement_requirements`（各场景补充材料与核身要素关系表）
  11. `resource_targets`（三级承接资源去向字典表）
  12. `user_tag_catalog`（客群与司乘画像标签目录主表）
  13. `user_tag_enum_values`（画像标签枚举值与风控/权益档位表）
  14. `city_pricing_opening_catalog`（全国 371 城 × 13 大出行品类实时开城矩阵与默认定价基准表）
- **运行时 Issue 唯一性守卫（`catalog_unique_guard`）**：
  - 独立分键存储 `cat:v1:uniq:<namespace>:<sha256(key)>`（不混入主数据大表快照），支持 `CHECK / CLAIM / RELEASE` 与 TTL 窗口；
  - 单进程互斥、跨副本尽力幂等（`BEST_EFFORT_KV_IDEMPOTENCY`）；适合无后端库阶段的试点与中低量级闭环，未来切外部 PG/Redis 仅替换底层 Adapter。

## 6 个工作流工具 + 读写分离鉴权完整 CRUD REST Endpoint

1. `catalog_lookup`：O(1) 主键精确查询。
2. `catalog_query`：结构化筛选（`FILTER`）或内存只读 SQLite 多表 `SELECT / JOIN`（`SQL`，经 `set_authorizer` 严格阻断一切写语句）。
3. `catalog_schema`：查表清单、列与主键定义、一键导出供 `brianhu/dmn_core` 1.0.0 使用的 `reference_snapshot`。
4. `catalog_unique_guard`：独立分键运行时唯一性幂等守卫（`CHECK / CLAIM / RELEASE`）。
5. `catalog_admin`（全 `form` 锁死）：建表/整表替换、按主键批量增改行、单键/多键删行、删表、1 秒回滚、离线导出/导入备份、两阶段 GC。
6. `fact_fabric_query`（Fact Fabric v2.0 原生异步取数内核）：同进程零拷贝读取常驻 14 张主数据表（含 184 项能力四边 DAG 图谱与 371 城计价开城表），通过 `httpx.AsyncClient` Keep-Alive 长连接池、64 MiB 进程内 RAM Singleflight 快照池、11 类锚点二跳无屏障并发调度与归属门控直连 163 项在线接口，100% 兼容 `locate-query/v2` 与 >80 KB `result_parts` 自动分片。
7. **完整 CRUD HTTP REST Endpoint**（读写双密钥分离：读接口可选 `api_token`，写删接口强制校验 `write_api_token`）：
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
dify plugin package . -o brianhu-data_catalog-1.2.0.difypkg
```

## 1.2.0 修订

- 同进程内置 **Fact Fabric v2.0 原生异步取数内核（`fact_fabric_query`）**：复用内存常驻的 14 张主数据表（零跨插件读表 RPC），基于 `httpx.AsyncClient(trust_env=False)` Keep-Alive 连接池承接全部 163 项在线能力（10 类鉴权签名、12 类请求构造器、多页券并行翻页、11 类锚点与 5 条二跳 `DERIVES_FROM` 无轮次屏障派生、`COVERS` 超集裁剪、`FALLBACK_TO` 5xx 自动降级、64 MiB 进程内 RAM Singleflight 快照池与 `INVALIDATES` 写动作失效钩子）。
- 支持工作流环境变量 `{{#env.ORDER_SIGN_PART1#}}` 等 11 项加密密钥直绑透传与 >80 KB `result_parts` 分片输出，使 `FETCH-定位查询`（`a277f08a`）由 59 节点 4.3 MB 画布收敛为 3 节点 11.9 KB 原生薄壳。

## 1.1.2 修订

- `IssueUniqueGuard` 升级为 256 分桶哈希索引（`cat:v1:uniq_bkt:00..ff`，每桶上限 512 条，总容量 131,072 条活跃幂等锁，单桶峰值仅 ~50–72 KB 原始字节 / <150 KB 十六进制，远低于 Dify 5 MiB stdio 帧上限）：支持从旧版单键 `cat:v1:uniq_idx` 无缝懒迁移；单桶满载未过期锁时在写入 `skey` 前干净拒绝（`UNIQUE_GUARD_CAPACITY`），杜绝静默驱逐活跃锁与孤儿键泄漏。
- 修复 `sql_query` 在多表逗号连接（`FROM t_a a, t_b b`）、大写表名（`JOIN T_B`）及子查询/CTE 下的按需表加载识别，并修复 `_get_or_build_sqlite_db` 在 `table_sha_map` 缺省键时的摘要回填。

## 1.1.1 修订

- 收敛全量 13 张企业主数据关系表（新增 `service_channel_catalog`、`user_tag_catalog`、`user_tag_enum_values` 与 `handle_capability_catalog` 处置能力安全契约表）。
- 修复按请求重建 `session.storage` 包装器时的 `_CatalogCache` 作用域推导、指针缓存统计与 LRU 均衡淘汰，并按 `(bundle_id, table_revisions_digest)` 缓存内存只读 SQLite 实例，避免重复 `sql_query` 重建整表。
- `IssueUniqueGuard` 启用 `UNEXPIRED_EVICTION_GUARD`（索引容量提升至 65,536，仅优先清理已过期键，严禁静默驱逐未过期活跃幂等锁），并在 `catalog_unique_guard` 与 `catalog_admin` 中支持显式 `PURGE_EXPIRED`。
- `ROLLBACK` 支持可选 `expected_seq` 乐观锁，并防止大体积 `EXPORT_SNAPSHOT` 在 Tool 模式下三倍重复序列化。
