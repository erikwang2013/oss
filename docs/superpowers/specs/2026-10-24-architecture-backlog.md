# 架构级非目标 backlog（Level C / 数据面滚动 / 账户 / M8 多节点 / M3 shrink）

> 状态：**设计 backlog**。v1.17.0（2026-10-24）已发布，落地账户 MVP、
> M8 运行态 fencing epoch、DP-0 数据面版本握手与 AP 跨账户/SourceVpce 证明；v1.16.0 已落地
> LC-0 来源校验与 M8 单例任务 leader 门控。以上均为部分切片，完整 Level C / 数据面滚动 /
> 多租户 / M8 多节点仍未实现；**M3 shrink 4→3 已交付**（v1.20.0 离线
> plan/apply/verify/commit/rollback + §15.2 loopback e2e），单机→集群仍为重新灌入。
> 证据见验收记录 §12–§15；本文不是发布承诺。
>
> **2026-10-27 更新（v1.20.0，验收记录 §14）**：Wave2 已交付三项切片——
> ② DP-2 mesh gRPC **入站** TLS 物料热轮换 + 真实滚动 e2e（同版本 3 节点 116/0、v1.13.1 旧
> 二进制 64/0/4）；③ 账户/成员写路径改走 Raft（7 个 level-3 命令，按 username 自然键）；
> ⑤ 缩容 topology v4 + 离线 `apply/verify/commit/rollback`（v4 只在 commit 写，作回退防线）。
> 仍未实现：Level C 双向混写与 v1.13.2 补丁线、M8 多节点运行时（lease/takeover/一致读/故障切换）、
> 软字节配额与跨账户共享、AP 真实 PrivateLink 身份、缩容 4→3 loopback e2e 与单机→集群。
>
> **2026-10-28 更新（v1.20.1）**：AC-2 软字节配额已落地只读用量端点
> `GET /accounts/{id}/usage`（只告警不阻写，硬字节配额仍为非目标）；M3 shrink 4→3 已补上
> 真实进程 loopback e2e（86/0/0）。证据见验收记录 §15。其余目标仍按本文未实现。
>
> **2026-10-28 更新（v1.21.0）**：main 已合入 M8-3 控制台一致读
> （`?consistent=1` + `x-oss-applied-index`）、账户管理员 UI、滞后 follower 的
> `attach_member`/`set_member_status` 追赶、e2e_m9 的 S9 三条断言（实跑 64/0/1）；
> tier 直读/归档绑定源整对象 SHA-256（C1–C4）与 AP 端点静态 registry（注册断言，
> Slice A）也已合入。v1.13.2 旧端曾补齐 LC-2「识别但拒绝」桩与 leader 侧 feature 闸
> （该分支已于 2026-10-29 删除，不随 v1.21.0 发布）。仍缺：Level C 三二进制 e2e/发布文档、M8-2 运行态实时复制、
> 硬字节/对象数配额、真实 PrivateLink 身份、单机→集群工具化。
>
> **2026-10-29 更新（v1.22.0）**：Level C **v1.20.1 ↔ v1.21.1** 控制面
> 混版已验证（专项 147/0/0，旧端无需补丁；v1.13.1 不再支持）；Batch Delete e2e、AP HTTP
> 信任链 E2E、follower 权限追赶、tier flake 修复与 `tier-audit`、升级 preflight、单机→集群
> re-ingest、桶配额并发修复均落地。硬字节/对象数配额与 M8-2 仍为里程碑（本波不实现）；
> AP 动态 registry（Slice B）需 feature level ≥8（4=jobs、5=inventory、6=JobPurge、7=租约/恢复已占用），暂不排期。
>
> **2026-10-30 更新（v1.24.0，M8-2 feature 4/5）**：v1.23.0 发布 jobs/job_tasks/
> tier_restores（Restore 受理行）复制，作为 **feature level 4**（`FEATURE_LEVEL_4`）；
> v1.22 及更早二进制 advertise ≤3，混版窗口内 leader 生效级别压回 3、Job* 在 append 前
> 被拒（`check_feature`）。**inventory 复制 remediation 后改为 feature level 5**
> （`FEATURE_LEVEL_5`/`MAX_FEATURE_LEVEL=5`，inventory_runs/inventory_cursors/
> inventory_incremental）：v1.23.0 已 advertise 4 但不认识 Inventory*，level 4 挡不住旧
> 解码器；因此启用 feature 5 前必须把全集群换到含 level-5 的二进制并移除/升级 v1.23.0
> 及更早节点，再显式配置 `[raft].feature_level=5` 并逐节点重启。feature 4 窗口仍只覆盖
> Job*（v1.22 及更早 advertise ≤3）；v1.20.1 Level C 窗口（feature ≤3）不包含 feature 4/5。
> 快照格式仍是 OSSCTL3（`m8.runstate` 已携带这些表）。
>
> **2026-10-31 更新（v1.25.0，性能/安全硬化 + feature 6）**：全对象 GET 改为流式直出
> （EC 按 64 KiB 块、加密按 unit 解密、旧 parts 按文件块；Range 仍有界缓冲）；列举增加
> 每节点键缓存与在途 MPU 索引（`OSS_KEY_CACHE_*`，超限回退扫描）；EC 分片写改为并行；
> 审计改为有界异步批量队列（serve 专属，满队列丢弃计数）；**feature level 6 交付
> `JobPurge` 终态作业保留**（`OSS_JOB_RETENTION_DAYS` 默认 30 天，leader 每小时分批，
> 只删终态并清 runstate 引用，全 peer ≥6 才可用）。同时合入授权/DoS/运维审计修复。
> 仍缺：tier restore 后续状态与 schedule lease/takeover、硬字节/对象数配额、真实
> PrivateLink、AP 动态 registry（升到 level 8）、完整数据面滚动升级。
>
> **2026-10-31 更新（v1.26.0，feature 7 + 租户/数据面）**：**feature level 7 交付
> tier restore 后续状态复制与调度租约 acquire/renew/takeover**（`TierRestore*`/
> `ScheduleLeaseAcquire`，3-voter 收敛/接管测试；快照 OSSCTL3 无迁移）；**硬字节/对象数
> 配额**（写入预留、删除释放、30s/60s 采样；Raft 配置 API 暂 501）与 **legacy 账户
> 规范化 worker** 交付；流式 GET 远端分片批量读、MPU 索引 TTL、`JobPurge` 保留索引、
> 审计丢弃指标、复制 Tag/And 过滤与 256 KiB 分块限速落地。仍缺：Raft 硬配额配置命令、
> follower Restore 清理的即时 fencing、Level C 双向混写/数据面滚动、跨版本 MPU、
> AP 动态 registry、真实 PrivateLink、单机→集群工具化、Raft 日志/快照增量存储。
>
> **2026-10-31 更新（v1.27 wave-3，架构切片）**：Level C 交付 **Ext 类型能力协商**
> （握手头 `x-oss-raft-ext-types`、leader 在 append 前按 `REGISTERED_EXT_TYPES` 与全体
> voter/learner 宣告集拒绝、成员变更 preflight；生产注册表仍为空）与**在途 MPU 的 CMK
> 引用**（`cmk scan --json` 的 `mpu_references`，删除守卫计入）；任意双向混写仍未支持。
> 数据面交付 **wire-1 UploadPart 有界回退**（v1.16+；≤v1.15 无 MPU RPC，仍不支持）。
> AP 交付可插拔 `EndpointIdentityVerifier` + 可信反代实现
> （`OSS_AP_ENDPOINT_VERIFIER=trusted-proxy`）；AWS PrivateLink/mTLS 端点身份未在本机
> 证明，mTLS/attested-proxy 为选定下一片。Raft 快照 **>256 KiB 分块存储**（旧整行快照
> 透明读回）；日志条目仍每条一行 JSON，压缩/分段为选定下一片。CMK 激活仍为不归点，
> `cmk rewrap` 只覆盖同一 CMK 的版本内重加密。
>
> **2026-10-31 更新（v1.27 wave-4，存储/身份/运维）**：Raft 日志交付 **压缩 + 分段**
> （≥1024 B entry 存 `z1:`+base64；append 事务内把连续 ≥256 条压成
> `raft_log_segment`，读/truncate/purge 透明合并/切分；旧明文行照常读）。这是**单向磁盘
> 格式**：新二进制写过新日志后旧二进制无法读取，停写蓝绿升级、写后不回退。AP 交付
> **attested-proxy 端点身份**（可信网段内终止 mTLS/PrivateLink 的代理签 HS256 短期 JWT，
> 服务端验签+时效+vpce 匹配；evidence=`attested-proxy`），真实 AWS PrivateLink API 与
> mTLS 证书→端点映射仍需证书/端点注册表。运维交付 **v1.16 数据面下限/MPU 排空 preflight**、
> `blue-green-preflight.sh` 只读闸门与 `oss-server --version`。仍缺：CMK→legacy 迁移、
> 任意双向混写、≤v1.15 MPU、真实 PrivateLink/mTLS、日志格式的 feature 门控（当前按
> 停写蓝绿约束）。
>
> **2026-11-01 更新（v1.28.0 wave-5，升级/身份/存储/配额加固）**：Raft 日志新增
> `raft_meta.raft_log_format` 标记（缺失/`1`=旧格式、`2`=压缩/分段；更高/不可解析
> fail-closed；v1.27 无标记库在 open 时按 `z1:`/分段补写 2），append 事务内最多两段
> 有界压缩（最新连续段 + 一段更旧区间），20k entry soak 通过。M8 follower 发起的
> `TierRestoreDelete` 不再以 term 0 盲删，改用 applied 行自身 `fence_term`；新增
> 3-voter 故障切换演练。AP 新增直连 `mtls`（rustls 叶证书 SHA-256→vpce/vpc/account，
> `OSS_AP_MTLS_ENDPOINTS`）与 `aws-api`（EC2 DescribeNetworkInterfaces/DescribeVpcEndpoints，
> SigV4、源 IP+TTL 缓存、fail-closed、要求客户端源 IP 保留；真实 AWS 验收仍未执行）。
> CMK 新增离线 `cmk rewrap --to-legacy sse-s3|sse-kms --apply` 全量重加密（在途 MPU/桶默认/
> 缺目标 provider 拒绝；不删 CMK；meta-only 仍不可能；`[cluster]`/`[stretch]` 离线拒绝，
> 无在线路径）。Level C 新增顶层 `read_only` 只读排空（写 503 + `x-oss-read-only: 1`；
> 旧二进制无开关，混版须从 LB 移除）。JWT 新增 `jwt_previous_secrets` 多密钥轮换
> （≥32 B/去重/异于 `jwt_secret`；登录限流与审计仍节点本地）。运维新增真实 v1.26.0→当前
> 蓝绿 e2e（22/22 PASS）、`mpu-drain.sh`（自检 43/0）、单机→集群双回环 e2e（6/6 PASS）；
> 混合 v1.16 MPU e2e 已编写但未执行。feature 9 交付 opt-in 严格硬配额：
> `AccountUsageReserve/Release/Adjust` 复制账户用量账本（`account_usage_ledger`，OSSCTL3
> 快照携带），`[quota].strict=true` 后 Put/Complete/Copy 预留、删除/失败释放或校准；默认
> 仍是有界陈旧本地缓存。严格模式为保守口径：首次触达按 leader 本地缓存播种（最旧 60s）、
> 未知长度 Put 写后校准可短暂超额、版本定向/SSE-C 删除不释放、预留后崩溃留账、命令非幂等
> 且结果不明 fail-closed 不重试；会多记/阻塞，需人工对账。仍缺：集群在线 CMK→legacy
> 迁移、真实 AWS PrivateLink 验收、严格配额账本的自动对账/收敛、集群级登录限流/审计、
> 任意双向混写、≤v1.15 MPU、混合 v1.16 MPU e2e 执行、Raft 日志格式 feature 门控。
>
> **2026-11-01 v1.28.1 补丁**：CI 安装 `protobuf-compiler`，最小配额夹具兼容缺
> `users` 表，收紧 AWS 端点测试与 mixed-MPU shell 局部变量，裁剪历史计划/SDD 文档。
> **v1.28.2 补丁**：修复 v1.28.1 CI 暴露的桶配额并发测试夹具（并发下 r-0 不一定是
> 成功桶，改为复用实际成功的桶名）。**v1.28.3 补丁**：OLAP 变换对流式请求体超限同时
> 识别 `BodySizeLimitExceeded` 与 `LengthLimitError`，返回 400 `EntityTooLarge` 而非
> 500。**v1.28.4 补丁**：仅测试稳定性——等待 apply 后的异步 AP/OLAP 缓存重载，避免
> 慢盘 CI 的时序失败。**v1.28.5 性能/CI 加固**：DeleteObjects 请求级授权预加载；
> 对象/版本列表批量并发 meta 读与集群 peer fan-out；健康/指标探测并发；复制积压与
> 审计过滤索引；aether ingest 信号量限流；sync 直接流式发送 tee（不再整对象进内存）；
> CI rust-cache、超时/并发闸与 `--locked/--no-fail-fast`；新增 release prepare/check
> 脚本。无接口或数据格式变更。
>
> **v1.29.0 控制面去数据库化 Phase 0/1**：xl-store `.oss.sys` 保留命名空间、控制对象
> CAS/单调 fencing/持久化锁 token/提交证书与 quorum 读；oss-server `ControlStore`/
> `ControlTxn` 缝，`vpc_endpoints` 读写/apply/快照迁移；SQLite 仍为默认后端，
> 无接口或数据格式变更。
>
> **v1.30.0 控制面读写缝全覆盖**：访问点/OLAP、lifecycle/inventory/tier、
> buckets/bucket_policies/event_configs/replication_rules 的读写、Raft apply、快照
> 导出/安装与桶删除级联迁移到同一缝；新增集群遗留控制对象重认证工具；修复策略
> 覆盖写的 SQLite UPSERT 触发器误报；SQLite 仍为默认后端，无接口或数据格式变更。
> 
> **v1.31.0 对象控制存储后端**：opt-in `control_backend="objects"`；27 张控制表的
> 节点本地 COW B+tree、单根 CAS、盘级多数派 quorum；文件 Raft 日志/元数据/快照与
> witness；站点 LWW apply/ship/配对、outbox/审计/上传/秒传索引与用量缓存走缝；
> 离线迁移与 goldens；SQLite 仍为默认后端，无接口或数据格式变更。
>
> **v1.32.0 移除 SQLite**：对象控制根成为唯一后端；`sqlx`/SQLite、`migrations/`、旧库读取、
> `[cluster]`/`[stretch]` 与 `database_url` 移除。升级为停全部节点的一次性单向割接，使用归档的
> v1.31.0 二进制执行 `control-migrate`；首次新写入后无反向写入器。本文历史章节中的 SQLite 与
> `[cluster]`/`[stretch]` 表述仅适用于 v1.31 及更早版本。
>
> **v1.34.0 修复与安全加固**：SSE-C 改为每对象 DEK 由客户钥包裹（读侧兼容旧记录；旧二进制
> ≤v1.33 无法解码新记录）；控制台全量替换页与加密弹窗加载门控、上传面板目标桶与失败复位、
> 登出清缓存、错误展示、可访问性与深链修复；多盘 `write_meta` 0 翻转返回 `QuorumUnmet`、
> 本地多盘翻转后目录 fsync、MPU 暂存保护、同 part `UploadPart` 并发串行化、展平键名超
> 255 字节返回 400 `InvalidArgument`、fsck 修复计数修正、桶策略 `null` 清除；Docker 构建
> 补 `vendor/`；`cluster-shrink`/`rebalance` 文档标注停用，集群数据面 commit 发送显式 flip 集。
>
> **v1.34.1 发布元数据与文档**：三个 crate 补齐 crates.io 发布元数据（description/repository/
> homepage/keywords）与 workspace 路径依赖版本锚点；`release.sh` 同步校验 `Cargo.toml` 两处版本；
> README、安装页与站点补充 crates.io 安装说明，割接 runbook 链接改指 `dev` 分支。无 API、Wire、
> 配置或数据格式变更。
>
> 基线：v1.17.0（2026-10-24），Wave2 切片见验收记录 §14（v1.20.0，2026-10-27）；非目标原文见
> `docs/superpowers/specs/2026-10-23-capability-gaps-acceptance.md` §11.3。
> 口径：每项给「现状证据 → 真正阻塞点 → 最小可行切片（MVP）→ 明确非目标 → 接口 →
> 安全包络 → 测试 → 粗估」。粗估为 1 名熟悉本仓库的资深工程师 + 测试，**±50%**，
> 不含前端、文档、发布工程。

## 0. 总览

| # | 项目 | 代码现状（诚实结论） | MVP 体量 | 主要依赖 | 风险 |
|---|---|---|---|---|---|
| 1 | Level C 任意双向混合版本 | Level B 单向窗口仍在；OSSCTL2/3 已实现；v1.20.1↔v1.21.1 控制面混版已验证（147/0/0）；v1.13.1 旧端不再支持；Ext 类型协商（`x-oss-raft-ext-types`、leader append 门、成员 preflight）与在途 MPU CMK 引用已交付；v1.28 新增 `read_only` 只读排空（旧节点仍须 LB 摘除）与离线 `cmk rewrap --to-legacy`（仅 standalone）。生产 `REGISTERED_EXT_TYPES` 仍为空，完整双向混写与数据面滚动仍缺 | 6–10 人周 | 生产 Ext 类型、集群在线 CMK 迁移、数据面滚动 | 高 |
| 2 | M3/M4 数据面滚动升级 | DP-0/1/2/3 已交付（握手+混版读矩阵、mesh 入站 TLS 热轮换、cutover 来源校验）；跨版本 MPU 支持 v1.16+（wire-1 有界回退 / wire-2 流式），≤v1.15 无 MPU RPC 不支持；全操作混版写窗口仍缺；混合 v1.16 MPU e2e 已编写但未执行 | 4–8 人周 | 混版写语义、停写蓝绿 runbook | 高 |
| 3 | 完整多租户账户体系 | AC-0..AC-3 + 软/硬字节与对象数配额 + 管理员 UI + canonicalization worker 已交付；默认硬配额仍为本地 30s/60s 有界陈旧；Raft 配置命令与动态 VPC 端点命令已在 feature 8 交付；feature 9 交付 opt-in 复制用量账本（`[quota].strict=true`、全 peer level 9、OSSCTL3 快照），Put/Complete/Copy 预留、删除/失败释放或校准。严格模式保守：首次触达播种最旧 60s、未知长度写后校准可短暂超额、版本定向/SSE-C 删除不释放、预留后崩溃留账、命令非幂等不重试；会多记/阻塞至人工对账 | 1–2 人周（自动对账/收敛） | 账本自动对账、精确存量迁移 | 中高 |
| 4 | M8 多节点控制面 | 11 表 + 账户两表已随 Raft 复制；feature 4/5/6/7 分别交付 jobs/Restore 受理、inventory/lifecycle 游标、JobPurge、tier restore 后续状态与调度租约；快照 >256 KiB 已分块（旧整行透明读）；日志 ≥1024 B 压缩、连续 ≥256 条分段；v1.28 增加 `raft_log_format` 标记/旧区间两段有界压缩、follower restore 按 applied 行 `fence_term` 收口与 3-voter failover drill；完整滚动故障切换演练仍缺 | 0.5–1 人周 | 既有 feature 7 命令 + 快照存储 | 中 |
| 5 | M3 shrink / 单机→集群 | shrink 4→3 已交付：topology v4 + 离线 plan/apply/verify/commit/rollback + loopback e2e（验收 §15.2）；单机→集群仍为离线重新灌入（`scripts/single-to-cluster.sh` plan/resume/verify，只迁当前版本，不是拓扑转换）；v1.28 补双回环 plan/copy/verify/resume e2e（6/6 PASS），原地转换不工具化 | 不排期 | 停机全量重新灌入 | 极高（若做原地转换） |

---

## 1. Level C：任意双向混合版本升级

### 1.1 现状与证据（2026-10-31 wave-3 复核）

- 控制面兼容层定义 **wire 1↔2、feature 1↔8**：`crates/oss-server/src/raft/compat.rs`
  （`WIRE_VERSION=2`、`MIN_COMPAT_WIRE_VERSION=1`、`FEATURE_LEVEL_3..8`、
  `MAX_FEATURE_LEVEL=8`）；生效级别取当前
  term voter+learner 的 feature 最小值（`effective_feature_level`）；激活标记只升不降
  （`bump_activation_tx`），启动守卫拒绝 marker 高于二进制或配置（`guard_startup`）。
  feature 4 是 M8-2 jobs 复制；v1.22 及更早二进制 advertise ≤3，混版窗口内 leader
  生效级别被压回 3，`check_feature` 在 append 前拒绝 Job*。feature 6 是终态作业保留
  `JobPurge`；v1.24.0 及更早二进制 advertise ≤5，全 peer 升级前 effective 停在 5。
  feature 5 是 inventory
  运行态复制；**v1.23.0 已 advertise 4 但不认识 Inventory***，因此必须用 5 门控，
  否则旧节点会解码失败/apply 中断。feature 7 是 tier restore 后续状态/调度租约，
  feature 8 是 `AccountHardQuotaSet` 与动态 `VpcEndpoint*` 命令；每一级都需全 peer 先换到
  能解码该变体的二进制。旧解码器不识别这些变体，绝不能让其收到。这是
  Level B 的单向窗口，旧端能力上限不变。
- 快照封套已实现 **OSSCTL1/2/3**：`SNAPSHOT_FORMAT=3`（`data.rs:33`），编码按
  `max(激活级别, 数据要求)` 选格式（`data.rs:1196-1230`）。V2 载荷冻结；V3 增命名扩展区
  （`m8.runstate`、tenancy）。行结构全部 `deny_unknown_fields`，未知表/字段/扩展在任何写
  之前整包拒绝（`data.rs:18-21,1097-1134`）；`install_tx`（`data.rs:632`）不再静默忽略。
- 控制命令 `deny_unknown_fields`（`command.rs:18,28,43,60`），`min_feature_level()` 对
  结构化生命周期返回 2、对 `Ext` 与账户/成员命令返回 3、对 Job*（JobBatch/JobUpsert/
  JobTaskUpsert）返回 4、对 Inventory*/Lifecycle* 返回 5、对 `JobPurge` 返回 6、对
  `TierRestore*`/`ScheduleLeaseAcquire` 返回 7、对 `AccountHardQuotaSet`/`VpcEndpoint*`
  返回 8；v1.13.1/v1.22/v1.23.0 旧解码器遇到未知变体/字段会整条拒绝。
  命令上限 24 MiB（`raft/mod.rs:65`）。
- `raft/store.rs` 的 D6 路径接受 OSSCTL1/2/3（`store.rs:926`），未知扩展 fail-closed；
  旧版 KV 快照仍被拒绝。
- LC-0 来源闸门已落地：导出封套带 `snapshot_format`/`wire_version`/`feature_level`/
  `activation_level`/`source_build`（`cutover/export.rs:27-52`），`verify_export`
  （`export.rs:139`）在 cutover/force-recover 动数据前校验格式、wire 与级别。
- 数据面 `xl.meta` 是 `FORMAT_VERSION=1` 的 msgpack，字段只增 `Option` + `#[serde(default)]`
  （`crates/xl-store/src/meta.rs:15,62`）；旧解码器跳过未知字段，所以**新写旧读**在纯元数据
  层面通常可行。但 CMK 是例外：`EncryptionRecord` 的 `key_id` 形如 `cmk:<name>:k<n>`
  （`meta.rs:315-333`、`kms.rs:278-290`），v1.13.1 只认 `file`/`k` 前缀的 key id，CMK 对象
  在旧二进制上 **fail-closed 不可读**；旧二进制重写 `xl.meta`（如定向删版本）还会丢掉它不
  认识的字段（`part_sizes` 丢失只会让 partNumber Range 降级，不丢数据；CMK 则是硬失败）。
- 升级口径：**CMK 激活 = 不归点**，回滚只能在激活前；完整步骤与回滚条件见
  README「升级与回滚」。含 Level B 数据的环境只能由能写 OSSCTL2/3 的新二进制快照/切档。
- **Level C 剩余（2026-11-01 wave-5 复核）**：v1.20.1 ↔ v1.21.1 控制面混版已验证
  （专项 147/0/0；旧端 v1.20.1 无需补丁；v1.13.1 旧端不再支持）。Ext 类型能力协商
  已交付：节点在握手中宣告 `x-oss-raft-ext-types`，leader 在 append 前按
  `REGISTERED_EXT_TYPES` 与**全体当前 voter/learner** 的宣告集双重校验，成员变更
  preflight 拒绝不宣告已注册类型的节点。但生产 `REGISTERED_EXT_TYPES` 仍为空，
  完整「旧端只读 + 新 leader 协调写」的双向混写未做；数据面滚动、CMK 降级 e2e、
  回滚矩阵仍缺。v1.28 起 `oss-server cmk rewrap --to-legacy sse-s3|sse-kms` 可把 CMK
  对象全量重加密回 legacy provider（离线、仅 standalone；`[cluster]`/`[stretch]` 拒绝），
  但 meta-only 降级仍不可能（见 §1.3 LC-3）；`read_only` 只读排空已交付，旧二进制无此
  开关，混版窗口仍须由 LB 摘除旧节点。
- **注意 v1.20.1 Level C 窗口不包含 feature 4/5**：jobs/tier_restores 复制只在
  feature 4、inventory 复制只在 feature 5 启用。启用 4 前必须全集群升级到含 level-4
  的二进制并移除/升级 v1.22 及更早节点；启用 5 前必须移除/升级 **v1.23.0** 及更早
  节点（v1.23.0 已 advertise 4 但不认识 Inventory*）。旧节点（`deny_unknown_fields`）
  绝不能收到 Job*/Inventory*；混版期间 leader 生效级别不足，对应命令在 append 前被拒。

### 1.2 关键结论：已发布的 v1.13.1 不能成为 Level C 的一端

Level C 要求「旧二进制读到新数据并继续作为 voter」。但 v1.13.1 已经发布，它的
`ControlCommand` 解码器（`deny_unknown_fields`）和 OSSCTL1 快照解码器**不可能事后获得新
变体/新表的解码能力**。因此只有两条路：

1. **兼容补丁线**：基于 v1.13.1 发布 v1.13.2（只加解码器与安全默认值，不加新功能），
   作为 Level C 的「旧端」。补丁仍宣告 wire 1/feature 1；遇到新数据降级为只读或拒绝，
   但必须能安全启动、参与选举、应用日志。
2. **不承诺 v1.13.1**：Level C 定义为 v1.15+ 与后续版本之间的双向窗口，v1.13.1 仍按
   Level B 单向处理。

这是产品/发布决策，不是纯代码问题。2026-10-29 起本仓按**路线 2**执行：v1.13.1 不再作为
Level C 的一端，窗口从 v1.20.1 起（已实测 v1.20.1 ↔ v1.21.1 147/0/0）；v1.13.2 兼容补丁线
已删除，不再维护。

### 1.3 最小可行切片

- **LC-0 跨版本闸门（3–5 天）**：导出封套增加 `snapshot_format`、`wire_version`、
  `feature_level`、`source_build`；`verify_export` 与 `force_recover` 在动数据前校验：
  来源 snapshot format 本机可解码、来源 feature ≤ 本机 `MAX_FEATURE_LEVEL`、来源 wire 可读；
  `--force-recover` 对不兼容导出直接拒绝，不做「先清空再失败」。**无 regret，先做。**
- **LC-1 OSSCTL2 + feature 3（3–4 人周）**：新封套 `OSSCTL2`（格式号、表清单、每表行版本、
  扩展区）；新二进制双读 OSSCTL1/2；**编码选最低公共格式**：集群中仍有仅 OSSCTL1 的 peer
  时只写 OSSCTL1（并继续拒绝 level-2 数据），全员 feature ≥3 后才允许 OSSCTL2。
  `MAX_FEATURE_LEVEL` 升到 3；旧节点不认识 3，`effective_feature_level` 自动压回 2——
  这正是门控，不需要新机制。补丁线 v1.13.2 需带 OSSCTL2 解码器。
- **LC-2 命令演进契约（1–2 人周）**：新语义只加新变体并标 level 3；禁止改旧变体字段；
  补丁线为每个新变体提供「识别但拒绝执行」的桩（返回 `FeatureUnavailable`），保证旧节点
  不会因为解码失败而退出 Raft。为未来变体保留 `Ext` 变体（payload 带 type id），避免每加
  一个命令就再发一次补丁。
- **LC-3 CMK 降级：激活是不归点（v1.28 提供显式离线迁移，仍无 meta-only 方案）**：
  DARE 单元 AAD 绑定 `key_id`（`crypto.rs`），只改 `EncryptionRecord` 的
  `key_id`/`wrapped_dek` 在密码学上无法让 pre-CMK 二进制解开旧密文；不提供明文/不安全
  降级。`oss-server cmk rewrap` 默认只把**同一 CMK** 的旧版本重加密到该 CMK 当前版本
  （重读明文、重新加密、翻 meta）；v1.28 起 `--to-legacy sse-s3|sse-kms --apply` 可把
  引用该 CMK 的对象版本**全量重加密**为 legacy provider（`sse-s3` file key，或 `sse-kms`
  默认环当前 `k<n>`）。迁移在扫描/写入前 fail-closed：仍有在途 MPU、桶默认加密指向该
  CMK、或目标 provider 未配置都拒绝；每个版本独立重加密，绝不自动删除 CMK。
  `[cluster]`/`[stretch]` 部署的离线 rewrap 会拒绝（分片放置需在线拓扑），当前没有在线
  legacy 迁移路径。回滚到 pre-CMK 二进制：停写 → 逐节点 `cmk scan --json`（对象版本 +
  在途 MPU + 桶默认引用；MPU 先 Complete/Abort、桶默认切到目标 provider）→
  `cmk rewrap --to-legacy ... --apply`，或把对象迁移到新集群（单机→集群离线重新灌入）→
  引用归零后 `cmk delete`。meta-only 降级仍不可能；未完成迁移前只能保持新二进制
  （forward-only）；**绝不删除 CMK「强制」降级**（会留下不可解对象）。
- **LC-4 回滚矩阵与演练（1 人周）**：把下表固化成 `docs/` + e2e 断言；每个格必须可执行、
  可观察、有明确报错。已固化：`tests/e2e_m9_rollback.sh`（真实进程，旧端 = v1.20.1）
  覆盖 marker 1/2/3/4、导出封套 wire/feature/snapshot_format 拒绝、激活后回滚必须保留
  `[raft].feature_level=3`，以及显式 CMK 写→轮换→`cmk scan`/`cmk rewrap`→旧/新二进制读回
  （旧端 v1.20.1 自带 CMK 读路径，不代表 pre-CMK 旧端可读）。

### 1.4 明确非目标

- 不做 v1.x ↔ v2.x 跨大版本；不自动把 OSSCTL2 降级回 OSSCTL1（只允许空集群/新集群）。
- 不做「旧二进制写新数据」：Level C 的旧端最多只读；写仍由新 leader 协调。
- 不做 CMK→legacy 的自动/隐式 rewrap；v1.28 的 `--to-legacy` 是显式、离线、逐版本操作
  （仅 standalone），不做明文/不安全降级；pre-CMK 旧端只能读非 CMK 数据。
- 不做无补丁线的「任意双向」承诺（见 1.2）。

### 1.5 接口

- `raft/data.rs`：`SNAPSHOT_FORMAT_MAX=3`（当前 `SNAPSHOT_FORMAT=3`）、
  `encode_snapshot_with(format, data)`、`decode_snapshot` 返回
  `(format, ControlData, extensions)`；`schema_meta` 增加 `snapshot_format`
  （只升不降，独立于 feature level）。
- `raft/compat.rs`：当前 `MAX_FEATURE_LEVEL=8`（LC-1 引入时是 3）；
  `FEATURE_OSSCTL2=FEATURE_LEVEL_3` 与能力查询 `supports(feature)`；`/status` 输出
  `snapshot_format` 与每 peer 的 feature。
- `cutover/export.rs`：`ExportFile { format, kind, version, snapshot_format, wire_version,
  feature_level, source_build }`；`verify_export` 变成纯函数 + 显式 `CompatPolicy`。
- CLI：`oss-server cmk scan|rewrap|delete|trash`（逐节点/离线）、只读
  `scripts/upgrade-preflight.sh` 与 `scripts/blue-green-preflight.sh`、`raft-export`。

### 1.6 安全包络与回滚矩阵

| 已发生状态 | 旧二进制能否启动 | 允许的回退动作 | 禁止 | 数据风险 |
|---|---|---|---|---|
| marker=1，无 Level B 行 | 能（库内无 `schema_meta.raft_feature_level` 行；配置不写 `[raft].feature_level`） | 换旧二进制重启 | 无 | 无 |
| marker=2，有结构化生命周期行 | **不能**（`guard_startup` 拒绝 marker 高于配置/二进制上限；v1.20.1 需保留 `feature_level≥2`） | 保持新二进制；或恢复升级前 DB 备份 | 直接换旧二进制 | 恢复备份会丢升级后写入 |
| marker=3 / 已写 OSSCTL3 快照 | **v1.20.1 能**：同库直接启动可读，`raft-force-recover` 可安装 OSSCTL3 导出；窗口外（v1.19 及更早）不能 | 保持 v1.20.1+；或新集群重灌 | 用低于 marker 的 `feature_level` 启动（R8 拒绝）；向窗口外二进制加载 | 快照不可降级到窗口外 |
| 有 CMK 对象/桶默认值 | **pre-CMK 旧端不能**：能启动，但 CMK 对象 fail-closed（DARE AAD 绑定 `key_id`） | 保持新二进制（forward-only）；或停写→逐节点 `cmk scan --json` 归零（含在途 MPU）→`cmk rewrap --to-legacy`（仅 standalone）或迁移到新集群→`cmk delete` | 删除 CMK「强制」降级；meta-only rewrap；明文降级；集群离线 `--to-legacy` | 未迁移对象在 pre-CMK 端不可用；误删 CMK 会留下不可解对象 |
| 已写 OSSCTL2 快照 | **能**（v1.20.1 可解码/加载；Level B 之前不能） | v1.20.1+ 加载；或新集群重灌 | pre-Level-B 旧二进制加载 | 快照不可降级到 Level B 之前 |
| 成员变更后 | 不能（wire<2 被 `check_cluster_uniformity` 拒） | 保持新集群 | 旧二进制加入 | 成员表不可回退 |

统一规则：**任何降级都先停写、快照、跑 preflight；preflight 非零退出即中止**。
有 CMK 对象/桶默认值时还必须先逐节点 `cmk scan --json` 使对象版本、在途 MPU 与桶默认
引用全部归零；未完成前只允许保持新二进制。

上表的可执行证据是 `tests/e2e_m9_rollback.sh`（旧端 = tag v1.20.1，新端 = 工作树二进制；
每格打印 PASS/FAIL，导出拒绝格另断言目标库零改动）。LC-3 已定案：**CMK 激活是不归点**——
DARE AAD 绑定 `key_id`，meta-only rewrap 不可能让 pre-CMK 二进制读出 CMK 数据；
`cmk rewrap` 默认在同一 CMK 内做版本升级，v1.28 的 `--to-legacy` 会完整重写数据分片到
legacy provider（不是只换信封，且仍非 meta-only），但仅离线/standalone。回退见 §1.3。

### 1.7 测试与粗估

- 单元：OSSCTL2 编解码、旧行缺字段、未知表/扩展区保留、feature 3 门控、rewrap 三态一致。
- 集成：`tests/e2e_m9_rolling.sh`（v1.13.1 历史滚动基线）+ `tests/e2e_m9_rollback.sh`
  （Level C 窗口 v1.20.1 ↔ 新：回滚矩阵、导出封套闸门、激活后回滚、同一 CMK 的
  rewrap 读回——旧端 v1.20.1 自带 CMK 读路径，不代表 pre-CMK 旧端可读）。
- 故障：旧 follower 落后时新 leader 提交 OSSCTL2 快照；补丁端解码失败必须留在集群而不是退出。
- 粗估 6–10 人周，风险高（补丁线发布与双解码是主要不确定项）。

---

## 2. M3/M4 数据面滚动升级

### 2.1 现状与证据（2026-10-28 复核）

- **DP-0 数据面握手（v1.17.0）**：`NodeHealth` 新增 `data_wire_version=5`、
  `topo_epoch=6`、`topo_hash=7`、`drives=8`、`maintenance=9`
  （`crates/xl-proto/proto/oss.proto:81-85`）；`xl-store::mesh_gate` 按操作类放行，
  未知 wire/拓扑不一致 fail-closed（503 `peer_incompatible`，
  `crates/oss-server/src/raft/routes.rs:273`、`state.rs:475-485`），状态/metrics 暴露
  degraded/incompatible peers（`router.rs:529-614,835-870`）。
- **DP-1 混版读矩阵（v1.19.0）**：V1 排他 marker 对 legacy peer 改发包含式并回
  `x-oss-degraded: list-marker`（`crates/xl-store/src/store/list.rs:136-224`）；
  版本列表 `require_complete` 对 legacy/不可达 503；MPU 并集回
  `x-oss-degraded: mpu-union`（`store/uploads.rs:193-297`）；placement v2 在混版窗口
  写前 fail-closed。
- **DP-2 mesh 入站 TLS 热轮换（v1.20.0）**：`Tls::mesh_server_watch()`
  （`crates/oss-server/src/tls.rs:233`）+ `serve_tls_watch`
  （`crates/xl-client/src/lib.rs:1866`）每连接取当前 rustls 配置；同版本 3 节点
  116/0、v1.13.1 旧二进制 64/0/4 的滚动 e2e 已实跑（验收记录 §14）。
  `tests/e2e_dproll.sh` 覆盖同版本逐节点重启（读不断、sync 写 fail-closed、控制面继续提交）。
- **DP-3 跨版本 cutover/force-recover 守卫（v1.16.0）**：见 §1.1 的
  `cutover/export.rs:139`。
- 旧端基线：v1.13.1 已有 `ShardWrite/Read/Delete.slot/set`，分片 RPC 主体兼容；
  `ListUploadsLocal`（`oss.proto:19`）与 `ListReq.include_deleted/marker_exclusive`
  （`oss.proto:55-59`）是后续新增，语义差异由 DP-1 门控。
- **跨版本 MPU（v1.16+，2026-10-31）**：wire-2 属主走流式 `UploadPart`；wire-1 属主走
  **有界回退**（调用方预落盘、限长并核对 MD5 后经同一 RPC 转发；v1.16.0 起线格式未变），
  Complete/ListParts/Abort 与遗留裸 UUID `upload_id` 的归属发现/完成重放已交付。
  **≤v1.15 没有 MPU RPC，不能支持**（`Unavailable` fail-closed）。暂存区仍节点本地，
  升级/降级前必须 Complete/Abort/排空所有在途 MPU；`upgrade-preflight.sh
  --require-no-mpu --health-json <保存的 /health/cluster>` 用于强制门槛
  （`data_wire_version >= 2`、`data_plane_compatible: true`）。
- **仍缺**：跨版本数据面的全操作写窗口仍按 fail-closed/维护窗口执行，
  `tests/e2e_m9_rolling.sh` 只覆盖控制面双二进制滚动。`xl.meta` 旧节点重写仍会丢
  未知字段（`part_sizes`、新 tier/加密字段），需按 DP-1 矩阵逐操作验证。

### 2.2 最小可行切片

- **DP-0 数据面能力握手（1–2 人周）**：给 `NodeHealth` 加 `data_wire_version`、
  `placement_epoch`、`slot_map_hash`（proto3 加字段，旧端忽略）。新协调者按 peer 能力门控：
  - `marker_exclusive` / `include_deleted` 只发给 `data_wire ≥2` 的 peer；否则 V1 续页退回
    包含式并在响应头标 `x-oss-degraded: list-marker`，版本列表（依赖 `include_deleted`）
    直接 503，避免漏 marker 的静默错误。
  - `ListUploadsLocal` 对旧 peer 保持现有「少一路并集 + 告警」，但响应头标
    `x-oss-degraded: mpu-union`；`max-uploads` 的一致性要求由调用方决定。
  - 未知/握手失败默认按 1（与 Raft `parse_wire` 同款保守策略）。
- **DP-1 混跑操作矩阵（1 人周）**：把每个数据面 RPC/高层操作按 old→new、new→old 标注
  「兼容 / 降级 / fail-closed」，固化成测试表；重点：PUT 分片、EC 重建读、版本删除、
  metadata copy、MPU 分片/完成、ListObjects v1/v2、ListObjectVersions、tier 读取。
- **DP-2 mesh TLS 热轮换（1–2 人周）**：客户端在 `AppState` 里用 `ArcSwap<TonicMesh>`，
  SIGHUP 重建并交换；服务端把 `rustls::ServerConfig` 的证书解析器换成读 `ArcSwap` 的
  `ResolvesServerCert`，`ServerTlsConfig` 本身不变，握手时取新证书。mTLS 客户端 CA 轮换需要
  可替换的 `ClientCertVerifier`（或明确要求重启）。**证书新旧重叠期**内逐节点重启仍可用，
  热轮换是锦上添花；先做客户端重建 + 服务端证书解析器即可。
- **DP-3 跨版本 cutover/force-recover 守卫（2–3 天）**：复用 LC-0 的封套字段；`force_recover`
  在清空/安装前校验来源 wire/feature/snapshot format，并把 `verify_export` 的错误原样上报。
- **DP-4 停写蓝绿 runbook（2–3 天）**：停客户端流量与旧服务 → 冷备所有数据盘与控制库 →
  新二进制在原数据目录启动 → 校验 `/health/ready` 与 `/health/cluster`
  （`data_plane_compatible: true`，所有 peer `data_wire_version >= 2`）→ 切流。
  升级前用只读 `scripts/upgrade-preflight.sh --health-json <保存的 /health/cluster>
  --strict --require-no-mpu` 排空 MPU；完整步骤与回滚条件见 README「升级与回滚」。
  本版数据面**不做逐节点滚动**；禁止与 `rebalance`/`fsck`/`heal` 并发，跨版本期间
  不发起成员变更。

### 2.3 明确非目标

- 混跑窗口内不改放置（v2/v3）、不做 rebalance、不做成员变更。
- 不承诺 ≤v1.15 的跨版本 MPU（无 MPU RPC）；v1.16+ 支持 wire-1 有界回退与 wire-2
  流式，但暂存区仍属创建节点本地，不做暂存区跨节点迁移。
- 不做跨版本 tier 直读（归档对象仍需 Restore）。
- 不做证书链在线切换而不重叠（无重叠期的信任根切换必须停写）。

### 2.4 接口

- `oss.proto`：`NodeHealth` 增字段；新增 `MeshHello`（或复用 Health）返回能力位图。
- `xl-store`：`PeerCapabilities`（进程内缓存 + TTL）、`CapabilityGate` 决定请求字段；
  不改变现有 `MeshTransport` trait 的语义，只加能力查询。
- `xl-client`：`TonicMesh::rebuild_tls(...)` 或 `ArcSwap` 包装；`serve_tls` 接受
  `ServerTlsConfig` + 可替换证书解析器。

### 2.5 安全包络

- 只允许 placement v1 混跑；EC 几何（8+4）、set 数、slot 总数必须全集群一致。
- 一次只下线一个节点；该节点 `slots` 全部 up 且 heal 完成后才继续。
- 新协调者发往旧节点的请求不得携带旧端会「理解错」的字段；宁可 503 也不静默返回不完整列表。
- 任何 CRC/checksum/解码错误立即停止滚动，不自动跳过。

### 2.6 测试与粗估

- 扩展 `tests/e2e_m9_rolling.sh`：`OSS_OLD_BIN=v1.13.1` 下做 PUT/GET/List v1/v2/版本列表/
  EC 重建（base 数据面）；MPU 段用 `OSS_OLD_BIN=v1.16.0`（最低支持线；≤v1.15 不支持）；
  停写蓝绿切换；kill 正在写的新节点；TLS 证书轮换（重叠期与热加载）。
- 单元：能力门控矩阵、降级响应头、旧 meta 重写丢字段的检测。
- 粗估 4–8 人周，风险高（旧端语义差异和历史数据形态是主要不确定项）。

---

## 3. 完整多租户账户体系

### 3.1 现状与证据（2026-10-28 复核）

- **AC-0/AC-1/AC-2/AC-3 已交付**：`accounts`/`account_members` 于
  `crates/oss-server/migrations/0005_accounts.sql` 建表（id 仍 12 位、ARN 不变），
  `account_usage` 于 `0006_tenancy.sql`；`accounts.soft_byte_quota` 由
  `db.rs:1046-1052` 补列。账户解析先查成员行、无行回落 `account_id_of(uid)`
  （`db.rs:2280-2290`、`xl-s3/src/access.rs:87-110`）。
- 账户管理员与生命周期：角色 `owner/admin/member`（`0005`），`require_manager`
  允许全局管理员或本账户 manager（`accounts_support.rs:9-31`）；停用账户在 AK 认证
  （`access.rs:706`）与 JWT `who()`（`console.rs:125,139`）全链 fail-closed。
- 写路径走 Raft：8 个 level-3 命令（`AccountCreate/Update/SetQuota/SetSoftQuota/
  Delete/MemberAttach/MemberSetStatus/UserCreate`，`raft/command.rs:226-275`），
  apply 在 `raft/apply/accounts.rs`；OSSCTL3 快照携带账户两表
  （`raft/data.rs:231-233`）。
- 配额：桶数硬配额在创建桶时 fail-closed；2026-10-29 起 Raft 在 leader append 前、
  standalone 在 `BEGIN IMMEDIATE` 写锁内原子判定（并发建桶不会越过配额）；
  软字节配额为只读用量端点 `GET /accounts/{id}/usage` + `PUT /accounts/{id}/soft-quota`
  （`accounts_api.rs:35-37`、`accounts_usage.rs:98-118`，仅告警不阻写）。
- **feature 9 严格硬配额（2026-11-01 wave-5）**：`AccountUsageReserve/Release/Adjust`
  三个 level-9 命令在 `raft/apply/quota.rs` 原子增删 `account_usage_ledger`，判定只依赖
  命令值与同一事务 SQL；`[quota].strict=true`（或 `OSS_ACCOUNT_QUOTA_STRICT=1`）经
  `router.rs` 注入 xl-s3 `ClusterQuota`，Put/Complete/Copy 写前预留，删除/失败释放或校准。
  Raft 模式要求全 peer 生效 level 9（`[raft].feature_level=9` + 配置校验）；OSSCTL3 快照
  携带账本，level <9 快照装到已有账本行的库会拒绝。默认仍走本地 `account_usage` 缓存，
  严格模式是 opt-in。
- 策略 principal：账户根 ARN 按**成员关系**命中全部成员，无成员行回落 uid 派生账户
  （`access.rs:87-110`）；AP 的 `account` = 桶账户，跨账户只经 AP 策略 Principal
  （`xl-s3/src/ap.rs:8,338-384`）；`aws:SourceVpce` 是显式部署证明，不是 PrivateLink
  端点身份（`ap.rs:99-110,800-814`）。Inventory 跨账户目标仅管理员可配置，运行期复核
  失败即不写输出（§11.3）；这不是租户边界。
- **AP 端点身份（2026-10-31 wave-3）**：已交付可插拔 `EndpointIdentityVerifier` 与
  `TrustedProxyEndpointVerifier`（`OSS_AP_ENDPOINT_VERIFIER=trusted-proxy`；直连 TCP
  对端须在 `OSS_AP_TRUSTED_PEER_CIDRS` 内，重复/畸形声明拒绝，Denied=403、
  Unavailable=500），验证后仍执行注册表 registered/state/VPC/account 校验；证据写审计。
  **2026-10-31 wave-4 交付 `attested-proxy`**：可信网段内终止 mTLS/PrivateLink 的代理签发
  HS256 短期 JWT（`vpce`/`vpc`/`account`/`iat`/`exp`），服务端验签、要求可信直连 peer、
  限制时效并核对声明；evidence=`attested-proxy` 入审计，registry 检查不放宽。
  **2026-11-01 wave-5 交付直连 `mtls` 与 `aws-api`**：`mtls` 把 rustls 握手已验证的客户端
  叶证书 SHA-256 经 `ApConnInfo` 直接映射到端点
  （`OSS_AP_MTLS_ENDPOINTS=<sha256>=<vpce>[=<vpc>[=<account>]];...`，重复指纹/畸形 ID
  拒绝启动；客户端头无法伪造）；`aws-api` 用 SigV4 调 EC2
  `DescribeNetworkInterfaces`/`DescribeVpcEndpoints`，按直连源 IP 解析 ENI→endpoint
  （唯一命中且 `State=available`），源 IP+60s TTL 缓存，API 错误 fail-closed；要求
  NLB/网关保留客户端源 IP，可选 `OSS_AP_VPC_ID`/`OSS_AP_AWS_ACCOUNT_ID` 交叉校验。
  **真实 AWS PrivateLink 端到端验收仍未执行**：测试只用本地 mock 覆盖签名请求形状、
  响应解析、状态判定与缓存，部署前必须在真实 AWS 账号验收；registry 检查不放宽。
- **仍缺**：严格账本的自动对账/收敛与存量精确迁移；默认本地缓存仍是 30s/60s 有界
  陈旧（feature 9 不改默认）。严格模式的已知边界：首次触达按 leader 本地缓存播种
  （最旧 60s）；未知长度 Put 先预留 0 字节、写后校准，并发可短暂超额；版本定向与
  SSE-C 删除不即时释放；预留后、数据写前崩溃留下已计预留；命令非幂等，append 结果
  不明时 fail-closed 不重试。因此会多记/阻塞，直到人工对账。账户规范化 worker 已交付：
  standalone 单事务 + marker，Raft leader 复用 level-3 `AccountCreate`/`AccountMemberAttach`
  补 legacy 行
  （`accounts_canonical.rs`；marker 语义不变）。
- **已交付**：管理员账户控制台页面（`web/src/pages/Accounts.tsx` + `AccountModals.tsx`；
  列表/创建/改名/启停/删除、成员、桶配额、软字节配额、usage）。

### 3.2 真正阻塞点

1. 账户无生命周期（创建/停用/删除）、无成员关系，无法表达「一个账户多个用户」。
2. ARN 已对外暴露且由 uid 派生，**迁移必须保持现有 ARN 不变**，否则存量策略/客户端全断。
3. 配额需要跨节点用量，默认本地计数有界陈旧；feature 9 的复制账本已提供 opt-in 的
   跨节点统一判定，剩余是自动对账与存量精确迁移。
4. 跨账户授权需要账户成员集合与桶策略/身份策略的交集语义；现在 ARN 只能匹配单个 uid。
5. VPC 端点身份需要端点注册表与可信证明链，不能信任客户端头。

### 3.3 最小可行切片

- **AC-0 账户实体与迁移（1–2 人周）**：新增
  `accounts(id TEXT PK, name, status, created_at)`（id 仍为 12 位）与
  `account_members(account_id, uid, role, created_at)`；启动时幂等 backfill：每个现有
  user 生成/加入其派生账户，`account_id_of(uid)` 继续作为无行时的 fallback。管理员用户
  归入系统账户（`LEGACY_ACCOUNT` 保留，永不匹配真实用户）。不改 users/buckets 表，不动 ARN。
- **AC-1 账户管理员与生命周期（1 人周）**：角色 `owner/admin/member`；全局 admin 可管理
  所有账户；账户 admin 只能管理本账户成员与配额。停用账户后：新登录拒绝、现有 JWT 在
  `who()` 路径拒绝（`console.rs:28-86` 的载荷校验处加账户状态）。删除账户要求无桶、无成员。
- **AC-2 配额（1–2 人周）**：**硬配额先做桶数量**（从复制的 `buckets` 表计数，创建桶时
  fail-closed）；对象数/字节数先做**软配额**（控制台告警 + 响应头），硬字节配额需要
  跨节点用量聚合，列为后续。**已交付（v1.26 执行路径 + v1.27 feature 8 配置命令 +
  v1.28 feature 9 严格模式）**：硬字节/对象数配额执行路径、30s/60s 有界本地用量、
  `PUT /accounts/{id}/hard-quota` 的 Raft 复制命令，以及 opt-in 复制账本
  （`[quota].strict=true`，全 peer level 9；Put/Complete/Copy 预留、删除/失败释放或
  校准）。默认仍为本地有界陈旧；严格模式会多记/阻塞至人工对账（首次触达播种最旧
  60s、未知长度写后校准可短暂超额、版本定向/SSE-C 删除不释放、预留后崩溃留账、命令
  非幂等不重试）。账户级限速可复用现有 limiter，但需共享状态，暂不做。
- **AC-3 共享与跨账户策略（1–2 人周）**：桶策略 principal 的账户 ARN 解析为
  「该账户任一成员」；跨账户访问按 S3 语义允许桶策略直接授权（AP 仍做交集限制）。
  增加 `aws:PrincipalAccount` 条件；审计记录 `principal_account`。默认拒绝不变。
- **AC-4 AP 跨账户（1–2 人周，依赖 AC-0/AC-3）**：AP 增加显式 `owner_account` 与
  `bucket_account`；AP 策略只收窄、不放大；跨账户 AP 必须同时满足 AP 策略与桶策略；
  创建/修改 AP 需桶账户授权。AP 缓存失效继续走 apply 副作用（`raft/apply.rs`）。
- **AC-5 VPC 端点身份（1–2 人周，依赖 AC-0/AC-4）**：`vpc_endpoints(vpce_id, vpc_id,
  account_id, state)` 注册表；只接受来自**可信反代**（mTLS/固定 CIDR）的
  `x-oss-source-vpce`，并与 `aws:SourceVpc` 一样 fail-closed；新增
  `StringEquals.aws:SourceVpce` 条件；端点归属账户参与授权。客户端直连头一律忽略。
  **已交付切片**：wave-3 可插拔 `EndpointIdentityVerifier` + 可信反代验证器；wave-4
  `attested-proxy`；wave-5 直连 `mtls` 与 AWS API `aws-api`（mock 验证）。注册表/账户/VPC
  校验在验证后执行。真实 AWS PrivateLink 端到端验收仍是缺口。

### 3.4 明确非目标

- 不做完整 IAM（users/groups/roles/policy 版本、AssumeRole、`AssumeRoleWithWebIdentity`）。
- 不做账户层级/组织（Organizations）、账单、跨账户复制、每账户独立 KMS。
- 默认不做跨节点实时用量聚合：本地 30s/60s 有界采样仍是默认行为。feature 9 提供
  opt-in 的复制账本（`[quota].strict=true`），但它不是实时聚合，且自动对账/存量精确
  迁移仍不做。
- 不做 AP 的桶级 Create/Delete（仍由桶 API 负责）。

### 3.5 接口

- `xl-s3::access`：`AccountId` newtype、`AccountStatus`、`account_members` 查询接口；
  `account_arn_matches` 改为账户成员匹配（保留 uid 单用户兼容路径）。
- 控制面：`ControlCommand::{AccountCreate, AccountUpdate, AccountDelete, AccountMemberSet,
  AccountQuotaSet}`（随 OSSCTL2/level 3 或先在 local 模式落地）；`ControlData` 增 accounts/
  account_members 两表与 feature 9 的 `account_usage_ledger`。
- feature 9：`ControlCommand::{AccountUsageReserve, AccountUsageRelease, AccountUsageAdjust}`
  （min level 9）承载账本增量；`[quota].strict`/`OSS_ACCOUNT_QUOTA_STRICT` 经
  `xl-s3::account_quota::ClusterQuota` 接入 Put/Complete/Copy 与删除/失败路径。
- 策略条件：`aws:PrincipalAccount`、`aws:SourceVpce`；AP 结构体加账户字段。
- 控制台 API：`/accounts`、`/accounts/{id}/members`、`/accounts/{id}/quota`。

### 3.6 安全包络

- 迁移只增表、不改既有行；回滚 = 停用新表/新字段，ARN 与现有授权不变。
- 账户停用是 fail-closed：登录、JWT、SigV4 全部拒绝；恢复需显式启用。
- 跨账户默认拒绝；桶策略显式 Allow 才放行；AP 只能收窄。
- 配额检查在写边界（建桶）原子执行；软配额不阻塞写入，只告警。
- 账户管理操作全部审计（含操作者账户与目标账户）。

### 3.7 测试与粗估

- 迁移：从 v1.15 实际 DB（含管理员桶、`owner_id=NULL`）backfill 后 ARN 黄金样本不变。
- 授权：同账户成员、跨账户桶策略、AP 交集、`aws:PrincipalAccount`、VPC 证明缺失。
- 配额：桶数上限并发创建只成功 N 个；软配额响应头。
- 严格配额（feature 9）：账本边界（恰好上限放行、并发只一个成功、释放/校准饱和到 0）；
  3-voter 复制与快照重开；feature 8 集群在 append 前拒绝；level <9 快照不清空本机账本。
  测试：`quota` 2/0、`accounts --test` quota 7/0、`raft_quota_ledger` 4/0。
- 生命周期：停用后旧 JWT/新登录/SigV4、删除有桶账户被拒。
- 粗估 5–8 人周，风险中高（ARN 兼容与跨账户语义是主要风险）。

---

## 4. M8 多节点控制面

### 4.1 现状与证据（2026-10-28 复核）

§11.3 写「M8 多节点控制面：未实现（单节点）」。准确说法是：**11 张表 + level-3 账户
两表的控制写已随 M9 Raft 复制**（`raft/data.rs:1-5,231-233`），M8-1 的 leader 门控、
M8-2a 的运行态快照扩展、M8-2 jobs/tier_restores 复制（feature 4）与 inventory 运行态
复制（feature 5）已落地；lifecycle 游标也在 feature 5 复制（Lifecycle* 命令），终态
作业历史保留（`JobPurge`）在 feature 6 交付，tier restore 后续状态与调度租约在 feature 7
交付；剩余的是完整故障切换演练（Restore 清理 fencing 已在 v1.28 收口）：

- `ControlPlane` 覆盖 11 表命令与 level-3 账户/成员命令（`raft/command.rs:226-275`、
  `raft/apply/accounts.rs:60-250`）；follower 写返回 `Unavailable` + leader 提示，
  HTTP 不做 307 重定向（`control.rs` 的 `ForwardToLeader` 映射），客户端需自行重试。
- **M8-1 leader 门控已落地**：`LeaderGate`（`raft/mod.rs:184-240`）按 `is_leader()`/
  `still_current()` fencing；jobs 调度（`jobs.rs:185`）、tier sweep（`tier_sweep.rs:488`）、
  inventory（`inventory.rs:215`）、lifecycle（`lifecycle.rs:1100`）只在 leader 执行。
- 运行态部分复制：feature 4 下 `jobs`/`job_tasks` 行与 Restore 受理的 `tier_restores`
  pending 行经 Job* 命令进日志；feature 5 下 `inventory_runs`/`inventory_cursors`/
  `inventory_incremental` 经 Inventory* 命令进日志，`lifecycle_cursors` 经
  `LifecycleCursorUpsert`/`LifecycleCursorClear` 进日志（`job_state/{inventory,lifecycle}.rs`）。
  feature 7 起 tier restore 的后续状态（restored/清理）与 `schedule_lease` 的
  acquire/renew/takeover 也经 `TierRestore*`/`ScheduleLeaseAcquire` 复制
  （`raft/apply/{tier_restore,lease}.rs`、`job_state/{restore,lease}.rs`），leader
  本地库丢失不再丢这部分在途状态。
- **M8 follower restore fencing（2026-11-01 wave-5）**：follower 发起的
  `TierRestoreDelete` 在 `UNFENCED`（term 0）时不再盲删，改用本地 applied 行自身的
  `fence_term` 作为 token；行缺失时不再 append（由 leader reaper 收敛），apply 端按
  `fence_term <= token` 幂等删除。新增 3-voter `raft_restore_failover` 演练（1/0）。
- M8-2a 交付的是**快照扩展**而非日志复制：九张运行态表编码为 OSSCTL3 命名扩展
  `m8.runstate`（`raft/runstate/mod.rs:1-10`、`migrations/0007_m8_runstate.sql`），
  随快照安装/导出携带。
- **Raft 快照存储（2026-10-31 wave-3）**：>256 KiB 的快照按 `SNAPSHOT_CHUNK_BYTES`
  分行写入 `raft_snapshot_chunk`，`raft_snapshot.data` 只保留 `OSSCHNK1` 清单头
  （块数 + 原始总长）；缺块/乱序/截断 fail-closed。旧版整行 BLOB 快照透明读回，并在
  open 时迁移为分块（`legacy_whole_blob_snapshot_migrates_on_open`）。
  **2026-10-31 wave-4 日志存储**：≥1024 B entry 压缩为 `z1:`+base64；append 事务内把最新
  连续 ≥256 行（≤1024 行/16 MiB）压成 `raft_log_segment(start_idx,end_idx,data BLOB)`，
  读/truncate/purge 透明合并/切分；旧明文行透明读，坏段 fail-closed。新格式对旧二进制
  不可读，按停写蓝绿升级、写后不回退。
  **2026-11-01 wave-5 加固**：`raft_meta.raft_log_format` 标记日志格式（缺失/`1`=旧，
  `2`=压缩/分段；更高或不可解析 fail-closed）；v1.27 无标记库在 open 时若发现 `z1:` 行
  或分段即补写 `2`（与数据同一 `BEGIN IMMEDIATE` 事务）。append 内最多两段有界压缩：
  最新连续 run + 一段更旧 run（各 ≤1024 行/16 MiB），旧区间不会永久停滞；20k entry
  soak 通过（`raft::store` 26/0）。
- 审计仍本地（`state.rs` 的 `audit_log`）；AP 缓存进程本地 + TTL（`ap.rs:9-12`）；
  JWT 无状态、12h 过期（`console.rs`）；登录限流器进程本地——多节点会话天然可跨节点，
  但限流与吊销强度下降。
- **M8-3 已交付**：`?consistent=1` 有界追赶 + `x-oss-applied-index` 响应头
  （`console.rs::console_read_consistency`、`tests/m8_read_consistency.rs`）。
- **仍缺**：完整滚动故障切换演练（已有 3-voter `raft_restore_failover`；
  `tests/e2e_m8.sh` 仍为单节点）。follower Restore 清理已在 v1.28 改为按 applied 行
  自身 `fence_term` 收口，不再提交 term 0。
  M8-2 的 jobs/tier_restores 切片已在 feature 4，
  inventory 与 lifecycle 游标切片在 feature 5 交付，终态作业保留在 feature 6 交付
  （`JobPurge` 只删终态行并清引用），tier restore 后续状态与调度租约在 feature 7 交付。
  启用 feature 4
  前必须全集群升级并移除/升级 v1.22 及更早节点；启用 feature 5 前还必须移除/升级
  v1.23.0（已 advertise 4 但不认识 Inventory*/Lifecycle*）；启用 feature 6 前还必须
  移除/升级 v1.24.0（advertise ≤5 但不认识 JobPurge）。v1.20.1 Level C 窗口不含 feature 4/5/6。

### 4.2 真正阻塞点

1. follower Restore 清理已改为 applied 行自身 `fence_term`（v1.28），但完整滚动故障
   切换演练仍缺；`raft_restore_failover` 只覆盖 restore 场景。
2. 调度器 lease/takeover 已由 feature 7 交付；剩余是 M8-5 故障切换演练。
3. follower 读是本地已应用状态，不是线性一致；控制台写后读可能看不到自己的写。
4. 审计本地、限流本地、会话吊销粒度不足。
5. 控制写返回 503 而非 leader 重定向，多节点前端体验差且易误判失败。

### 4.3 最小可行切片

- **M8-0 leader 提示与重定向（3–5 天）**：控制写失败时返回 307/503 + `Location`/leader
  endpoint（`raft/mod.rs:226` 的 `leader_endpoint()` 已存在）；控制台与 S3 错误映射区分
  「重试 leader」与「真失败」。无复制语义变化，先降低误操作。
- **M8-1 调度器 leader 门控 + fencing（1–2 人周）**：`spawn_workers`、inventory worker、
  tier reaper 只在 `raft.is_leader()` 时运行；apply 到新 leader 后等待一个 lease/超时再接管，
  复用现有 stale/expired 领取恢复（`jobs.rs` 的 claim 恢复、`inventory::due_runs`）。
  这一步防重复，但**不解决 leader 本地 DB 丢失**，必须标明「非持久多节点」。
- **M8-2 运行态复制（3–4 人周，依赖 LC-1 OSSCTL2）**：把 `job_tasks`、`inventory_runs`、
  `inventory_cursors`、`tier_restores`（以及必要的 `lifecycle_cursors`）纳入 `ControlData`，
  用新命令变体写；apply 落库，执行仍由 leader 完成。任务负载可能超过 24 MiB 上限，故命令
  只存元数据/结果引用，不存大 payload；输出仍写对象存储。快照安装后重建本地表。
  **已交付切片（feature 4）**：jobs/job_tasks 完整行与 Restore 受理的 tier_restores
  pending 行经 `JobBatch`/`JobUpsert`/`JobTaskUpsert` 复制，生效级别 <4 时 fail-closed；
  配置 3/4 而 effective<4 时 JobState 拒绝本地写，不再回退本地语义。
  **已交付切片（feature 5）**：inventory_runs/inventory_cursors/inventory_incremental
  经 `InventoryBatch`/`InventoryClear` 复制；必须用 5 而非 4，因为 v1.23.0 已 advertise 4
  但不认识这些变体。worker/API 状态写入统一走 `JobState` 门面（follower 读改写
  fail-closed，删除/清空可转发；incremental 切换先做 feature 级预检，避免 config 已存
  但开关失败）。apply 保证 run 终态冻结、游标/增量水位单调、整批自然键与只读预检
  Conflict 零写入；run id 由 leader 在 apply 追平后分配，apply 同步推进
  `runstate_meta.next_run_id`（删除后同 `run_key` 重建不会复用 id）。`InventoryClear`
  关闭增量并删游标（与本地 `cursor_set(None)` 只删游标不同；当前无生产调用者）。
  **桶删除**只在 apply 的 `delete_bucket_cascade` 同事务删除 inventory_runs
  （及 tier_restores 等），
  serving 节点不再本地直删，因此 follower 转发的删除在各副本一致；在途 run 随桶消失，
  不会残留。**config 删除**（InventoryDelete）只删 cursor/incremental 行，历史 run 行
  保留为孤儿，直到桶删除回收；孤儿行不参与新 run 的自然键冲突。快照仍为 OSSCTL3
  `m8.runstate`。**已交付切片（feature 5，lifecycle 游标）**：`lifecycle_cursors`
  经 `LifecycleCursorUpsert`/`LifecycleCursorClear` 复制；写入统一走 `JobState`
  门面（`job_state/lifecycle.rs`），leader 读改写、follower 读改写 fail-closed，
  阶段扫完的删除可转发（fence 随命令携带，旧 term 迟到删除 no-op）。apply 预检
  `Conflict` 零写入、`rows_affected==1`、key 非空/水位非空/`updated_at` 严格前进/
  fence 不回退；桶引用在 leader append 前校验（`rule_id` 不复检）。首次 feature-5
  激活清空本地旧游标（重扫安全），v1.23.0 遗留行不残留。**已交付切片（feature 6，
  作业历史保留）**：`JobPurge { job_ids }`（≤1000 个，非空去重）经 Raft 复制，apply
  同事务只删当前仍为 `done`/`error`/`cancelled` 的 jobs 与其 job_tasks，并清空
  inventory_runs/tier_restores/parent_job_id 引用（避免快照安装悬空）；`queued`/
  `running`/`preempted` 永不删除。leader 每小时按 `OSS_JOB_RETENTION_DAYS`（默认 30，
  0 关闭）分批清理；effective level <6 时 append 前拒绝。剩余：M8-5 完整故障切换
  演练（follower Restore 清理 fencing 已在 v1.28 收口）。
  启用前置：feature 4 需全集群 level-4 二进制并移除/升级 v1.22 及更早节点；feature 5
  还需移除/升级 v1.23.0（不能解码 Inventory*/Lifecycle*），再显式配置 `[raft].feature_level=5`。
  **激活标记语义**：`m8_runstate_activated` 只由 level-4 事实置位——安装 level-4 快照、
  cutover/force-recover 显式种子、已 apply 的 level-4 命令；level-3 快照（即使带运行态
  行）不是日志事实，安装会撤销标记，且配置 4 的节点拒绝带运行态行（含
  inventory_cursors/incremental）的 level-3 快照；空表启动**不提前写**标记。
  配置 4 且无标记时，jobs/job_tasks/inventory_runs/inventory_cursors/
  inventory_incremental/tier_restores 必须全空且 `inventory_runs.job_id`/
  `tier_restores.job_id` 无悬空，否则启动 fail-closed。清理步骤：保持 feature≤3 启动，
  等作业进入终态并备份控制库，然后清空上述各表（悬空引用随行删除；要保留
  tier 行可按 level-4 导出重灌，**inventory 行不迁移**），再以 feature≥4 重启。
  **level-5 独立激活标记**：`m8_inventory_activated` 只由 level-5 事实置位——安装
  level-5 快照、activation≥5 的 cutover/force-recover 种子、已 apply 的 level-5 命令；
  不复用也不短路 `m8_runstate_activated`（v1.23.0 的 Job* 已把它置 1）。配置 5 且无该
  标记时，三张 inventory 表必须为空、无重复 `(bucket, config_id, run_key)`、且
  `runstate_meta.next_run_id` 大于现存最大 run id（无行时要求 max=0），否则启动
  fail-closed 并输出排空步骤；v1.23.0 已有本地 inventory 行的升级必须清理——
  **旧本地 inventory 历史不迁移**（v1.23.0 导出 activation ≤4，无法以 5 重灌；
  需保留的数据人工另存/重跑 inventory）。配置 4 节点若已有
  `m8_runstate_activated=1`（v1.23.0 现场），旧守卫会短路，所以 level-5 守卫必须独立
  检查 inventory 行与 next_run_id。**已知窄路径**：cutover/force-recover 以低于 5 的
  种子不会写 inventory 标记；目标若先以 feature 4 运行并产生本地 inventory 行再升 5，
  由上述独立守卫拒绝，必须清理后再启动（旧本地 inventory 历史不迁移）。
- **M8-3 读一致性（1–2 人周）**：默认 follower 本地读（保持现状），响应头带
  `x-oss-applied-index`；`?consistent=1` 走 leader 读（转发）或 ReadIndex。控制台写后跳转
  使用 `consistent=1`。不做 follower 线性一致读的通用承诺。
- **M8-4 会话/审计（1–2 人周）**：JWT 继续无状态共享密钥；登录限流先接受进程本地并写入
  文档；账户停用通过复制的 users/accounts 状态在每个节点 `who()` 检查。审计保持本地
  append + 日志外送（不进 Raft，避免写放大）；查询标注「本节点」，聚合留给外部日志系统。
- **M8-5 故障切换演练（1 人周）**：kill leader（作业/清单/tier 进行中），验证新 leader
  接管、无重复输出、清理 stale、缓存/目录副作用重建（`raft/apply.rs` 的 `SideEffect`）。

### 4.4 明确非目标

- 不做多地域 Raft、2 节点无 witness 高可用、跨站点线性一致读。
- 不做审计进 Raft、不做作业执行结果强一致、不做 exactly-once（按 at-least-once +
  幂等动作设计）。
- 不做 follower 任意读的会话一致性；只有显式 `consistent=1`。
- 不做自动负载均衡/网关；多节点入口仍由部署方负责。

### 4.5 接口

- `raft/control.rs`：`ControlError` 增加 leader endpoint；HTTP 层 307/503 映射。
- `ControlData` 新表 + 新命令变体（OSSCTL2）；`JobLease { epoch, node, expires_at }`。
- 读 API：`consistent` 查询参数/头；`x-oss-applied-index` 响应头。
- 调度器：`LeaderGate::run_if_leader(|| ...)`，fencing epoch 单调。

### 4.6 安全包络

- 只有 leader 执行调度；leader 变更后旧 leader 的写入必须被 epoch 拒绝。
- 作业动作幂等；输出路径按 `run_id` 隔离，重复执行不得覆盖/追加同一输出。
- 控制写失败不得静默降级为本地写；follower 本地写路径必须保持关闭。
- 快照安装后必须重建 AP/OLAP 缓存与桶目录副作用（已有 `PostCommit`/`after_snapshot_install`）。
- 读一致性默认弱，但必须可观测（applied index/leader），不能假装强一致。

### 4.7 测试与粗估

- e2e 3 节点：leader 切换（作业/清单/tier 进行中）、无重复输出、stale 清理、`consistent=1`
  读己之写、follower 控制写 503 + 重试成功、审计归属节点。
- 单元：LeaderGate/fencing、命令尺寸上限、快照安装重建。
- 粗估 6–9 人周（其中 M8-1 可先做 1–2 周；持久化部分依赖 OSSCTL2），风险高。

---

## 5. M3 shrink / 单机→集群

> **状态（2026-10-30）**：SH-0 拓扑 v4 与 SH-1 离线
> `cluster-shrink plan/apply/verify/commit/rollback` 已交付（v1.20.0；验收记录 §14.1/§15.2），
> 本节保留为实现前的设计记录。单机→集群仍按 §5.3 SH-2「重新灌入」处理：现有
> `scripts/single-to-cluster.sh`（离线 plan/resume/verify，只迁当前版本，不是拓扑转换）；
> v1.28 补 `tests/e2e_single_to_cluster_real.sh` 双回环服务器 plan/copy/verify/resume
> e2e（6/6 PASS），仍不是原地拓扑转换。

### 5.1 现状与证据

- 拓扑是**静态配置**：`NodeSpec`/`ClusterTopology`（`crates/xl-store/src/store/drives.rs:59-80`），
  槽位总数 ≤255（`ShardRef.drive: u8`，`drives.rs:96-102`）；stretch 固定 2×6、EC 8+4
  （`drives.rs:311`）；放置哈希 `sha256(bucket||'/'||key)` 前 8 字节
  （`drives.rs:395`）；`slot_of_shard`/`slot_target` 按槽位算节点与本地盘
  （`drives.rs:488-490`）。
- `.oss.sys/topo` 指纹绑定 set/node/slot，配置顺序变化即启动失败
  （`crates/xl-store/src/store.rs:424-460`；`topo_record`/`parse_topo_record` 在 `store.rs:1687-1702`）。
- rebalance 只支持**尾部追加**：只搬「链尾向前第一个非 marker 数据版本」，历史版本留老槽，
  inline/旧分片/未完成 MPU 排除，一次一个，幂等（`crates/xl-store/src/store/rebalance.rs:5,18,33,68`）。
- 单机→集群不做原地转换：走 `scripts/single-to-cluster.sh` 离线重新灌入，只迁当前版本
  （`README.md`「升级与回滚」）；扩容只允许尾部加节点 + 全节点 `placement="v2"` + rebalance
  （`docs/superpowers/specs/2026-10-10-minio-clone-design.md`「M4 落地状态」：rebalance 追加式扩容）。
  **shrink 4→3 已按 §5.3 交付**（v1.20.0，commit 前可回滚）；单机→集群仍为离线重新灌入，
  不做原地转换（`scripts/single-to-cluster.sh`）。
- MPU 粘节点（§11.3）：shrink 前必须完成或中止所有 MPU。

### 5.2 真正阻塞点

1. `ShardRef.drive` 是**逻辑槽位号**，不是节点/物理盘；槽位→节点的映射由静态配置决定。
   删除节点后，原槽位无定义，分片不可达；且改变节点数会改变所有对象的放置，理论上要重写
   所有 meta 的槽位号。
2. 没有拓扑版本/epoch 写进 meta 或控制面，无法表达「同一槽位号的归属变了」。
3. rebalance 只有追加语义，没有「迁出节点」的源端驱动/校验/提交协议。
4. 单机与集群的放置空间不同（单机 v2 自动、集群按 sets），没有共享的槽位映射，无法原地转换。

### 5.3 最小可行切片（离线、停写）

- **SH-0 拓扑 v3：显式 slot map（2–3 人周）**：把「槽位号 → (node, drive)」从位置式推导
  改为显式表：`SlotMap { epoch, slots: Vec<SlotTarget> }`，槽位总数保持不变（仍 ≤255），
  `ShardRef.drive` 继续是槽位号。这样 shrink 只改被退役槽位的映射，**其余对象放置与所有
  meta 不变**；读路径按 slot map 解析，写路径按 slot map 选择目标。`.oss.sys/topo` 升 v4
  带 epoch + hash；旧二进制看到 v4 必须拒绝启动（这是全停升级，不属于 Level B/C）。
- **SH-1 离线 shrink 工具（3–4 人周）**：`oss-server cluster-shrink plan|apply|verify`：
  1. 停写、中止/完成 MPU、备份拓扑与控制面；
  2. plan：校验剩余节点容量与**每节点每 set 槽位数 ≤ parity**（EC 8+4 时一节点掉线最多
     丢 4 片；stretch 2×6 删一节点即丢 6 片，直接拒绝）；输出受影响槽位/对象/字节；
  3. apply：对受影响槽位，按对象目录整体复制（含 inline 与历史版本的 xl.meta），EC 缺失
     分片用 `reconstruct` 重建，写目标后逐文件 CRC 校验；**meta 不改**（槽位号稳定）；
  4. verify：全量 fsck + 抽样读 + 分片计数；
  5. commit：写拓扑 v3 + epoch，重启；回滚只能在 commit 前（旧拓扑 + 旧文件未删）。
- **SH-2 单机→集群（MVP：离线重新灌入）**：单机与集群放置空间不同，最小可信方案是
  重新灌入；已提供 `scripts/single-to-cluster.sh`（plan/resume/verify，rclone 重传
  **当前版本**，不是拓扑转换）。若必须工具化原地转换，用 SH-0 的 slot map 把单机槽位
  映射到集群并把对象目录全量复制，但那本质是「停机全量迁移」，工作量 ≥ SH-1，不建议先做。

### 5.4 明确非目标

- 不做在线 shrink、不做自动容量再平衡、不做自动改 EC 几何。
- 不支持 shrink 到违反「每节点每 set ≤ parity」的拓扑；不支持 stretch 2×6 的节点删除。
- 不做 shrink 期间的新写入/MPU；不做 rebalance/fsck/heal 并发。
- 不做单机↔集群的无停机双向转换（MVP 明确为重新灌入）。

### 5.5 接口

- `xl-store`：`SlotMap`/`SlotTarget`/`TopologyEpoch`；`ClusterTopology::slot_target` 改读
  slot map；`.oss.sys/topo` v4；`ShardTarget` 不变（仍解析为 Local/Remote + slot）。
- CLI：`cluster-shrink plan --to <new.toml> [--json]`、`apply`、`verify`、`rollback`（仅 commit 前）。
- 报告：受影响对象/分片/字节、不可重建对象、容量与 parity 违规、耗时。
- 控制面：拓扑 epoch 可作为只读状态出现在 `/status`；拓扑本身仍走配置文件，不进 Raft。

### 5.6 安全包络

- **停写是前提**：不是「尽力在线」，而是进入维护模式后执行；HTTP 503 带维护码。
- 备份拓扑、控制面快照、`.oss.sys/topo`；apply 前必须 `plan` 成功且人工确认。
- 复制后逐分片 CRC，EC 重建后用 `fsck` 全量验证；任一失败中止且不 commit。
- commit 前旧节点/旧分片保持只读、不删除；commit 后才允许清理。
- 容量/parity 校验 fail-closed：不满足就拒绝，不提供 `--force`。
- 一次只允许一个 shrink；与 rebalance/fsck/heal 互斥。

### 5.7 测试与粗估

- e2e：4 节点×3 盘 → 3 节点（12 槽），验证全部版本/inline/大对象/EC 缺片重建；中断
  apply 后重跑；commit 前回滚；容量不足与 parity 违规被拒；shrink 后 fsck 0。
- 单机→集群：`scripts/single-to-cluster.sh` 的 plan/resume/verify + selfcheck；原地转换
  工具化另立项目。
- 粗估 8–12 人周，风险极高（离线迁移 + 拓扑语义变更是本 backlog 最危险的一项）。

---

## 6. 推荐顺序与依赖

### 6.1 依赖关系

- **LC-0 跨版本闸门**：无依赖，所有升级/恢复路径都受益，先做。
- **DP-0/DP-1 数据面握手与矩阵** → 数据面滚动；**DP-2 TLS 热轮换**可并行；两者都不依赖
  Level C。
- **LC-1 OSSCTL2** 是共享地基：Level C（LC-2/3/4）与 M8 持久化（M8-2）都依赖它。
- **Level C** 还依赖「兼容补丁线 v1.13.2」的产品决策；CMK→legacy 离线迁移已在 v1.28
  交付（仅 standalone，不是 meta-only rewrap），集群在线迁移仍缺；没有补丁线就不要承诺
  任意双向。
- **账户 AC-0/AC-1/AC-2/AC-3** 彼此可并行于其他线；**AP 跨账户 AC-4 依赖账户**；
  **VPC 端点身份 AC-5 依赖账户 + AP**。
- **M8-0/M8-1** 可先做（防重复、改善体验）；**M8-2 依赖 OSSCTL2**；M8-3/4/5 可在 M8-1 后做。
- **M3 shrink** 依赖拓扑 v3（SH-0），与其他线无强依赖；**单机→集群**依赖同一拓扑模型，但 MVP 建议重新灌入，不排期。
- M3 MPU 粘节点是横切缺口：数据面「完全在线」与 shrink 的「无中断」声明都受它限制，应作为独立小项排期或明确降级。

### 6.2 建议排期（按投入产出）

1. **第 0 阶段（1–2 周）**：LC-0 + DP-3 跨版本守卫；顺手把 `/status` 的版本/兼容信息补齐。
2. **第 1 阶段（4–8 周）**：DP-0/DP-1/DP-2/DP-4，交付「数据面安全升级（停写蓝绿，
   不做逐节点滚动）」；这是 §11 中最接近可交付、且不依赖其他大项的一项。
3. **第 2 阶段（5–8 周，可与第 1 阶段并行）**：账户 AC-0→AC-3；随后 AC-4；AC-5 视 VPC
   需求再排。账户是 AP 跨账户/VPC 的前置，越早做越省返工。
4. **第 3 阶段（4–6 周）**：LC-1 OSSCTL2；没有它，Level C 与 M8 持久化都只能停在设计。
5. **第 4 阶段（6–9 周）**：M8-1 → M8-2 → M8-3/4/5；M8-2 必须等 OSSCTL2。
6. **第 5 阶段（6–10 周）**：Level C 收尾（LC-2/4、集群在线 CMK 迁移 + 补丁线发布/
   演练；离线 CMK→legacy 迁移已在 v1.28 交付）；建议在 OSSCTL2 稳定一个版本后再做。
7. **最后（8–12 周）**：SH-0/SH-1 shrink；单机→集群保持离线「重新灌入」脚本，
   不工具化原地转换。

### 6.3 不建议的捷径

- 不要在 OSSCTL2 之前做 Level C：OSSCTL1 的静默丢字段会让「双向」变成数据损坏。
- 不要在 M8-2 之前宣称「多节点控制面完成」：11 表复制不等于作业/清单/审计多节点。
- 不要在拓扑 v3 之前做 shrink：改节点数会移动所有槽位，重写全部 meta 的方案不可维护。
- 不要给 shrink 提供 `--force`：parity/容量不满足时强制只会制造不可恢复的 EC 组。
- 不要把 `aws:SourceVpc` 当端点身份：它只是来源证明，端点身份必须来自注册表 + 可信代理。

本文只做设计与证据梳理；五项能力的最新实现状态以验收记录（§14–§21）及各节状态注记为准。
