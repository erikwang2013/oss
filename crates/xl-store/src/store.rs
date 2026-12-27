//! 存储内核。M1：单盘、无纠删码，但**提交协议与 xl.meta 格式按最终设计落**，
//! M2 只是把「一个 part 一个文件」换成「一个 part 若干分片」。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::Stream;
use tokio::io::AsyncWriteExt;

use crate::crypto;
use crate::error::{Error, Result};
use crate::layout;
use crate::meta::{self, ChecksumRecord, EncryptionRecord, ObjectLockRecord, XlMeta};

mod cmk_rewrap;
mod control;
mod control_local;
mod control_migrate;
mod drives;
pub mod ec;
mod fsck;
mod gc;
mod key_cache;
mod list;
mod lock;
pub(crate) mod mesh_api;
mod mpu;
mod mpu_index;
mod mpu_route;
mod put;
mod read;
mod rebalance;
mod shrink;
mod shrink_apply;
mod shrink_apply_util;
mod tier;
mod uploads;
mod version;
pub use cmk_rewrap::{
    CmkBucketRef, CmkConfigRefs, CmkDeleteReport, CmkRef, CmkRefScan, CmkTrashPurgeReport,
    REFS_REPORT_CAP, REWRAP_MAX_BATCH, RewrapItem, RewrapOptions, RewrapReport,
};
pub use control::SystemObject;
pub use control_local::LocalControlRootGuard;
pub use control_migrate::{
    LegacyContentGroup, LegacyControlCopy, LegacyControlScan, LegacyControlState, RecertifyOutcome,
};
pub use rebalance::RebalanceReport;
pub use shrink::{
    ShrinkPlan, ShrinkPlanReport, ShrinkSlotStat, SlotMove, acquire_shrink_lock, shrink_lock_busy,
};
pub use shrink_apply::{ShrinkActionReport, ShrinkVerifyReport};
pub use tier::{ArchiveSpec, TierAuditEntry, TierAuditReport};
pub use version::{DeleteMarkerSpec, DeleteOutcome, TierRef, VersionEntry, VersionList};

// M3：集群拓扑类型经 store 面公开（drives 模块本身保持私有）
pub use drives::{ClusterConfig, ClusterSets, ClusterTopology, NodeSpec, SlotMap, SlotTarget};

pub type ByteStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// 列举热路径的 meta 读并发上限：每批最多 32 个键并发读盘（每键内部再并发各盘）。
/// 保序消费由调用方负责——超前的读结果只会被丢弃，不会改变页边界。
pub(in crate::store) const META_READ_CONCURRENCY: usize = 32;

/// 桶版本控制三态（S3 `VersioningConfiguration.Status`）。store 不查库：S3/作业层从
/// `buckets.versioning` 读出后显式传入。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VersioningMode {
    /// 从未启用 / 未配置：单版本替换链，删除整键清除（M2b 行为）。
    #[default]
    Off,
    /// 每次写追加真 UUID 版本；无版本号删除追加真 UUID marker。
    Enabled,
    /// 写/删只作用在 null 版本：写替换链中 null 版本，删移除 null 版本并追加 null marker。
    Suspended,
}

impl VersioningMode {
    /// DB 字符串 → 三态；未知值按 Off（与既有 `s == "Enabled"` 口径一致）。
    pub fn from_status(s: &str) -> Self {
        match s {
            "Enabled" => Self::Enabled,
            "Suspended" => Self::Suspended,
            _ => Self::Off,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// 数据盘数组（M2b-2 起多盘；单盘形态 = 长度 1）。`drives[0]` 兼作命名空间枚举源与暂存盘。
    pub drives: Vec<PathBuf>,
    /// 提交点是否 fsync。测试可关（快），生产必须开。
    pub fsync: bool,
    /// M2b EC 配置（默认 8+4、启用）。读路径按 meta 里的 `DataLayout` 重建，不读这里。
    pub ec: ec::EcConfig,
    /// 小于此长度的对象内联进 meta（不落 part 文件）。默认 128 KiB。
    /// 不得越过 [`meta::MAX_INLINE`]（meta 解码信任边界），`open` 会拒绝。
    pub inline_threshold: u64,
    /// M3 集群：静态拓扑 + 节点间传输。**None = 单节点**（v1.4.0 行为逐字节一致）。
    pub cluster: Option<Arc<drives::ClusterConfig>>,
    /// M3 集群锁（Task 8）：租约 TTL（生产默认 10s；测试注小值跑快）。
    pub cluster_lock_ttl_ms: u64,
    /// 获取重试次数与退避抖动区间 `(lo, hi)` ms（生产默认 10 次 / 50–200ms）。
    pub cluster_lock_retries: u32,
    pub cluster_lock_backoff_ms: (u64, u64),
    /// M3 控制面读扇出的服务端执行器（Task 9；oss-server 注入 sqlx 实现）。
    pub control: Option<Arc<dyn crate::mesh::ControlBackend>>,
    /// M9：sync 桶写提交门。None = 无 sync 能力（M7/async 路径逐字节不变）。
    pub gate: Option<Arc<dyn crate::gate::PutCommitGate>>,
    /// M9：sync 桶单对象上限（`[sync].max_object_bytes`）。
    pub sync_max_bytes: u64,
    /// M9：sync tee 明文暂存目录（None = `<root>/.oss.sys/tee`）。
    pub tee_dir: Option<PathBuf>,
    /// 离线运维（cmk CLI）：部署带 `[cluster]`/`[stretch]`，但离线命令不装配拓扑/传输。
    /// 仅保留集群安全口径（本机缺桶容忍、删除要求 force、rewrap 直接拒绝）；在线路径为 false。
    pub cluster_deployment: bool,
    /// M3 shrink：维护模式（非 GET/HEAD/OPTIONS 503、后台 worker 全停、health 上报）。
    pub maintenance: bool,
    /// 列举键缓存的单桶键数上限（`OSS_KEY_CACHE_MAX_KEYS`，默认 200 万）；0 = 禁用缓存。
    /// 超过上限的桶回退逐页扫描（`OSS_LIST_MAX_KEYS` 仍生效）。
    pub key_cache_max_keys: usize,
    /// 全进程键缓存总量上限（`OSS_KEY_CACHE_MAX_TOTAL_KEYS`，默认 200 万）；0 = 不限。
    pub key_cache_max_total_keys: usize,
    /// 键缓存 TTL 秒（`OSS_KEY_CACHE_TTL_SECS`，默认 300）；0 = 不周期重建。
    pub key_cache_ttl_secs: u64,
    /// 在途 MPU 索引 TTL 秒（`OSS_MPU_INDEX_TTL_SECS`，默认 300）；0 = 不周期重建。
    /// 过期的索引下次列举时整桶重建，纠正 clean/加载竞态留下的陈旧项。
    pub mpu_index_ttl_secs: u64,
    /// wire-1 属主 UploadPart 有界回退的预落盘上限（字节，默认 S3 单段上限 5 GiB）：
    /// 超限在转发前拒绝，避免为旧属主整段落盘时无界占用暂存盘。
    pub mpu_forward_max_bytes: u64,
    /// 流式读的分片批量读目标字节数（`OSS_SHARD_READ_BATCH_BYTES`，默认 1 MiB）。
    /// 按块宽（64 KiB）向下取整并限制在 [64 KiB, 16 MiB]；0 = 单块（关闭批量）。
    pub shard_read_batch_bytes: usize,
}

impl StoreConfig {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            drives: vec![root.into()],
            fsync: true,
            ec: ec::EcConfig::default(),
            inline_threshold: meta::MAX_INLINE,
            cluster: None,
            cluster_lock_ttl_ms: 10_000,
            cluster_lock_retries: 10,
            cluster_lock_backoff_ms: (50, 200),
            control: None,
            gate: None,
            sync_max_bytes: 64 * 1024 * 1024,
            tee_dir: None,
            cluster_deployment: false,
            maintenance: false,
            key_cache_max_keys: env_num("OSS_KEY_CACHE_MAX_KEYS", 2_000_000),
            key_cache_max_total_keys: env_num("OSS_KEY_CACHE_MAX_TOTAL_KEYS", 2_000_000),
            key_cache_ttl_secs: env_num("OSS_KEY_CACHE_TTL_SECS", 300),
            mpu_index_ttl_secs: env_num("OSS_MPU_INDEX_TTL_SECS", 300),
            mpu_forward_max_bytes: mpu::MAX_PART_BYTES,
            shard_read_batch_bytes: env_num("OSS_SHARD_READ_BATCH_BYTES", 1024 * 1024),
        }
    }

    /// 命名空间源（列举/暂存/旧形态数据所在盘）：drives[0]。
    pub fn root(&self) -> &Path {
        &self.drives[0]
    }

    /// 多盘分发是否启用（EC 开启且盘数 > 1）。单盘（含 M2b-1 单盘 EC）走既有 tmp→rename 协议。
    pub fn multi_drive(&self) -> bool {
        self.ec.enabled && self.drives.len() > 1
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BucketInfo {
    pub name: String,
    pub creation_nanos: i64,
}

// M3 MPU 会话粘性：Complete 转发应答经 msgpack 编解码 ObjectInfo（字段面即本结构）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ObjectInfo {
    pub key: String,
    pub size: u64,
    pub etag: String,
    pub content_type: Option<String>,
    pub last_modified_nanos: i64,
    pub user_metadata: std::collections::BTreeMap<String, String>,
    /// 客户端声明的校验和（已通过；仅回写 GET/HEAD 用）
    pub checksum: Option<ChecksumRecord>,
    /// S3 线格式版本号（"null" = 无版本控制条目）；列表并集的降级条目为 None
    pub version_id: Option<String>,
    /// M5 切片 2：加密记录（切片 3 回 `x-amz-server-side-encryption*` 响应头用；None = 明文对象）
    pub encryption: Option<EncryptionRecord>,
    /// M5 切片 4：对象锁（切片 4 回 `x-amz-object-lock-*` 响应头用；None = 无锁）
    pub lock: Option<ObjectLockRecord>,
    /// M6 切片 3：复制状态（PENDING/COMPLETED/FAILED/REPLICA；None = 非复制对象）
    pub replication_status: Option<String>,
    /// M9：sync 桶远端版本 id（双站同 id；None = 非 sync 对象）。
    pub remote_version_id: Option<String>,
    /// M8 前置：对象标签（空 = 无标签；顺序同写入端）。
    pub tags: Vec<meta::ObjectTag>,
    /// M8 S4a：存储类（None = STANDARD）。
    pub storage_class: Option<String>,
    /// M8 S4a：分层阶段（None = 无 tier 记录）。
    pub tier_phase: Option<meta::TierPhase>,
    /// M8 S4a：Restore 到期时刻（unix 秒；None = 未恢复/永久）。
    pub restore_expires_at: Option<i64>,
    /// 4.1：MPU 段长表（复制/修复透传用；None = 无表/旧对象）。
    pub part_sizes: Option<Vec<u64>>,
}

/// M9：写入口可选扩展（既有 11 参签名保持为兼容壳，~50 处调用点不动）。
#[derive(Debug, Clone, Default)]
pub struct PutExt {
    /// 接收端 sync 摄入（token 校验后的 REPLICA）：对端已确认，不再调用 gate。
    pub replica: bool,
    /// 双站同 id 摄入：origin UUID 字符串（S3 头原样；store 校验并强制为版本目录/version_id）。
    pub forced_version_id: Option<String>,
    /// 4.1：REPLICA 摄入的 MPU 段长表（目标端 partNumber 偏移表）。store 校验
    /// 段数 ≤10000 且总和 == 实际写入大小后落 `Version.part_sizes`。
    pub part_sizes: Option<Vec<u64>>,
}

#[derive(Debug, Clone, Default)]
pub struct ListRequest {
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub max_keys: Option<usize>,
    /// V2 续页 token：**包含**该键本身（本页第一个未返回输出）。
    pub continuation_token: Option<String>,
    /// V1 `marker`：**排他**起点，严格大于该键；与 `continuation_token` 互斥
    /// （两者都设时 marker 优先——V1 语义）。
    pub marker: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ListResult {
    pub objects: Vec<ObjectInfo>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_token: Option<String>,
    /// DP-1：V1 marker 页在混版窗口中的**语义降级**——legacy peer 忽略排他 marker，
    /// 边界键会重复出现（不会丢键）。S3 层据此回 `x-oss-degraded: list-marker`。
    pub degraded_marker: bool,
    /// 集群列举丢过至少一路 peer（不可达）：结果是**下界**而非完整并集。
    /// 只读聚合（如账户软配额用量）据此标记不完整，不能把下界当精确值。
    pub incomplete: bool,
}

/// ListMultipartUploads 请求。排序键是 (key, upload_id)：key_marker 排他，
/// upload_id_marker 仅在同一 key 内生效（AWS 语义：无 key_marker 时被忽略）。
#[derive(Debug, Clone, Default)]
pub struct UploadListRequest {
    pub prefix: Option<String>,
    pub delimiter: Option<String>,
    pub key_marker: Option<String>,
    pub upload_id_marker: Option<String>,
    pub max_uploads: Option<usize>,
}

/// 进行中的 MPU 摘要（一次列举的输出项）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadInfo {
    pub key: String,
    pub upload_id: String,
    pub initiated_nanos: i64,
    /// 创建时固化的存储类（None 在 S3 面回 STANDARD）
    pub storage_class: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct UploadListResult {
    pub uploads: Vec<UploadInfo>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_key_marker: Option<String>,
    pub next_upload_id_marker: Option<String>,
    /// DP-1：并集可能缺项（legacy peer 或不可达）。S3 层回 `x-oss-degraded: mpu-union`。
    pub degraded: bool,
}

/// 环境变量整型默认值（非法/缺失 → `default`）。
fn env_num<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

pub struct Store {
    cfg: StoreConfig,
    /// 进程内 per-object 互斥，`bucket/key` → 锁：同键的并发写必须串行，
    /// 否则两个写者会把对方的版本目录当「老版本」扔进回收站。键前缀 `bucket:` 承载桶级锁
    /// （M2b-2 Task 10，见 `lock_bucket`）。
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// quorum 未达计数（M3 最小信号，写/锁分列）：`/health/cluster` 暴露——
    /// 分区故障必须线上有信号源（完整 Prometheus 面归 M4）。
    quorum_unmet_write: AtomicU64,
    quorum_unmet_lock: AtomicU64,
    /// M3 集群锁表（节点侧；`mesh_lock` 与协调者本地授予共用）。
    cluster_locks: Arc<lock::LockTable>,
    /// M5 切片 2：密钥库状态（`init_encryption` 一次性置入；未启用 = 空，零行为变化）。
    encryption: std::sync::OnceLock<crypto::EncState>,
    /// M9 S3：每桶在途写者计数 + 删桶标志（删桶 quiesce 的进程内屏障）。
    writers: Mutex<WriterState>,
    /// 命名空间键缓存（列举加速；advisory，见 key_cache.rs）。
    key_cache: key_cache::KeyCache,
    /// 在途 MPU 索引（LMU 加速；advisory）。
    mpu_index: mpu_index::MpuIndex,
    /// 测试仪器：已完成的本地分片块写次数（证明本地写与远端 RPC 重叠）。
    #[cfg(test)]
    local_shard_writes: AtomicU64,
    /// 测试仪器：本地分片写前延迟毫秒（模拟慢盘，令本地写在远端 RPC 在途时完成）。
    #[cfg(test)]
    local_shard_write_delay_ms: AtomicU64,
    /// 测试仪器：分片范围读调用次数（证明多块批量读生效）。
    #[cfg(test)]
    shard_range_calls: AtomicU64,
}

#[derive(Default)]
struct WriterState {
    active: HashMap<String, usize>,
    deleting: HashSet<String>,
}

/// 在途写者守卫（RAII：drop 时计数减一）。
pub struct WriteGuard<'a> {
    store: &'a Store,
    bucket: String,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut w) = self.store.writers.lock() {
            match w.active.get_mut(&self.bucket) {
                Some(n) if *n > 1 => *n -= 1,
                _ => {
                    w.active.remove(&self.bucket);
                }
            }
        }
    }
}

/// 删桶守卫（RAII：drop 时清 deleting 标志）。
pub struct DeletingGuard<'a> {
    store: &'a Store,
    bucket: String,
}

impl Drop for DeletingGuard<'_> {
    fn drop(&mut self) {
        self.store.unmark_deleting(&self.bucket);
    }
}

/// 对象锁守卫：进程内 tokio 互斥 + 跨进程 flock（`File` drop 即释放 flock）
/// + 集群 quorum 租约锁（M3 Task 8；仅 cluster 配置时第三层，顺序恒定防死锁）。
pub(in crate::store) struct LockGuard {
    _mem: tokio::sync::OwnedMutexGuard<()>,
    _file: std::fs::File,
    _cluster: Option<lock::ClusterLockGuard>,
}

impl LockGuard {
    /// 集群租约是否丢失（单机恒 false）——写入口在提交点前检查（无 fencing 窗口收窄）。
    pub(in crate::store) fn lease_lost(&self) -> bool {
        self._cluster.as_ref().is_some_and(|c| c.lease_lost())
    }
}

/// 控制对象读状态（Phase 0 round 3）：提交证书是唯一可见性判据；未提交/损坏副本只用于
/// 版本与 token 高水位、以及「无证书时缺席 vs 不可判定」的 fail-closed 判定。
pub(in crate::store) struct ControlRead {
    /// 带证书的选举版本（`(fence_token, control_version)` token 优先；token 已置为该读
    /// 观察到的全局最大 token，供 CAS/锁下限）。
    pub certified: Option<XlMeta>,
    /// 选举版本的全部证书槽位（全局槽号）——第一阶段必须保留其中至少一个。
    pub certified_slots: Vec<u16>,
    /// 全部副本（含未提交）的最大 control_version：新版本 = 该值 + 1（防未提交版本被复用）。
    pub max_version: u64,
    /// 全部副本（含未提交）的最大 fence_token。
    pub max_token: u64,
    /// 已解码副本数（含未提交）。
    pub copies: u32,
    /// 损坏副本数（解码失败/键不一致/IO 错误）。
    pub corrupt: u32,
}

impl Store {
    pub async fn open(cfg: StoreConfig) -> Result<Self> {
        // 信任边界：内联阈值不得超过 meta 解码上限，否则写出的 meta 重启后会被自己拒收
        if cfg.inline_threshold > meta::MAX_INLINE {
            return Err(Error::Encode(format!(
                "inline_threshold {} 超过 MAX_INLINE {}",
                cfg.inline_threshold,
                meta::MAX_INLINE
            )));
        }
        // M2b-2 盘数裁决（升级不破 + 多盘大声失败）：
        //   - enabled=false：M1 旧形态，只支持单盘（多盘旧形态无语义，Err 拒配）
        //   - enabled=true 单盘：M2b-1 形态（分片全在 drive 0），合法但无冗余——warn
        //   - enabled=true 多盘：盘数须 ≥ data+parity（8+4 即 ≥12）；2..11 盘是「半冗余」误配 → Err
        let n = cfg.drives.len();
        if n == 0 {
            return Err(Error::Encode("drives 为空".into()));
        }
        if n > 255 {
            return Err(Error::Encode(format!(
                "盘数 {n} 超过 255（ShardRef.drive 为 u8）"
            )));
        }
        // EC 数字域校验（评审 R4：配置是信任边界；u8 相加在 debug 会溢出 panic）
        if cfg.ec.data == 0 || cfg.ec.parity == 0 {
            return Err(Error::Encode("EC data/parity 必须 ≥ 1".into()));
        }
        if cfg.ec.data as u16 + cfg.ec.parity as u16 > 255 {
            return Err(Error::Encode(format!(
                "EC {}+{} 超过 GF(2^8) 上限 255",
                cfg.ec.data, cfg.ec.parity
            )));
        }
        if !cfg.ec.enabled {
            if n != 1 {
                return Err(Error::Encode(format!(
                    "ec.enabled=false（M1 旧形态）只支持单盘，当前 {n} 盘"
                )));
            }
            tracing::warn!("ec.enabled=false：单文件旧形态，无冗余、无内联");
        } else if cfg.cluster.is_some() {
            // M3 集群：本节点盘数只做 self 一致性（本地 3 盘 < 12 是合法节点形态）；
            // data+parity 的全局校验在 ClusterTopology::new（槽位数 ≥ 12）。
            // M4 切片 8：多 set 下自节点盘数 = 各 set 段之和（顺序契约见 ClusterSets::new）。
            let cl = cfg.cluster.as_ref().unwrap();
            // M9 S4：stretch 要求对象字节只进分片（meta 仅元数据，可镜像）——阈值非 0 启动即拒。
            if cl.stretch && cfg.inline_threshold != 0 {
                return Err(Error::Encode(format!(
                    "stretch 要求 inline_threshold=0，实际 {}",
                    cfg.inline_threshold
                )));
            }
            let declared: usize = cl.sets.self_ranges.iter().map(|(_, _, len)| len).sum();
            let flat_self = cl.sets.flat.self_node();
            if declared != n || flat_self.drive_count as usize != n {
                return Err(Error::Encode(format!(
                    "cluster：本节点 {} 声明 {} 盘（各 set 段合计 {declared}），实际 {n} 盘",
                    flat_self.id, flat_self.drive_count
                )));
            }
        } else if n == 1 {
            tracing::warn!("单盘 EC：所有分片同盘，无冗余（多盘冗余需 data_dirs ≥ 12）");
        } else if n < (cfg.ec.data as usize + cfg.ec.parity as usize) {
            return Err(Error::Encode(format!(
                "盘数 {n} 不足 EC {}+{}（多盘须 ≥ {}；单盘可运行但无冗余）",
                cfg.ec.data,
                cfg.ec.parity,
                cfg.ec.data as usize + cfg.ec.parity as usize
            )));
        }

        // 盘身份与初始化（评审 R1）：`.oss.sys` 的存在 = 「已初始化的真盘」，open **不再无条件自建**——
        // 挂载点掉线后挂载点目录仍留在父 fs 上，自建等于把 impostor 当在册盘（写进根盘、假 quorum）。
        // 规则：
        //   - 全部盘都无 `.oss.sys`（真首启）→ 全盘初始化并盖同一部署标识 `.oss.sys/drive-id`；
        //   - 已有在册盘（存在任一 `.oss.sys`）→ 无 sys 的盘一律**按不在册处理**（不创建、warn），
        //     插回/恢复后凭其后 sys 目录自动重新在册（无需重启）；
        //   - 已启动过但缺 drive-id 的盘（旧部署升级）→ 补盖当前部署标识；
        //   - 各盘标识不一致（插错盘/混入别的部署）→ 大声失败。
        // 已知盲区（如实记录）：**首启时**全部盘同时掉线无法与「全新盘」区分，会初始化 impostor——
        // 部署文档要求「首启时确认各盘已挂载」。
        let mut initialized = 0usize;
        let mut ids: Vec<String> = Vec::new();
        for drive in &cfg.drives {
            if matches!(
                tokio::fs::try_exists(layout::sys_dir(drive, "")).await,
                Ok(true)
            ) {
                initialized += 1;
                if let Ok(s) = tokio::fs::read_to_string(layout::sys_dir(drive, "drive-id")).await {
                    let s = s.trim().to_string();
                    if !s.is_empty() && !ids.contains(&s) {
                        ids.push(s);
                    }
                }
            }
        }
        if ids.len() > 1 {
            return Err(Error::Encode(format!(
                "盘部署标识不一致（插错盘？）：{ids:?}"
            )));
        }
        let deployment_id = ids
            .first()
            .cloned()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        if initialized == 0 {
            tracing::warn!("全盘无 .oss.sys：按真首启初始化（新部署标识 {deployment_id}）");
        }
        for (di, drive) in cfg.drives.iter().enumerate() {
            let sys = layout::sys_dir(drive, "");
            let has_sys = matches!(tokio::fs::try_exists(&sys).await, Ok(true));
            if !has_sys {
                if initialized == 0 {
                    // 真首启：初始化
                } else {
                    tracing::warn!(
                        drive = %drive.display(),
                        "盘未初始化或未挂载，按不在册处理（不创建 .oss.sys）"
                    );
                    continue;
                }
            }
            for sub in ["tmp", "trash", "locks"] {
                tokio::fs::create_dir_all(layout::sys_dir(drive, sub)).await?;
            }
            // 盖/补部署标识（写失败上抛：标识是防插错的根，写不进去宁可不启动）
            let id_path = layout::sys_dir(drive, "drive-id");
            if !matches!(tokio::fs::try_exists(&id_path).await, Ok(true)) {
                tokio::fs::write(&id_path, &deployment_id).await?;
            }
            // M3/M4 拓扑指纹（data_dirs 顺序 = 拓扑的一部分；错位 = 分片静默错位 → 大声失败）。
            // 切片 5：记录格式 v2 = `v2 node=X slot=Y`（**去掉全局 slot_count**——追加式扩容
            // 后旧盘 (node,slot) 不变）；读时兼容 v1（忽略 `slots=` 段）。
            // 切片 8：set==0 恒写 v2（单 set 与多 set 的 set0 段逐字节不变）；set>0 写
            // `v3 set=Z node=X slot=Y`（slot=组内槽）；v3+set=0 = 拒启（写路径永不产出）。
            // shrink v4：只有 `cluster-shrink commit` 才原子写 `v4 set=Z node=X slot=Y epoch=E hash=H`
            // （**set=0 也带 set=**，旧解析器对「set= 但非 v3」一律拒收 → 旧二进制不会带着
            // 旧槽表启动）。普通启动（含显式槽表配置）只校验 v1/v2/v3 三元组、绝不改写；
            // 缺记录补写 v1.19 同字节的 v2/v3，commit 前可回退旧二进制。
            // 中间节点/中间 set 加盘会位移其后段 → 记录与现算不符 → 在此拒启（设计 G）。
            if let Some(cl) = cfg.cluster.as_deref() {
                let topo_path = layout::sys_dir(drive, "topo");
                let cur_node = cl.sets.flat.self_node().id.clone();
                let explicit = cl.sets.sets.iter().any(|t| t.slot_map().is_some());
                let epoch = cl.sets.topology_epoch();
                let hash = cl.sets.topology_hash();
                // 该盘属于哪个 set 段：di 落在 self_ranges 的哪一段
                let (cur_set, off, _) = cl
                    .sets
                    .self_ranges
                    .iter()
                    .find(|&(_, off, len)| di >= *off && di < off + len)
                    .copied()
                    .ok_or_else(|| Error::Encode("盘下标不在任何 set 段（内部不一致）".into()))?;
                let cur_slot = (di - off) as u16;
                match tokio::fs::read_to_string(&topo_path).await {
                    Ok(have) => {
                        let have = have.trim();
                        if explicit {
                            if let Some(r) = parse_topo_record_v4(have) {
                                if r.set != cur_set
                                    || r.node != cur_node
                                    || r.slot != cur_slot
                                    || r.epoch != epoch
                                    || r.hash != hash
                                {
                                    return Err(Error::Encode(format!(
                                        "拓扑记录 v4 与配置不符：盘 {} 记录 «{have}»，当前 set={cur_set} node={cur_node} slot={cur_slot} epoch={epoch} hash={hash}。\
                                         epoch/hash 不符常见于 cluster-shrink commit 后仍用旧配置（请改用新拓扑配置启动；commit 后 rollback 不再允许）",
                                        drive.display()
                                    )));
                                }
                            } else if let Some((set, n, s)) = parse_topo_record(have) {
                                // v1/v2/v3 只校验三元组，不改写：v4 只能由 commit 写。
                                if !(set == cur_set && n == cur_node && s == cur_slot) {
                                    return Err(Error::Encode(format!(
                                        "拓扑指纹不符（data_dirs 顺序变化/中间节点加盘？）：盘 {} 记录 «{have}»，当前 set={cur_set} node={cur_node} slot={cur_slot}",
                                        drive.display()
                                    )));
                                }
                            } else {
                                return Err(Error::Encode(format!(
                                    "拓扑记录无法识别（未知更高版本/人为错改？）：盘 {} 记录 «{have}»，当前 set={cur_set} node={cur_node} slot={cur_slot} epoch={epoch} hash={hash}",
                                    drive.display()
                                )));
                            }
                        } else {
                            if parse_topo_record_v4(have).is_some() {
                                return Err(Error::Encode(format!(
                                    "盘 {} 拓扑记录是 v4（显式槽表），但配置未启用显式槽表（[cluster].epoch + [[cluster.slots]]）——配置回退/错配",
                                    drive.display()
                                )));
                            }
                            let ok = parse_topo_record(have).is_some_and(|(set, n, s)| {
                                n == cur_node && s == cur_slot && set == cur_set
                            });
                            if !ok {
                                return Err(Error::Encode(format!(
                                    "拓扑指纹不符（data_dirs 顺序变化/中间节点加盘？）：盘 {} 记录 «{have}»，当前 set={cur_set} node={cur_node} slot={cur_slot}",
                                    drive.display()
                                )));
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        // 与 v1.19 同字节：显式槽表配置也先写 legacy，commit 才升级 v4。
                        let legacy = topo_record(cur_set, &cur_node, cur_slot, None);
                        write_topo_record(&topo_path, &legacy).await?;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }

        let key_cache = key_cache::KeyCache::new(
            cfg.key_cache_max_keys,
            cfg.key_cache_max_total_keys,
            Duration::from_secs(cfg.key_cache_ttl_secs),
        );
        let mpu_ttl = Duration::from_secs(cfg.mpu_index_ttl_secs);
        let store = Self {
            cfg,
            locks: Mutex::new(HashMap::new()),
            quorum_unmet_write: AtomicU64::new(0),
            quorum_unmet_lock: AtomicU64::new(0),
            cluster_locks: Arc::new(lock::LockTable::default()),
            encryption: std::sync::OnceLock::new(),
            writers: Mutex::new(WriterState::default()),
            key_cache,
            mpu_index: mpu_index::MpuIndex::new(mpu_ttl),
            #[cfg(test)]
            local_shard_writes: AtomicU64::new(0),
            #[cfg(test)]
            local_shard_write_delay_ms: AtomicU64::new(0),
            #[cfg(test)]
            shard_range_calls: AtomicU64::new(0),
        };
        // 启动自检：清 tmp/trash 的崩溃残留（对象目录不碰——在途 MPU 暂存区按其 mtime 由 clean 回收）
        store.reap_transient().await?;
        Ok(store)
    }

    /// M5 切片 2：密钥库接线（**前提块**：须在 `open` 成功后调用——掉盘首启若先生成新主密钥，
    /// 盘恢复后既有加密对象全部静默报废；且 provider 先跑会往盘在册扫描里插「无 drive-id 的
    /// `.oss.sys`」污染降级判定）。
    /// 门闩：root 盘 `drive-id` 在册才允许构造/生成；未在册 → Err **且不落任何钥文件**。
    /// 两参数均 None → Err（未调用本函数 = 不启用加密，Store 行为零变化）。
    pub async fn init_encryption(
        &self,
        file_path: Option<PathBuf>,
        kms_dir: Option<PathBuf>,
    ) -> Result<()> {
        if file_path.is_none() && kms_dir.is_none() {
            return Err(Error::Encode(
                "init_encryption：file/kms 至少给一个路径".into(),
            ));
        }
        let marker = layout::sys_dir(self.cfg.root(), "drive-id");
        if !matches!(tokio::fs::try_exists(&marker).await, Ok(true)) {
            return Err(Error::Crypto(format!(
                "根盘未在册（缺 {}）——拒绝初始化密钥库（防掉盘首启生成新主密钥）",
                marker.display()
            )));
        }
        let file = match file_path {
            Some(p) => Some(Arc::new(
                crate::kms::FileKeyProvider::open_or_init(&p).await?,
            )),
            None => None,
        };
        let kms = match kms_dir {
            Some(d) => Some(Arc::new(
                crate::kms::KmsFileProvider::open_or_init(&d).await?,
            )),
            None => None,
        };
        self.encryption
            .set(crypto::EncState { file, kms })
            .map_err(|_| Error::Encode("加密已初始化（init_encryption 不可重复）".into()))
    }

    /// M5 切片 6：密钥库状态**外部只读视图**（oss-server 构造 SK 加密库/装配用）；
    /// 未启用 = None。内部写读路径仍走 `maybe_enc_state`（语义见其注）。
    pub fn enc_state(&self) -> Option<&crypto::EncState> {
        self.encryption.get()
    }

    /// 加密状态（未启用 = None）。**所有**写读路径经此取 provider——SSE-C 分支不需要
    /// provider（`for_write/for_read` 只在 S3/KMS 分支对 None fail-closed），若在此直接
    /// 报错会把「未接线」误伤为 SSE-C 不可用（切片 3 实测踩过）。
    pub(in crate::store) fn maybe_enc_state(&self) -> Option<&crypto::EncState> {
        self.encryption.get()
    }

    pub fn root(&self) -> &Path {
        self.cfg.root()
    }

    /// 集群面访问（None = 单节点，v1.4.0 行为）。oss-server 用它取拓扑与传输。
    pub fn cluster(&self) -> Option<&drives::ClusterConfig> {
        self.cfg.cluster.as_deref()
    }

    /// M9：桶是否 sync 模式（无门 = false）。失败 fail-closed（写入口据此拒写）。
    pub async fn sync_mode(&self, bucket: &str) -> Result<bool> {
        let Some(gate) = &self.cfg.gate else {
            return Ok(false);
        };
        gate.is_sync(bucket).await.map_err(Error::from)
    }

    /// M9：桶复制模式变更后失效门缓存（建桶/删桶/apply）。
    pub fn invalidate_gate(&self, bucket: &str) {
        if let Some(gate) = &self.cfg.gate {
            gate.invalidate(bucket);
        }
    }

    /// M9 S7.2：快照安装后全量失效（不清空 writer 状态，deleting 仍由本地流程管理）。
    pub fn invalidate_gate_all(&self) {
        if let Some(gate) = &self.cfg.gate {
            gate.invalidate_all();
        }
    }

    /// M9 S3：写入口取在途写者守卫。删桶标志置位后拒绝新写（503）。
    pub fn begin_write(&self, bucket: &str) -> Result<WriteGuard<'_>> {
        let mut w = self
            .writers
            .lock()
            .map_err(|_| Error::Io(std::io::Error::other("writer lock poisoned")))?;
        if w.deleting.contains(bucket) {
            return Err(Error::Unavailable("bucket is being deleted".into()));
        }
        *w.active.entry(bucket.to_string()).or_default() += 1;
        Ok(WriteGuard {
            store: self,
            bucket: bucket.to_string(),
        })
    }

    /// 置删桶标志（幂等；已被其它删桶流程置位也返回）。
    pub fn mark_deleting(&self, bucket: &str) {
        if let Ok(mut w) = self.writers.lock() {
            w.deleting.insert(bucket.to_string());
        }
    }

    pub fn unmark_deleting(&self, bucket: &str) {
        if let Ok(mut w) = self.writers.lock() {
            w.deleting.remove(bucket);
            if w.active.get(bucket).copied().unwrap_or(0) == 0 {
                w.active.remove(bucket);
            }
        }
    }

    /// 等待在途写者归零（不改变 deleting）。超时返回 false。
    pub async fn wait_writers_idle(&self, bucket: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let active = self
                .writers
                .lock()
                .map(|w| w.active.get(bucket).copied().unwrap_or(0))
                .unwrap_or(0);
            if active == 0 {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// 等待**全部桶**在途写者归零（CMK 删除隔离后的写屏障；不改变 deleting）。超时 false。
    pub async fn wait_writers_idle_all(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let active: usize = self
                .writers
                .lock()
                .map(|w| w.active.values().sum())
                .unwrap_or(0);
            if active == 0 {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// 置 deleting + 等写者归零（上限 `timeout`）；失败回滚标志。
    pub async fn begin_delete(&self, bucket: &str, timeout: Duration) -> Result<DeletingGuard<'_>> {
        self.mark_deleting(bucket);
        if !self.wait_writers_idle(bucket, timeout).await {
            self.unmark_deleting(bucket);
            return Err(Error::Unavailable(
                "timed out waiting for active writers".into(),
            ));
        }
        Ok(DeletingGuard {
            store: self,
            bucket: bucket.to_string(),
        })
    }

    /// 桶是否为空（各在册盘均无对象目录项；桶不存在视为空）。删桶前置。
    pub async fn bucket_is_empty(&self, bucket: &str) -> Result<bool> {
        layout::validate_bucket_data(bucket)?;
        for drive in &self.cfg.drives {
            let dir = layout::bucket_dir(drive, bucket);
            let mut entries = match tokio::fs::read_dir(&dir).await {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            if entries.next_entry().await?.is_some() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// tee 明文暂存目录（延迟创建；在版本目录之外——失败/取消只删文件，不牵扯 staging）。
    pub fn tee_dir(&self) -> PathBuf {
        self.cfg
            .tee_dir
            .clone()
            .unwrap_or_else(|| layout::sys_dir(self.cfg.root(), "tee"))
    }

    /// quorum 未达计数快照（写/锁分列；`/health/cluster` 的最小信号）。
    /// 聚合读（整对象/大 Range/远端 tier 直读）的缓冲上限检查；超限返回 400 语义。
    pub fn check_buffered_read(&self, size: u64) -> Result<()> {
        read::ensure_buffered_read_allowed(size)
    }

    pub fn quorum_unmet_counts(&self) -> (u64, u64) {
        (
            self.quorum_unmet_write.load(Ordering::Relaxed),
            self.quorum_unmet_lock.load(Ordering::Relaxed),
        )
    }

    /// 写路径 quorum 未达（客户端可见的写失败）时递增；Task 6 的集群提交路径同口径。
    pub(crate) fn bump_quorum_unmet_write(&self) {
        self.quorum_unmet_write.fetch_add(1, Ordering::Relaxed);
    }

    /// 锁 quorum 未达时递增（Task 8 接入）。
    #[allow(dead_code)] // Task 8 消费
    pub(crate) fn bump_quorum_unmet_lock(&self) {
        self.quorum_unmet_lock.fetch_add(1, Ordering::Relaxed);
    }

    fn lock_for(&self, bucket: &str, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.lock_named(format!("{bucket}/{key}"))
    }

    /// 桶级互斥（M2b-2 Task 10）：挡「并发 delete_bucket + put 让桶复活」。
    /// 键前缀 `bucket:` 与对象锁键（`{bucket}/{key}`）不可能同串（桶名/键名均无 `:` 于该位置）。
    fn lock_bucket(&self, bucket: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.lock_named(format!("bucket:{bucket}"))
    }

    fn lock_named(&self, id: String) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        // 回收无人持有的旧条目，但不要每次取锁都全表扫描（热写路径 O(active)）。
        // 阈值内只增不减；超过后一次清理把历史键收敛掉。
        if locks.len() > 4096 {
            locks.retain(|_, v| Arc::strong_count(v) > 1);
        }
        locks
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// 对象锁的完整形态（**所有数据面写路径的统一入口**）：进程内 tokio 互斥 → 跨进程
    /// flock →（集群）quorum 租约锁。顺序恒定（内存锁在前）避免死锁；flock 文件固定锁
    /// drive0 的 `.oss.sys/locks/<sha256(bucket/key)[..16]>.lock`（锁是互斥信号不是数据，
    /// 无需每盘一份）。
    pub(in crate::store) async fn lock_object(&self, bucket: &str, key: &str) -> Result<LockGuard> {
        let local = self.lock_object_local(bucket, key).await?;
        if self.cfg.cluster.is_none() {
            return Ok(local);
        }
        // M3 集群（Task 8）：第三层 quorum 租约锁（顺序恒定防死锁：进程内 → flock → 集群）
        let cluster = self.acquire_cluster_lock(bucket, key).await?;
        Ok(LockGuard {
            _cluster: Some(cluster),
            ..local
        })
    }

    /// 仅本机两层（进程内 tokio 互斥 → 跨进程 flock）。Phase 0 控制面在集群下用本层
    /// 提供跨进程互斥，再单独取 fenced 集群锁（fenced 租约与数据面租约同 key 同 holder，
    /// 且锁表拒绝 fenced 重入，故不能再叠加 `acquire_cluster_lock`）。
    ///
    /// `File::lock()` 是阻塞调用：放进 `spawn_blocking`——多任务争用同一把锁时，
    /// 挂起的是阻塞池线程而不是 async 执行器线程（否则工作线程被 parked 可能饿死持锁任务）。
    pub(in crate::store) async fn lock_object_local(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<LockGuard> {
        let mem = self.lock_for(bucket, key).lock_owned().await;
        let id = {
            use sha2::Digest as _;
            hex::encode(sha2::Sha256::digest(format!("{bucket}/{key}").as_bytes()))
        };
        let path = layout::sys_dir(self.cfg.root(), "locks").join(format!("{}.lock", &id[..16]));
        let file = tokio::fs::File::create(&path).await?.into_std().await;
        let file = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
            file.lock()?;
            Ok(file)
        })
        .await
        .map_err(|e| Error::Encode(format!("锁等待任务异常: {e}")))??;
        Ok(LockGuard {
            _mem: mem,
            _file: file,
            _cluster: None,
        })
    }

    /// 桶级互斥的守卫（不做 flock——桶级操作已有对象锁覆盖写者，这是进程内的窗口收口）。
    fn lock_bucket_owned(
        &self,
        bucket: &str,
    ) -> impl std::future::Future<Output = tokio::sync::OwnedMutexGuard<()>> + '_ {
        self.lock_bucket(bucket).lock_owned()
    }

    /// 桶操作的统一前置。名字校验在此收口：桶目录是 `drive.join(bucket)`，
    /// 不过滤 `..`/绝对路径就会让删桶、列举跑到盘根之外。
    /// 多盘（M2b-2）：任一在册盘上有桶目录即视为存在（drive0 掉线不误报 NoSuchBucket）。
    async fn ensure_bucket(&self, bucket: &str) -> Result<()> {
        layout::validate_bucket_data(bucket)?;
        for drive in &self.cfg.drives {
            if tokio::fs::try_exists(layout::bucket_dir(drive, bucket)).await? {
                return Ok(());
            }
        }
        Err(Error::NoSuchBucket(bucket.to_string()))
    }

    pub async fn create_bucket(&self, bucket: &str) -> Result<()> {
        layout::validate_bucket(bucket)?;
        let _bguard = self.lock_bucket_owned(bucket).await;
        // 集群：先查全节点（评审：静默部分建会让缺桶节点 404——分片分布确定（shard % slot_count），
        // 落不到该节点的桶永不靠懒自愈修复；任一节点不可达 → 上抛 fail-closed）
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                let names = cl.transport.list_bucket_dirs(&n.id).await?;
                if names.iter().any(|b| b == bucket) {
                    return Err(Error::BucketAlreadyExists(bucket.to_string()));
                }
            }
        }
        // 多盘：命名空间镜像——每盘各建一份；已存在（任一盘）= BucketAlreadyExists
        let mut created: Vec<&PathBuf> = Vec::new();
        for drive in &self.cfg.drives {
            let dir = layout::bucket_dir(drive, bucket);
            match tokio::fs::create_dir(&dir).await {
                Ok(()) => created.push(drive),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Err(Error::BucketAlreadyExists(bucket.to_string()));
                }
                Err(e) => {
                    // 部分建失败：回滚已建目录，保持命名空间镜像一致
                    for d in &created {
                        let _ = tokio::fs::remove_dir(layout::bucket_dir(d, bucket)).await;
                    }
                    return Err(e.into());
                }
            }
        }
        // 集群：广播建目录（幂等）；失败上抛（fail-closed——部分建会让缺桶节点 404，
        // 运维出路：删空桶重试或让写路径懒自愈补齐）
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                cl.transport.ensure_bucket(&n.id, bucket).await?;
            }
        }
        Ok(())
    }

    pub async fn bucket_exists(&self, bucket: &str) -> Result<bool> {
        layout::validate_bucket_data(bucket)?;
        for drive in &self.cfg.drives {
            if tokio::fs::try_exists(layout::bucket_dir(drive, bucket)).await? {
                return Ok(true);
            }
        }
        // 集群：任一节点有即存在；不可达 → 上抛（fail-closed，不把「查不到」伪装成「不存在」）
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                let names = cl.transport.list_bucket_dirs(&n.id).await?;
                if names.iter().any(|b| b == bucket) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        // 保留命名空间对 S3 不可见：删它等于删它不存在的桶（而非向调用方确认它存在）
        if layout::is_system_bucket(bucket) {
            return Err(Error::NoSuchBucket(bucket.to_string()));
        }
        // 桶级互斥（M2b-2 Task 10 收口）：与「写者的桶窗口」互斥——写者窗口内先落对象目录，
        // 此后本检查见非空必拒；窗口外删除成功 → 迟到的写者 ensure 失败 NoSuchBucket。不复活的证明在测试。
        let _bguard = self.lock_bucket_owned(bucket).await;
        self.ensure_bucket(bucket).await?;
        // 评审 R2：不在册盘上的副本删不到——静默当空/成功会让「插回后桶（连同对象）复活」。
        // fail-closed：任一配置盘不在册 → 拒绝删桶（而不是把缺席盘当空桶）。
        for drive in &self.cfg.drives {
            if !drives::drive_up(drive).await {
                return Err(Error::QuorumUnmet(format!(
                    "盘 {} 不在册，删桶中止（防插回复活）",
                    drive.display()
                )));
            }
        }
        // 任一在册盘上还有对象目录就拒绝（S3 语义）
        if !self.bucket_is_empty(bucket).await? {
            return Err(Error::BucketNotEmpty(bucket.to_string()));
        }
        // 集群：逐节点「空检查 + 删」（服务端原子做）；任一节点不可达/非空 → 中止。
        // 部分节点已删是自洽的：全局存在性 = 任一节点有（本函数上方的 bucket_exists 同口径）；
        // 缺桶节点的目录随对象写入懒自愈，重试删桶幂等。
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                cl.transport.delete_bucket_dir(&n.id, bucket).await?;
            }
        }
        for drive in &self.cfg.drives {
            match tokio::fs::remove_dir(layout::bucket_dir(drive, bucket)).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
                    return Err(Error::BucketNotEmpty(bucket.to_string()));
                }
                Err(e) => return Err(e.into()),
            }
        }
        self.invalidate_bucket_caches(bucket);
        Ok(())
    }

    /// M9 S3：sync 桶物理删除——逐盘把桶目录原子 rename 到
    /// `.oss.sys/trash/<bucket>/<uuid>`，成功后 best-effort 清理；rename 后桶即刻不可见，
    /// 残留 tombstone 由下次删除/重试清掉。桶已不存在 = 幂等成功（不重建目录）。
    /// 仅 sync 流程使用；M7 async 保持 [`Self::delete_bucket`] 语义。
    pub async fn delete_bucket_sync(&self, bucket: &str) -> Result<()> {
        layout::validate_bucket_data(bucket)?;
        let _bguard = self.lock_bucket_owned(bucket).await;
        if !self.bucket_exists(bucket).await? {
            return Ok(());
        }
        for drive in &self.cfg.drives {
            if !drives::drive_up(drive).await {
                return Err(Error::QuorumUnmet(format!(
                    "盘 {} 不在册，删桶中止（防插回复活）",
                    drive.display()
                )));
            }
        }
        if !self.bucket_is_empty(bucket).await? {
            return Err(Error::BucketNotEmpty(bucket.to_string()));
        }
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                cl.transport.delete_bucket_dir(&n.id, bucket).await?;
            }
        }
        let gen_id = uuid::Uuid::new_v4().to_string();
        let mut tombstones = Vec::new();
        for drive in &self.cfg.drives {
            let src = layout::bucket_dir(drive, bucket);
            if !tokio::fs::try_exists(&src).await? {
                continue;
            }
            let trash = layout::sys_dir(drive, "trash").join(bucket);
            // 上一代残留先清（失败留待下次）；同桶锁内无并发删桶。
            let _ = tokio::fs::remove_dir_all(&trash).await;
            tokio::fs::create_dir_all(&trash).await?;
            let dst = trash.join(&gen_id);
            match tokio::fs::rename(&src, &dst).await {
                Ok(()) => tombstones.push(dst),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        for dst in tombstones {
            if let Err(e) = tokio::fs::remove_dir_all(&dst).await {
                tracing::warn!(path = %dst.display(), error = %e, "sync 桶 tombstone 清理失败（留待重试）");
            }
        }
        self.invalidate_bucket_caches(bucket);
        Ok(())
    }

    /// M9 I-1：Raft 启动对账（plan §5）——日志是事实源，但物理目录可能缺失（apply 与
    /// mkdir 之间崩溃）或残留（delete 副作用失败）。`rows` = `buckets` 表全量桶名：
    /// - 有行：每块在册盘补建桶目录（幂等）；
    /// - 无行的桶目录：空目录删除，非空目录改名到 `.oss.sys/orphan/<name>.<uuid>`
    ///   （绝不删除非空——孤儿目录可能含未入账数据，留给运维甄别）。
    ///
    /// 幂等；单盘失败只告警不阻塞启动（下次重启重试）。
    pub async fn reconcile_bucket_dirs(&self, rows: &[String]) {
        let known: HashSet<&str> = rows.iter().map(String::as_str).collect();
        for bucket in rows {
            if layout::is_system_bucket(bucket) {
                continue; // 保留命名空间不归控制面对账管
            }
            if let Err(e) = layout::validate_bucket_data(bucket) {
                tracing::warn!(bucket = %bucket, error = %e, "启动对账：桶名非法，跳过");
                continue;
            }
            for drive in &self.cfg.drives {
                let dir = layout::bucket_dir(drive, bucket);
                if let Err(e) = tokio::fs::create_dir_all(&dir).await {
                    tracing::warn!(path = %dir.display(), error = %e, "启动对账：补建桶目录失败");
                }
            }
        }
        for drive in &self.cfg.drives {
            let mut entries = match tokio::fs::read_dir(drive).await {
                Ok(e) => e,
                Err(e) => {
                    tracing::warn!(drive = %drive.display(), error = %e, "启动对账：列举盘失败");
                    continue;
                }
            };
            loop {
                let entry = match entries.next_entry().await {
                    Ok(Some(e)) => e,
                    Ok(None) => break,
                    Err(e) => {
                        tracing::warn!(drive = %drive.display(), error = %e, "启动对账：读目录项失败");
                        break;
                    }
                };
                if !entry.file_type().await.map(|t| t.is_dir()).unwrap_or(false) {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if layout::is_system_bucket(&name) || known.contains(name.as_str()) {
                    continue;
                }
                let src = entry.path();
                let _bguard = self.lock_bucket_owned(&name).await;
                // 空目录直接删；非空（或并发写入）改名隔离。
                match tokio::fs::remove_dir(&src).await {
                    Ok(()) => tracing::info!(path = %src.display(), "启动对账：删除无行的空桶目录"),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => {
                        let orphan = layout::sys_dir(drive, "orphan");
                        if let Err(e) = tokio::fs::create_dir_all(&orphan).await {
                            tracing::warn!(path = %orphan.display(), error = %e, "启动对账：建 orphan 目录失败");
                            continue;
                        }
                        let dst = orphan.join(format!("{name}.{}", uuid::Uuid::new_v4()));
                        match tokio::fs::rename(&src, &dst).await {
                            Ok(()) => {
                                tracing::warn!(bucket = %name, dst = %dst.display(), "启动对账：无行的非空桶目录已隔离")
                            }
                            Err(e) => {
                                tracing::warn!(bucket = %name, error = %e, "启动对账：隔离孤儿桶目录失败")
                            }
                        }
                    }
                }
            }
        }
    }

    pub async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        // 评审 R3：各盘取并集（drive0 掉线不得让列举静默变空）；创建时间取首个见到该桶的盘。
        let mut out: Vec<BucketInfo> = Vec::new();
        for drive in &self.cfg.drives {
            let mut entries = match tokio::fs::read_dir(drive).await {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            while let Some(entry) = entries.next_entry().await? {
                if !entry.file_type().await?.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if layout::is_system_bucket(&name) || out.iter().any(|b| b.name == name) {
                    continue;
                }
                let nanos = entry
                    .metadata()
                    .await
                    .ok()
                    .and_then(|m| m.created().or_else(|_| m.modified()).ok())
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos() as i64)
                    .unwrap_or(0);
                out.push(BucketInfo {
                    name,
                    creation_nanos: nanos,
                });
            }
        }
        // 集群：并集各节点桶目录（桶是广播镜像，掉线节点少一路并集不丢项；不可达 warn 跳过）。
        // 远端独有名字的 creation_nanos 记 0（「首个见到」口径：本机没有它的 mtime）。
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                match cl.transport.list_bucket_dirs(&n.id).await {
                    Ok(names) => {
                        for name in names {
                            if layout::is_system_bucket(&name) || out.iter().any(|b| b.name == name)
                            {
                                continue;
                            }
                            out.push(BucketInfo {
                                name,
                                creation_nanos: 0,
                            });
                        }
                    }
                    Err(e) => {
                        tracing::warn!(node = %n.id, error = %e, "远端桶列表不可达（少一路并集）")
                    }
                }
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// 读 meta：逐盘读取，**秩最大者胜**（`XlMeta::rank() = (max_epoch, 链尾 mod_time)`——
    /// epoch 单调优先，墙钟回拨不再让旧副本翻盘；老 meta 无 epoch 按 0 参与排秩）。
    ///
    /// 多盘契约（铁律②读侧）：meta 在每盘各一份，多数情况内容相同；跨盘不一致 = 撕裂写
    /// 的中间态（某盘已翻转、某盘未翻转）——旧的那份必然指向旧版本，取最新即取已提交版本。
    /// 单盘 meta 损坏/键不一致 → warn 跳过（其余盘可服务）；**一个可用副本都没有但见过损坏
    /// 副本** → `Err(CorruptMeta)`（fail-closed，不把「盘上有坏 meta」伪装成 404）。
    async fn read_meta(&self, bucket: &str, key: &str) -> Result<Option<XlMeta>> {
        if self.cfg.cluster.is_some() {
            return self.read_meta_cluster(bucket, key, false).await;
        }
        self.read_meta_local(bucket, key).await
    }

    /// 数据面单机/多盘 meta 扫描：`rank()` 最大者胜；一个可用副本都没有但见过损坏
    /// 副本 → `Err(CorruptMeta)`（fail-closed）。控制对象走 [`Self::read_control`]。
    async fn read_meta_local(&self, bucket: &str, key: &str) -> Result<Option<XlMeta>> {
        // 路径先统一解析（错误口径同串行：首个坏路径即上抛），再并发读各盘；
        // 结果按盘序处理，秩并列时仍取靠前盘——与逐盘串行版逐字节一致。
        let paths = self
            .cfg
            .drives
            .iter()
            .map(|drive| Ok(layout::object_dir_for(drive, bucket, key)?.join(meta::META_FILE)))
            .collect::<Result<Vec<_>>>()?;
        let reads = futures::future::join_all(paths.iter().map(tokio::fs::read));
        let mut best: Option<((u64, i64), XlMeta)> = None;
        let mut corrupt: Option<String> = None;
        for (path, read) in paths.iter().zip(reads.await) {
            match read {
                Ok(bytes) => match XlMeta::decode(&bytes) {
                    Ok(m) if m.object_key == key => {
                        let t = m.rank();
                        if best.as_ref().is_none_or(|(bt, _)| t > *bt) {
                            best = Some((t, m));
                        }
                    }
                    Ok(m) => {
                        // 键一致性：目录名与 xl.meta 记录的键不符 = 元数据错位，不服务错误内容
                        corrupt = Some(format!(
                            "键不一致：请求 {key:?}，xl.meta 中为 {:?}",
                            m.object_key
                        ));
                        tracing::warn!(path = %path.display(), "meta 键不一致，跳过该盘");
                    }
                    Err(e) => {
                        corrupt = Some(e.to_string());
                        tracing::warn!(path = %path.display(), error = %e, "meta 解码失败，跳过该盘");
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    // 评审 R6：单盘 IO 错误（EIO/EACCES）降级为跳过该盘——与解码损坏同口径，
                    // 其余副本仍可服务；全盘不可用且见过错误 → 仍 fail-closed（corrupt 分支）
                    corrupt = Some(e.to_string());
                    tracing::warn!(path = %path.display(), error = %e, "meta 读取失败，跳过该盘");
                }
            }
        }
        match best {
            Some((_, m)) => Ok(Some(m)),
            None => match corrupt {
                Some(why) => Err(Error::CorruptMeta(why)),
                None => Ok(None),
            },
        }
    }

    /// 控制对象读（唯一聚合入口）：只在**带提交证书**的副本中按 `(fence_token,
    /// control_version)` token 优先选举——更新写者的高 token 不会被旧版本的残余证书遮蔽。
    /// 返回全部观测值供调用方做 fail-closed/版本推进判定；本身不因「无证书」报错。
    pub(in crate::store) async fn read_control(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<ControlRead> {
        if self.cfg.cluster.is_some() {
            return self.read_control_cluster(bucket, key).await;
        }
        self.read_control_local(bucket, key, None).await
    }

    /// 控制对象公开读：有证书 → 返回证书版本；无证书但有未提交/损坏副本 →
    /// `CorruptMeta`（fail-closed，**绝不**把「无法判定」伪装成缺席）；副本为零 → 缺席。
    /// 集群覆盖 < Q_s 已在 `read_control_cluster` 内 fail-closed。
    pub(in crate::store) async fn read_control_strict(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<Option<XlMeta>> {
        let st = self.read_control(bucket, key).await?;
        if st.certified.is_some() {
            return Ok(st.certified);
        }
        if st.copies > 0 || st.corrupt > 0 {
            return Err(Error::CorruptMeta(format!(
                "控制对象 {key:?} 无提交证书但存在 {} 份副本（{} 份损坏）：无法判定可见版本",
                st.copies, st.corrupt
            )));
        }
        Ok(None)
    }

    /// 单机/多盘控制对象扫描。槽号 = 盘下标（单机从 0 起）。
    ///
    /// `min_coverage`：节点本地控制传入多数派 W——可达盘 < W → `QuorumUnmet`（读写
    /// quorum 相交），只扫描可达盘；`None` = 数据面原语义（任一盘不在册即 fail-closed）。
    async fn read_control_local(
        &self,
        bucket: &str,
        key: &str,
        min_coverage: Option<usize>,
    ) -> Result<ControlRead> {
        let mut up = Vec::new();
        for (d, drive) in self.cfg.drives.iter().enumerate() {
            if drives::drive_up(drive).await {
                up.push(d);
            }
        }
        match min_coverage {
            Some(w) if up.len() < w => {
                return Err(Error::QuorumUnmet(format!(
                    "控制对象 {key:?} 本机盘覆盖 {}/{} < local quorum {w}：fail-closed",
                    up.len(),
                    self.cfg.drives.len()
                )));
            }
            None if up.len() != self.cfg.drives.len() => {
                return Err(Error::CorruptMeta(format!(
                    "控制对象 {key:?} 本机盘不在册：无法证明缺席/版本，fail-closed"
                )));
            }
            _ => {}
        }
        let paths =
            up.iter()
                .map(|d| {
                    Ok(layout::object_dir_for(&self.cfg.drives[*d], bucket, key)?
                        .join(meta::META_FILE))
                })
                .collect::<Result<Vec<_>>>()?;
        let reads = futures::future::join_all(paths.iter().map(tokio::fs::read));
        let mut certified: Vec<(u16, XlMeta)> = Vec::new();
        let mut st = ControlRead {
            certified: None,
            certified_slots: Vec::new(),
            max_version: 0,
            max_token: 0,
            copies: 0,
            corrupt: 0,
        };
        for ((d, path), read) in up.iter().zip(paths.iter()).zip(reads.await) {
            match read {
                Ok(bytes) => match XlMeta::decode(&bytes) {
                    Ok(m) if m.object_key == key => {
                        st.copies += 1;
                        st.max_version = st.max_version.max(m.control_version.unwrap_or(0));
                        st.max_token = st.max_token.max(m.fence_token.unwrap_or(0));
                        if m.control_committed == Some(true) {
                            certified.push((*d as u16, m));
                        }
                    }
                    Ok(m) => {
                        st.corrupt += 1;
                        tracing::warn!(
                            path = %path.display(),
                            "控制对象 meta 键不一致（{:?}），跳过该盘",
                            m.object_key
                        );
                    }
                    Err(e) => {
                        st.corrupt += 1;
                        tracing::warn!(path = %path.display(), error = %e, "控制对象 meta 解码失败，跳过该盘");
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    st.corrupt += 1;
                    tracing::warn!(path = %path.display(), error = %e, "控制对象 meta 读取失败，跳过该盘");
                }
            }
        }
        Self::elect_control(key, &certified, Vec::new(), st)
    }

    /// 集群控制对象读：**全量扇出**（控制读低频；覆盖率提前停会漏掉部分证书/副本，
    /// Critical B）→ 覆盖 ≥ Q_s → token 优先选举 → 缺席/不可判定判定由调用方做。
    async fn read_control_cluster(&self, bucket: &str, key: &str) -> Result<ControlRead> {
        // 混版 / 未理解证书协议的节点会给出错误可见性 → 可达 peer 必须全部支持；
        // 不可达 peer 在读路径由覆盖率 fail-closed 兜底（写路径要求全可达）。
        self.ensure_control_quorum_compatible(true).await?;
        use futures::StreamExt as _;
        let cl = self.cfg.cluster.as_deref().expect("cluster 分支");
        let q_s = self.cfg.ec.data as usize + 1;
        let n = cl.sets.flat.slot_count() as usize;
        // 缺席/唯一证书证明要求任意两个 Q_s 读集相交：2*Q_s > N。不满足时任何「副本为零
        // → 缺席」都可能是漏读（如 3×2/Q_s=3），控制读必须 fail-closed。
        if 2 * q_s <= n {
            return Err(Error::Unsupported(format!(
                "控制读要求 2*Q_s > N（当前 Q_s={q_s}, N={n}）：拓扑无法证明缺席，fail-closed"
            )));
        }
        let self_id = cl.sets.flat.self_node().id.clone();
        let base = self.slot_base();

        let mut certified: Vec<(u16, XlMeta)> = Vec::new();
        let mut remote_certified: Vec<(Vec<u16>, XlMeta)> = Vec::new();
        let mut covered = 0usize;
        let mut st = ControlRead {
            certified: None,
            certified_slots: Vec::new(),
            max_version: 0,
            max_token: 0,
            copies: 0,
            corrupt: 0,
        };

        // 本机各盘（NotFound 也是确定性观察；IO/解码错误不计覆盖但计损坏）
        for (d, drive) in self.cfg.drives.iter().enumerate() {
            if !drives::drive_up(drive).await {
                continue;
            }
            let path = layout::object_dir_for(drive, bucket, key)?.join(meta::META_FILE);
            match tokio::fs::read(&path).await {
                Ok(bytes) => match XlMeta::decode(&bytes) {
                    Ok(m) if m.object_key == key => {
                        covered += 1;
                        st.copies += 1;
                        st.max_version = st.max_version.max(m.control_version.unwrap_or(0));
                        st.max_token = st.max_token.max(m.fence_token.unwrap_or(0));
                        if m.control_committed == Some(true) {
                            certified.push((base + d as u16, m));
                        }
                    }
                    Ok(m) => {
                        st.corrupt += 1;
                        tracing::warn!(
                            drive = %drive.display(),
                            "控制对象 meta 键不一致（{:?}），跳过该盘",
                            m.object_key
                        );
                    }
                    Err(e) => {
                        st.corrupt += 1;
                        tracing::warn!(drive = %drive.display(), error = %e, "控制对象 meta 解码失败");
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => covered += 1,
                Err(e) => {
                    st.corrupt += 1;
                    tracing::warn!(drive = %drive.display(), error = %e, "控制对象 meta 读取失败");
                }
            }
        }

        // 全量扇出：控制读必须看到每个可达节点的证书/副本（不因本机覆盖够数而提前停）。
        let mut futs = futures::stream::FuturesUnordered::new();
        for n in &cl.sets.flat.nodes {
            if n.id == self_id {
                continue;
            }
            let r = crate::mesh::MetaRead {
                bucket: bucket.into(),
                key: key.into(),
            };
            let node = n.id.clone();
            futs.push(async move {
                let res = cl.transport.read_meta(&node, r).await;
                (node, res)
            });
        }
        while let Some((node, res)) = futs.next().await {
            match res {
                Ok(snap) => {
                    covered += snap.slots_ok as usize;
                    st.copies += snap.copies;
                    st.corrupt += snap.corrupt;
                    st.max_version = st.max_version.max(snap.max_version);
                    st.max_token = st.max_token.max(snap.max_token);
                    if let Some(meta_bytes) = snap.meta {
                        match XlMeta::decode(&meta_bytes) {
                            Ok(m) if m.object_key == key => {
                                remote_certified.push((snap.certified_slots, m))
                            }
                            Ok(m) => {
                                st.corrupt += 1;
                                tracing::warn!(
                                    node = %node,
                                    "远端控制对象键不一致：{:?}",
                                    m.object_key
                                );
                            }
                            Err(e) => {
                                st.corrupt += 1;
                                tracing::warn!(node = %node, error = %e, "远端控制对象解码失败");
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(node = %node, error = %e, "远端控制对象读取失败（覆盖不计）")
                }
            }
        }

        if covered < q_s {
            return Err(Error::CorruptMeta(format!(
                "控制对象 meta 覆盖不足 quorum：{covered}/{q_s}（分区/节点不可达时拒绝读，fail-closed）"
            )));
        }
        Self::elect_control(key, &certified, remote_certified, st)
    }

    /// 汇总本地 + 远端证书副本：token 优先选举；同版本（忽略 fence_token）分叉 → fail-closed；
    /// `certified_slots` 收集选举版本的全部证书槽位。
    fn elect_control(
        key: &str,
        local: &[(u16, XlMeta)],
        remote: Vec<(Vec<u16>, XlMeta)>,
        mut st: ControlRead,
    ) -> Result<ControlRead> {
        let elected = local
            .iter()
            .map(|(_, m)| m)
            .chain(remote.iter().map(|(_, m)| m))
            .max_by_key(|m| (m.fence_token.unwrap_or(0), m.control_version.unwrap_or(0)))
            .cloned();
        let Some(mut chosen) = elected else {
            return Ok(st);
        };
        let version = chosen.control_version.unwrap_or(0);
        st.certified_slots = local
            .iter()
            .filter(|(_, m)| m.control_version.unwrap_or(0) == version)
            .map(|(slot, _)| *slot)
            .chain(
                remote
                    .iter()
                    .filter(|(_, m)| m.control_version.unwrap_or(0) == version)
                    .flat_map(|(slots, _)| slots.iter().copied()),
            )
            .collect();
        st.certified_slots.sort_unstable();
        st.certified_slots.dedup();
        // 同版本（忽略 fence_token——补偿回滚会用旧内容 + 新 token）不同内容 = 分叉
        let mut seen: Option<[u8; 32]> = None;
        for m in local
            .iter()
            .map(|(_, m)| m)
            .chain(remote.iter().map(|(_, m)| m))
            .filter(|m| m.control_version.unwrap_or(0) == version)
        {
            let mut logical = m.clone();
            logical.fence_token = None;
            let h = crate::mesh::content_hash(&logical.encode()?);
            match seen {
                Some(prev) if prev != h => {
                    return Err(Error::CorruptMeta(format!(
                        "控制对象 {key:?} 同版本分叉：v{version} 有多份不同内容"
                    )));
                }
                _ => seen = Some(h),
            }
        }
        chosen.fence_token = Some(st.max_token);
        st.certified = Some(chosen);
        Ok(st)
    }

    /// 集群数据面 meta 读 = 覆盖率快路径（Task 6 / 计划 D1）：并发问本机各盘 + 全 peer，
    /// **覆盖 ≥ Q_s 即取最新并停**（取消掉队者——SIGSTOP 节点不再拖尾延迟）；
    /// **收完全部仍覆盖 < Q_s → Err(CorruptMeta)**（fail-closed；内联对象的数据也在 meta
    /// 里，覆盖不足时返回旧副本等于破坏 quorum 读语义——验收⑤的 500 口径同此）。
    /// 相交证明：提交 ≥Q_s 与读覆盖 ≥Q_s 在槽位域必相交 → 最新已提交版本必在覆盖内；
    /// 覆盖 ≥Q_s 且无副本 → 缺席可证明（任何已提交副本都落在覆盖交集里）。
    /// `full=false` 快路径提前停；`full=true` 收满全部响应（get_object 的回退一次）。
    /// 控制对象不走这里——见 [`Self::read_control_cluster`]（全量扇出 + 证书选举）。
    async fn read_meta_cluster(
        &self,
        bucket: &str,
        key: &str,
        full: bool,
    ) -> Result<Option<XlMeta>> {
        // DP-0：混版集群在扇出前 fail-closed（集群读吞传输错 → 不清 503 会退化成 500）。
        self.ensure_data_plane_compatible().await?;
        use futures::StreamExt as _;
        let cl = self.cfg.cluster.as_deref().expect("cluster 分支");
        let q_s = self.cfg.ec.data as usize + 1;
        let self_id = cl.sets.flat.self_node().id.clone();

        let mut best: Option<((u64, i64), XlMeta)> = None;
        let mut corrupt: Option<String> = None;
        let mut covered = 0usize;

        // 本机各盘扫描（就地计数：NotFound 也是确定性观察；IO/解码错误不计）
        for drive in &self.cfg.drives {
            if !drives::drive_up(drive).await {
                continue;
            }
            let path = layout::object_dir_for(drive, bucket, key)?.join(meta::META_FILE);
            match tokio::fs::read(&path).await {
                Ok(bytes) => match XlMeta::decode(&bytes) {
                    Ok(m) if m.object_key == key => {
                        covered += 1;
                        let t = m.rank();
                        if best.as_ref().is_none_or(|(bt, _)| t > *bt) {
                            best = Some((t, m));
                        }
                    }
                    Ok(m) => {
                        corrupt = Some(format!(
                            "键不一致：请求 {key:?}，xl.meta 中为 {:?}",
                            m.object_key
                        ));
                    }
                    Err(e) => corrupt = Some(e.to_string()),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => covered += 1,
                Err(e) => corrupt = Some(e.to_string()),
            }
        }

        // 远端并发；每到一个响应即累计覆盖，够数立刻出循环（未完成的 future 直接丢弃）
        if covered < q_s {
            let mut futs = futures::stream::FuturesUnordered::new();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                let r = crate::mesh::MetaRead {
                    bucket: bucket.into(),
                    key: key.into(),
                };
                let node = n.id.clone();
                futs.push(async move {
                    let res = cl.transport.read_meta(&node, r).await;
                    (node, res)
                });
            }
            while let Some((node, res)) = futs.next().await {
                match res {
                    Ok(snap) => {
                        covered += snap.slots_ok as usize;
                        if let Some(meta_bytes) = snap.meta {
                            match XlMeta::decode(&meta_bytes) {
                                Ok(m) if m.object_key == key => {
                                    let t = m.rank();
                                    if best.as_ref().is_none_or(|(bt, _)| t > *bt) {
                                        best = Some((t, m));
                                    }
                                }
                                Ok(m) => {
                                    corrupt = Some(format!(
                                        "远端 {node} 键不一致：xl.meta 中为 {:?}",
                                        m.object_key
                                    ));
                                }
                                Err(e) => corrupt = Some(format!("远端 {node} 解码失败: {e}")),
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(node = %node, error = %e, "远端 meta 读取失败（覆盖不计）")
                    }
                }
                if covered >= q_s && !full {
                    break; // 取消掉队者（回退模式收满全部）
                }
            }
        }

        if covered < q_s {
            return Err(Error::CorruptMeta(format!(
                "meta 覆盖不足 quorum：{covered}/{q_s}（分区/节点不可达时拒绝读，fail-closed）"
            )));
        }
        match best {
            Some((_, m)) => Ok(Some(m)),
            None => match corrupt {
                Some(why) => Err(Error::CorruptMeta(why)),
                None => Ok(None),
            },
        }
    }

    /// 全量扇出版（不提前停）：get_object 在快路径集合的数据轮失败后的**回退一次**——
    /// 防「提前停时恰有掉队者持最新已提交版本」的小窗口（Task 6 末位评审项）。
    /// 单节点退化为普通 read_meta。
    async fn read_meta_full(&self, bucket: &str, key: &str) -> Result<Option<XlMeta>> {
        if self.cfg.cluster.is_some() {
            return self.read_meta_cluster(bucket, key, true).await;
        }
        self.read_meta(bucket, key).await
    }

    /// 单盘写 meta：`xl.meta.new` 写 + fsync，再 rename 覆盖 `xl.meta`（该盘的提交点）。
    /// `fsync=true` 时在 rename 之后补**目录 fsync**（M2b-2 Task 9：rename 的持久化屏障）。
    pub(in crate::store) async fn write_meta_on(
        &self,
        drive: &Path,
        bucket: &str,
        key: &str,
        m: &XlMeta,
    ) -> Result<()> {
        let dir = layout::object_dir_for(drive, bucket, key)?;
        // 目录可能不存在：版本控制 delete marker 可在「键从未有过数据目录」时落 meta
        // （put/mpu 都在桶窗口预建目录；marker 路径没有）——与多盘/集群分支对齐
        tokio::fs::create_dir_all(&dir).await?;
        let new_path = dir.join(meta::META_NEW_FILE);
        let mut f = tokio::fs::File::create(&new_path).await?;
        f.write_all(&m.encode()?).await?;
        f.flush().await?;
        if self.cfg.fsync {
            f.sync_all().await?;
        }
        drop(f);
        tokio::fs::rename(&new_path, dir.join(meta::META_FILE)).await?;
        if self.cfg.fsync {
            Self::sync_dir(&dir).await;
        }
        Ok(())
    }

    /// 目录 fsync（rename 的持久化屏障）。部分文件系统对目录 O_RDONLY fsync 返回 EINVAL——
    /// 忽略并 warn：目录 fsync 的物理保证需按盘上文件系统复核（ext4/XFS 之外的语义不在 M2b 范围）。
    pub(in crate::store) async fn sync_dir(dir: &Path) {
        if let Ok(f) = tokio::fs::File::open(dir).await
            && let Err(e) = f.sync_all().await
        {
            tracing::warn!(dir = %dir.display(), error = %e, "目录 fsync 失败（容忍；断电保证需按文件系统复核）");
        }
    }

    /// 写 meta（提交点），返回成功翻转的槽位数。
    ///
    /// 三分支（Task 6）：
    /// - **集群**（cluster Some）：两阶段 + **翻转 ≥ Q_s 才提交**（评审 P1：对端 RPC
    ///   超时/崩溃是常态——「≥1 翻转即提交」会让已 ack 的写从读视角消失）+ 失败重试
    ///   一次 + 不足**补偿回滚**（写者持 `old`）。见 [`Self::write_meta_cluster`]。
    /// - 单盘（drives.len()==1，未配集群）：唯一一份 meta 就是提交点（M2b-1 原样）。
    /// - 单节点多盘：M2b-2 两阶段（prepare 全盘 ≥ data+1 → flip；**≥1 翻转即已提交**，
    ///   本机读扫全部副本因此可见；kill9 的 `FLIP_K` 测试口径依赖此语义，勿动）。
    pub(in crate::store) async fn write_meta(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        old: Option<&XlMeta>,
    ) -> Result<usize> {
        self.write_meta_fenced(bucket, key, m, old, None).await
    }

    /// 带 fence token 的写 meta（Phase 0 控制对象）：`fence_token = None` 为数据面旧行为
    /// （逐字节不变）；`Some(t)` 在每槽 rename 前校验当前已提交 meta 的 token——过期槽
    /// 不计入翻转，全部过期返回 `Error::Conflict`（不是 QuorumUnmet）。
    pub(in crate::store) async fn write_meta_fenced(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        old: Option<&XlMeta>,
        fence_token: Option<u64>,
    ) -> Result<usize> {
        self.write_meta_fenced_mode(bucket, key, m, old, fence_token, false, &[])
            .await
    }

    /// 控制对象第一阶段写：`preserve` = 已提交旧证书副本的候选槽位（按优先级）。
    /// 翻转集 = 可达槽位中排除**首个可准备的候选**后按槽号取前 Q_s（集群）或全部
    /// （单机多盘）；候选全部不可准备 → fail-closed，绝不覆盖旧值的最后一份副本。
    pub(in crate::store) async fn write_meta_fenced_preserving(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        old: Option<&XlMeta>,
        fence_token: u64,
        preserve: &[u16],
    ) -> Result<usize> {
        self.write_meta_fenced_mode(bucket, key, m, old, Some(fence_token), false, preserve)
            .await
    }

    /// 控制对象提交证书（两阶段提交第二阶段）：同 token 写入 `control_committed = Some(true)`
    /// 的 meta。提交侧对「当前 token == 本次 token 且当前是该版本第一阶段数据」放行
    /// （标记沿用数据阶段的 token，不推进高水位）。标记阶段**不做补偿回滚**——证书一旦
    /// 落盘就是提交点，撤销证书比留下数据残骸更危险。
    pub(in crate::store) async fn write_meta_marker(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        fence_token: u64,
        preserve: &[u16],
    ) -> Result<usize> {
        self.write_meta_fenced_mode(bucket, key, m, None, Some(fence_token), true, preserve)
            .await
    }

    /// 本机控制写第一阶段（**不扇出**）：与 [`Self::write_meta_fenced_preserving`] 的
    /// 单机/多盘分支相同，但即使配置了集群也只用本机盘；`quorum` 覆盖本地盘 quorum
    /// （节点本地控制用多数派 W，数据面仍用 `ec.data + 1`）。
    pub(in crate::store) async fn write_meta_fenced_preserving_local(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        fence_token: u64,
        preserve: &[u16],
        quorum: Option<usize>,
    ) -> Result<usize> {
        self.write_meta_fenced_local_mode(bucket, key, m, Some(fence_token), preserve, quorum)
            .await
    }

    /// 本机控制写提交证书（**不扇出**）：单机/多盘分支的证书阶段。
    pub(in crate::store) async fn write_meta_marker_local(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        fence_token: u64,
        preserve: &[u16],
        quorum: Option<usize>,
    ) -> Result<usize> {
        self.write_meta_fenced_local_mode(bucket, key, m, Some(fence_token), preserve, quorum)
            .await
    }

    // 内部提交路径：参数即协议字段，分组只会增加转换噪声。
    #[allow(clippy::too_many_arguments)]
    async fn write_meta_fenced_mode(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        old: Option<&XlMeta>,
        fence_token: Option<u64>,
        marker: bool,
        preserve: &[u16],
    ) -> Result<usize> {
        if self.cfg.cluster.is_some() {
            return self
                .write_meta_cluster(bucket, key, m, old, fence_token, marker, preserve)
                .await;
        }
        self.write_meta_fenced_local_mode(bucket, key, m, fence_token, preserve, None)
            .await
    }

    /// 单机/本地盘提交（原 `write_meta_fenced_mode` 的非集群分支）。`quorum` 仅节点
    /// 本地控制写传入（多数派 W）；`None` = 数据面原语义 `ec.data + 1`。
    async fn write_meta_fenced_local_mode(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        fence_token: Option<u64>,
        preserve: &[u16],
        local_quorum: Option<usize>,
    ) -> Result<usize> {
        if self.cfg.drives.len() == 1 {
            if let Some(t) = fence_token {
                // M2b-1 的 fenced 形态：唯一一份 meta 就是提交点，无 quorum
                let drive = &self.cfg.drives[0];
                if !drives::drive_up(drive).await {
                    return Err(Error::QuorumUnmet(format!(
                        "控制对象 {bucket}/{key} 唯一盘不在册：拒绝提交标记"
                    )));
                }
                // 已提交旧副本候选必然在唯一槽 0；候选不含 0 = 读到的证书不在本盘 → 拒绝覆盖
                if !preserve.is_empty() && !preserve.contains(&0) {
                    return Err(Error::CorruptMeta(format!(
                        "控制对象 {bucket}/{key} 已提交副本不在唯一盘：拒绝覆盖"
                    )));
                }
                let bytes = m.encode()?;
                self.write_meta_new_on(drive, bucket, key, &bytes).await?;
                return match self.commit_meta_on(drive, bucket, key, Some(t)).await? {
                    mesh_api::SlotCommit::Committed { hash }
                        if hash == crate::mesh::content_hash(&bytes) =>
                    {
                        Ok(1)
                    }
                    mesh_api::SlotCommit::Committed { .. } => {
                        tracing::warn!(slot = 0, "meta 翻转内容是他人写入（hash 不符），不计入");
                        Ok(0)
                    }
                    mesh_api::SlotCommit::Stale => {
                        self.remove_meta_new_fenced(drive, bucket, key, t).await;
                        Err(Error::Conflict(format!(
                            "fence token 过期：{bucket}/{key} 已由更新写者提交"
                        )))
                    }
                    mesh_api::SlotCommit::Missing => {
                        tracing::warn!(slot = 0, "meta 翻转失败（无 .new）");
                        Ok(0)
                    }
                };
            }
            // M2b-1：唯一一份 meta 就是提交点（原路径逐字节不变）
            self.write_meta_on(&self.cfg.drives[0], bucket, key, m)
                .await?;
            self.note_cached_key(bucket, key);
            return Ok(1);
        }
        let quorum = local_quorum.unwrap_or(self.cfg.ec.data as usize + 1);
        let bytes = m.encode()?;
        let self_hash = crate::mesh::content_hash(&bytes);

        // 阶段一：准备（掉线盘先探测——挂载点目录仍在父 fs 上，盲写会填满根盘）
        // shortcut: prepare 直接覆盖既有 `.new`（本地/远端同语义）——并发 fenced 写者由
        // 调用方持有的对象锁串行化；锁语义放宽时须改为按 token 拒绝旧 prepare。
        let mut prepared: Vec<usize> = Vec::new();
        for (d, drive) in self.cfg.drives.iter().enumerate() {
            if !drives::drive_up(drive).await {
                tracing::warn!(drive = %drive.display(), "盘不在册，跳过 meta 准备");
                continue;
            }
            let dir = layout::object_dir_for(drive, bucket, key)?;
            let res: Result<()> = async {
                tokio::fs::create_dir_all(&dir).await?;
                let mut f = tokio::fs::File::create(dir.join(meta::META_NEW_FILE)).await?;
                f.write_all(&bytes).await?;
                f.flush().await?;
                if self.cfg.fsync {
                    f.sync_all().await?;
                }
                Ok(())
            }
            .await;
            match res {
                Ok(()) => prepared.push(d),
                Err(e) => tracing::warn!(drive = %drive.display(), error = %e, "meta 准备失败"),
            }
        }
        if prepared.len() < quorum {
            for d in &prepared {
                let drive = &self.cfg.drives[*d];
                match fence_token {
                    Some(t) => self.remove_meta_new_fenced(drive, bucket, key, t).await,
                    None => {
                        if let Ok(dir) = layout::object_dir_for(drive, bucket, key) {
                            let _ = tokio::fs::remove_file(dir.join(meta::META_NEW_FILE)).await;
                        }
                    }
                }
            }
            self.bump_quorum_unmet_write();
            return Err(Error::QuorumUnmet(format!(
                "meta 准备 {}/{quorum}，未提交",
                prepared.len()
            )));
        }

        // 控制对象第一阶段：保留首个可准备的已提交旧槽，其余全部翻转。数据面
        // `preserve` 为空 → 翻转集 = 全部已准备盘（逐字节旧行为）。
        // 本地控制多数派 quorum：可达盘仅够 W 时没有 preserve 余量（保留旧槽会让新证书
        // 只有 W-1 份，读写 quorum 不再相交）→ 翻转全部已达 quorum 的准备盘。
        let preserve_ok = !preserve.is_empty()
            && match local_quorum {
                Some(_) => prepared.len() > quorum,
                None => true,
            };
        let preserve_slot = if preserve_ok {
            preserve
                .iter()
                .copied()
                .find(|s| prepared.iter().any(|d| *d as u16 == *s))
        } else {
            None
        };
        if preserve_ok && preserve_slot.is_none() {
            for d in &prepared {
                if let Some(t) = fence_token {
                    self.remove_meta_new_fenced(&self.cfg.drives[*d], bucket, key, t)
                        .await;
                }
            }
            return Err(Error::CorruptMeta(format!(
                "控制对象 {bucket}/{key} 已提交旧副本均不可准备：拒绝覆盖"
            )));
        }
        let flip_set: Vec<usize> = prepared
            .iter()
            .copied()
            .filter(|d| Some(*d as u16) != preserve_slot)
            .collect();

        // 阶段二：翻转
        // 测试注入（Task 9 扩展）：准备完成即崩 / 翻到第 k 盘即崩——覆盖两阶段协议的两个核心窗口
        let flip_abort: Option<usize> = std::env::var("OSS_TEST_ABORT_META_FLIP_K")
            .ok()
            .and_then(|v| v.parse().ok());
        // Task 6：控制对象（fenced）提交计数注入；数据面不受影响（只在 Some(t) 分支生效）
        let control_abort: Option<usize> = std::env::var("OSS_TEST_ABORT_CONTROL_COMMIT_K")
            .ok()
            .and_then(|v| v.parse().ok());
        if std::env::var("OSS_TEST_ABORT_META_PREPARE").is_ok() {
            std::process::abort();
        }
        let mut flipped = 0usize;
        let mut stale = false;
        for d in &flip_set {
            let drive = &self.cfg.drives[*d];
            match fence_token {
                // 数据面：原 rename 语义（含 hash 不参与计数）
                None => {
                    let dir = layout::object_dir_for(drive, bucket, key)?;
                    match tokio::fs::rename(
                        dir.join(meta::META_NEW_FILE),
                        dir.join(meta::META_FILE),
                    )
                    .await
                    {
                        Ok(()) => {
                            if self.cfg.fsync {
                                Store::sync_dir(&dir).await;
                            }
                            flipped += 1;
                            if flip_abort == Some(flipped) {
                                std::process::abort();
                            }
                        }
                        Err(e) => {
                            tracing::warn!(drive = %drive.display(), error = %e, "meta 翻转失败")
                        }
                    }
                }
                // 控制面：只计 token 合法且内容是自己的翻转（≥1 = 已提交，语义保留）
                Some(t) => match self.commit_meta_on(drive, bucket, key, Some(t)).await {
                    Ok(mesh_api::SlotCommit::Committed { hash }) if hash == self_hash => {
                        flipped += 1;
                        if flip_abort == Some(flipped) || control_abort == Some(flipped) {
                            std::process::abort();
                        }
                    }
                    Ok(mesh_api::SlotCommit::Committed { .. }) => {
                        tracing::warn!(drive = %drive.display(), "meta 翻转内容是他人写入（hash 不符），不计入")
                    }
                    Ok(mesh_api::SlotCommit::Stale) => {
                        stale = true;
                        tracing::warn!(drive = %drive.display(), fence_token = t, "fence token 过期，槽位不翻转")
                    }
                    Ok(mesh_api::SlotCommit::Missing) => {
                        tracing::warn!(drive = %drive.display(), "meta 翻转失败（无 .new）")
                    }
                    Err(e) => {
                        tracing::warn!(drive = %drive.display(), error = %e, "meta 翻转失败")
                    }
                },
            }
        }
        if flipped > 0 {
            // ≥1 翻转 = 已提交（本机读扫全部副本可见）→ 键缓存增量
            self.note_cached_key(bucket, key);
        }
        if fence_token.is_none() && flipped == 0 {
            // 数据面 0 盘翻转 = 未提交：返回 Err 而非 Ok(0)——version/lock/tag/tier 等
            // 调用方用 `?` 不查计数，Ok(0) 会被当成成功（删版本还会回收数据目录）。
            self.clear_meta_new(bucket, key).await;
            self.bump_quorum_unmet_write();
            return Err(Error::QuorumUnmet(format!("meta 翻转 0/{quorum}，未提交")));
        }
        if let Some(t) = fence_token
            && flipped == 0
            && stale
        {
            for drive in &self.cfg.drives {
                self.remove_meta_new_fenced(drive, bucket, key, t).await;
            }
            return Err(Error::Conflict(format!(
                "fence token 过期：{bucket}/{key} 已由更新写者提交"
            )));
        }
        // 保留槽（若已 prepare）与未入选翻转的暂存必须清掉：它们不属于本次提交点。
        if let Some(t) = fence_token {
            for d in &prepared {
                if !flip_set.contains(d) {
                    self.remove_meta_new_fenced(&self.cfg.drives[*d], bucket, key, t)
                        .await;
                }
            }
        }
        Ok(flipped)
    }

    /// 集群 meta 两阶段（Task 6，计划 C3 伪代码逐条落）：
    /// prepare 全可达槽位 ≥ Q_s → commit（失败重试一次）→ **翻转 ≥ Q_s 即已提交**；
    /// 仍不足 → **补偿回滚**（写者持 old：有 → 恢复旧 meta；无 → 删 meta）。
    /// hash 只计「内容是自己的」的翻转（无 fencing 交错写下 .new 可能被他人覆盖）。
    // 内部提交路径：参数即协议字段，分组只会增加转换噪声。
    #[allow(clippy::too_many_arguments)]
    async fn write_meta_cluster(
        &self,
        bucket: &str,
        key: &str,
        m: &XlMeta,
        old: Option<&XlMeta>,
        fence_token: Option<u64>,
        marker: bool,
        preserve: &[u16],
    ) -> Result<usize> {
        // 旧版 peer 会静默忽略 `fence_token`/证书语义 → 混版集群拒绝控制写。
        // 写路径对探测失败/超时也 fail-closed（读路径仍允许不可达，由覆盖率兜底）。
        if fence_token.is_some() {
            self.ensure_control_quorum_compatible(false).await?;
        }
        // DP-0：写 prepare 阶段的传输错会被 quorum 计数吞掉（→ QuorumUnmet/500），
        // 必须在任何本地 .new 落盘前做混版 fail-closed。
        self.ensure_data_plane_compatible().await?;
        let cl = self.cfg.cluster.as_deref().expect("cluster 分支");
        let self_id = cl.sets.flat.self_node().id.clone();
        let q_s = self.cfg.ec.data as usize + 1;
        // 控制写拓扑不变量：1 个 preserve 槽 + Q_s 个翻转槽，N < data+2 时后续写必然
        // 楔死（写容错 = N - data - 2 槽）。数据面不受限（旧行为逐字节不变）。
        // 读侧另有缺席证明门槛 2*Q_s > N（`read_control_cluster`）。
        if fence_token.is_some() {
            let n = cl.sets.flat.slot_count() as usize;
            let data = self.cfg.ec.data as usize;
            if n < data + 2 {
                return Err(Error::Unsupported(format!(
                    "控制写要求 N >= data+2（当前 N={n}, data={data}）：无 preserve+Q_s 翻转空间，fail-closed"
                )));
            }
        }
        let bytes = bytes::Bytes::from(m.encode()?);
        let self_hash = crate::mesh::content_hash(&bytes);
        let base = self.slot_base();

        // ---- 阶段一：prepare ----
        let mut prepared_local: Vec<u16> = Vec::new();
        for (d, drive) in self.cfg.drives.iter().enumerate() {
            if !drives::drive_up(drive).await {
                tracing::warn!(drive = %drive.display(), "盘不在册，跳过 meta 准备");
                continue;
            }
            match self.write_meta_new_on(drive, bucket, key, &bytes).await {
                Ok(()) => prepared_local.push(base + d as u16),
                Err(e) => tracing::warn!(drive = %drive.display(), error = %e, "meta 准备失败"),
            }
        }
        let mw = crate::mesh::MetaWrite {
            bucket: bucket.into(),
            key: key.into(),
            meta: bytes.clone(),
            fence_token,
            restore: false,
            slots: Vec::new(), // prepare 全部可达槽位；commit 才按翻转集过滤
            control_quorum: fence_token.is_some(),
        };
        let mut prepared_all: Vec<u16> = prepared_local.clone();
        for n in &cl.sets.flat.nodes {
            if n.id == self_id {
                continue;
            }
            match cl.transport.prepare_meta(&n.id, mw.clone()).await {
                Ok(ack) => prepared_all.extend(ack.slots.iter().filter(|s| s.ok).map(|s| s.slot)),
                Err(e) => tracing::warn!(node = %n.id, error = %e, "meta 准备 RPC 失败"),
            }
        }
        let prepared = prepared_all.len();
        prepared_all.sort_unstable();
        // 控制对象：翻转集恰为 Q_s 且排除首个**可准备**的已提交旧槽（保留一份旧副本）；
        // 候选全部不可达/未准备 → 在任何翻转前 fail-closed。数据面（`fence_token = None`）
        // 翻转集 = 全部已准备槽位，逐字节旧行为。
        let preserve_slot = preserve.iter().copied().find(|s| prepared_all.contains(s));
        let missing_preserve =
            fence_token.is_some() && !preserve.is_empty() && preserve_slot.is_none();
        let flip_set: Vec<u16> = match fence_token {
            Some(_) => prepared_all
                .iter()
                .copied()
                .filter(|s| Some(*s) != preserve_slot)
                .take(q_s)
                .collect(),
            None => prepared_all.clone(),
        };
        if prepared < q_s || missing_preserve || (fence_token.is_some() && flip_set.len() < q_s) {
            // 一盘未翻转：清 .new（best-effort）→ QuorumUnmet，调用方回滚数据目录
            for drive in &self.cfg.drives {
                match fence_token {
                    Some(t) => self.remove_meta_new_fenced(drive, bucket, key, t).await,
                    None => {
                        if let Ok(dir) = layout::object_dir_for(drive, bucket, key) {
                            let _ = tokio::fs::remove_file(dir.join(meta::META_NEW_FILE)).await;
                        }
                    }
                }
            }
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                let _ = cl.transport.abort_meta(&n.id, mw.clone()).await;
            }
            if missing_preserve {
                return Err(Error::CorruptMeta(format!(
                    "控制对象 {bucket}/{key} 已提交旧副本均不可达/未准备：拒绝覆盖"
                )));
            }
            self.bump_quorum_unmet_write();
            return Err(Error::QuorumUnmet(format!(
                "meta 集群准备 {prepared}/{q_s}（可翻转 {}），未提交",
                flip_set.len()
            )));
        }
        let commit_mw = crate::mesh::MetaWrite {
            // 始终按本次已准备的翻转集精确提交：空表（「翻本机全部槽」）会把上一次
            // 崩溃遗留的 .new 也翻成 xl.meta（数据面旧行为 → 需显式列表）。
            slots: flip_set.clone(),
            ..mw.clone()
        };

        // 测试注入（与单机多盘同款窗口）：prepare 完成、翻转前崩。
        if std::env::var("OSS_TEST_ABORT_META_PREPARE").is_ok() {
            std::process::abort();
        }
        // Task 6：控制面翻转计数注入（仅 fenced 写；数据面不受影响）。
        let control_abort: Option<usize> = std::env::var("OSS_TEST_ABORT_CONTROL_COMMIT_K")
            .ok()
            .and_then(|v| v.parse().ok());

        // ---- 阶段二：commit（本机单次；远端每节点至多两次机会——rename 幂等，.new 仍在） ----
        let mut flipped_local: Vec<u16> = Vec::new();
        let mut stale = false;
        for (d, drive) in self.cfg.drives.iter().enumerate() {
            let slot = base + d as u16;
            if !flip_set.contains(&slot) {
                continue;
            }
            match self.commit_meta_on(drive, bucket, key, fence_token).await {
                Ok(mesh_api::SlotCommit::Committed { hash }) if hash == self_hash => {
                    flipped_local.push(slot);
                    if fence_token.is_some() && control_abort == Some(flipped_local.len()) {
                        std::process::abort();
                    }
                }
                Ok(mesh_api::SlotCommit::Committed { .. }) => {
                    tracing::warn!(slot, "meta 翻转内容是他人写入（hash 不符），不计入")
                }
                Ok(mesh_api::SlotCommit::Stale) => {
                    stale = true;
                    tracing::warn!(slot, "fence token 过期，槽位不翻转")
                }
                Ok(mesh_api::SlotCommit::Missing) => {
                    tracing::warn!(slot, "meta 翻转失败（无 .new）")
                }
                Err(e) => tracing::warn!(slot, error = %e, "meta 翻转失败"),
            }
        }
        let mut flipped_remote: std::collections::BTreeSet<u16> = std::collections::BTreeSet::new();
        for n in &cl.sets.flat.nodes {
            if n.id == self_id {
                continue;
            }
            for attempt in 0..2 {
                match cl.transport.commit_meta(&n.id, commit_mw.clone()).await {
                    Ok(ack) => {
                        stale |= ack.slots.iter().any(|s| s.stale);
                        let mut got = false;
                        for s in ack.slots.iter().filter(|s| s.ok) {
                            if s.hash == self_hash {
                                flipped_remote.insert(s.slot);
                                got = true;
                            } else {
                                tracing::warn!(slot = s.slot, node = %n.id, "meta 翻转内容是他人写入（hash 不符），不计入");
                            }
                        }
                        if got || attempt == 1 {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(node = %n.id, error = %e, "meta commit RPC 失败");
                        if attempt == 1 {
                            break;
                        }
                    }
                }
            }
        }
        let flipped = flipped_local.len() + flipped_remote.len();
        if flipped >= q_s {
            if flipped < prepared {
                tracing::warn!(
                    flipped,
                    prepared,
                    "meta 集群翻转 < 已准备（已提交，M4 heal 补副本）"
                );
            }
            // 控制写按翻转集提交：未入选槽位（含 `preserve`）的 `.new` 不属于本次提交点。
            if flip_set.len() < prepared {
                for (d, drive) in self.cfg.drives.iter().enumerate() {
                    if !flip_set.contains(&(base + d as u16))
                        && let Some(t) = fence_token
                    {
                        self.remove_meta_new_fenced(drive, bucket, key, t).await;
                    }
                }
                for n in &cl.sets.flat.nodes {
                    if n.id == self_id {
                        continue;
                    }
                    let _ = cl.transport.abort_meta(&n.id, mw.clone()).await;
                }
            }
            return Ok(flipped);
        }

        // 清全节点的 .new 残骸（未翻槽位的暂存；翻过的槽位 .new 已被 rename 消费）。
        // fenced 写只清 token 不更新的暂存——更新写者的 .new 必须保留（同 abort 语义）。
        for drive in &self.cfg.drives {
            match fence_token {
                Some(t) => self.remove_meta_new_fenced(drive, bucket, key, t).await,
                None => {
                    if let Ok(dir) = layout::object_dir_for(drive, bucket, key) {
                        let _ = tokio::fs::remove_file(dir.join(meta::META_NEW_FILE)).await;
                    }
                }
            }
        }
        for n in &cl.sets.flat.nodes {
            if n.id == self_id {
                continue;
            }
            let _ = cl.transport.abort_meta(&n.id, mw.clone()).await;
        }
        if marker {
            // 标记阶段失败：**绝不回滚第一阶段数据**（证书才是提交判据；回滚会制造
            // 「数据已删、证书已发」或「同一版本两种编码」的分叉）。已落 1..<Q_s 份
            // 证书时该版本可能已被读到——写者结果**不确定**，调用方必须按 key 重读
            // 核对 token/version，不得假设回滚。
            if flipped > 0 {
                // 非 stale 冲突的失败计入 quorum-unmet 健康信号（与 base 一致）
                if !(fence_token.is_some() && stale) {
                    self.bump_quorum_unmet_write();
                }
                let stale_note = if fence_token.is_some() && stale {
                    "（同时观察到更新写者的 fence token）"
                } else {
                    ""
                };
                return Err(Error::Indeterminate(format!(
                    "控制对象 {bucket}/{key} 提交标记 {flipped}/{q_s}：部分证书已落盘，写入可能已提交{stale_note}；须按 key 重读核对"
                )));
            }
            if fence_token.is_some() && stale {
                return Err(Error::Conflict(format!(
                    "fence token 过期：{bucket}/{key} 已由更新写者提交（提交标记 0/{q_s}，第一阶段数据未提交，读不可见）"
                )));
            }
            self.bump_quorum_unmet_write();
            return Err(Error::QuorumUnmet(format!(
                "meta 提交标记 0/{q_s}：第一阶段数据未提交（读不可见）"
            )));
        }

        // ---- 补偿回滚：**必须做**——已翻 ≥1 时任一 ≥Q_s 读集必含已翻副本，
        // 不补偿会让「已返回失败」的写被读到（评审 P1）
        for slot in &flipped_local {
            let d = (slot - base) as usize;
            let Some(drive) = self.cfg.drives.get(d) else {
                continue;
            };
            let restored = match fence_token {
                // 同 token 回滚；当前已提交 token 更大时跳过（绝不覆盖新写）
                Some(t) => self
                    .restore_meta_fenced(drive, bucket, key, old, t)
                    .await
                    .map(|_| ()),
                None => match old {
                    Some(om) => self.write_meta_on(drive, bucket, key, om).await,
                    None => {
                        let dir = layout::object_dir_for(drive, bucket, key)?;
                        let _ = tokio::fs::remove_file(dir.join(meta::META_FILE)).await;
                        Ok(())
                    }
                },
            };
            if let Err(e) = restored {
                tracing::error!(slot, error = %e, "meta 补偿恢复失败（留痕待 fsck）");
            }
        }
        for slot in &flipped_remote {
            let node_idx = cl.sets.flat.node_of_slot(*slot);
            let Some(node) = cl.sets.flat.nodes.get(node_idx) else {
                continue;
            };
            let restored: Result<()> = match fence_token {
                Some(t) => {
                    self.restore_meta_remote(&node.id, bucket, key, old, t)
                        .await
                }
                None => match old {
                    Some(om) => {
                        // 用旧内容重跑 prepare+commit（rename 幂等；已翻槽位被恢复，未翻槽位 no-op）
                        let ow = crate::mesh::MetaWrite {
                            bucket: bucket.into(),
                            key: key.into(),
                            meta: bytes::Bytes::from(om.encode()?),
                            fence_token: None,
                            restore: false,
                            slots: Vec::new(),
                            control_quorum: false,
                        };
                        match cl.transport.prepare_meta(&node.id, ow.clone()).await {
                            Ok(_) => cl.transport.commit_meta(&node.id, ow).await.map(|_| ()),
                            Err(e) => Err(e),
                        }
                    }
                    None => {
                        cl.transport
                            .delete_meta(
                                &node.id,
                                crate::mesh::MetaRead {
                                    bucket: bucket.into(),
                                    key: key.into(),
                                },
                            )
                            .await
                    }
                },
            };
            if let Err(e) = restored {
                tracing::error!(node = %node.id, slot, error = %e, "meta 补偿恢复失败（留痕待 fsck）");
            }
        }
        // 过期 CAS 是 409 类，不得污染 500 类健康信号
        if fence_token.is_some() && stale {
            return Err(Error::Conflict(format!(
                "fence token 过期：{bucket}/{key} 已由更新写者提交（已补偿回滚）"
            )));
        }
        self.bump_quorum_unmet_write();
        Err(Error::QuorumUnmet(format!(
            "meta 集群翻转 {flipped}/{q_s}，已补偿回滚"
        )))
    }

    /// 补偿恢复（本机槽，Phase 0 fenced）：同 token 回滚旧内容；当前已提交 token **更大**
    /// 时跳过并 warn（绝不覆盖更新写）。`old = None` = 恢复为「不存在」，同样先比较 token。
    /// 返回是否真的恢复了。
    ///
    /// shortcut: 恢复是 check-then-act（old=Some 的写覆盖与 old=None 的删除都可能在检查后
    /// 被并发写插入）——依赖调用方持有的 fenced 锁；Task 4/5 在对象锁内串行化恢复或提供
    /// token 条件写/删后移除该假设。
    async fn restore_meta_fenced(
        &self,
        drive: &Path,
        bucket: &str,
        key: &str,
        old: Option<&XlMeta>,
        fence_token: u64,
    ) -> Result<bool> {
        let dir = layout::object_dir_for(drive, bucket, key)?;
        let cur = match tokio::fs::read(dir.join(meta::META_FILE)).await {
            Ok(bytes) => XlMeta::decode(&bytes)?.fence_token.unwrap_or(0),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        if cur > fence_token {
            tracing::warn!(
                drive = %drive.display(),
                fence_token,
                current = cur,
                "补偿恢复跳过：已有更新 token"
            );
            return Ok(false);
        }
        match old {
            Some(om) => {
                // 旧内容 + 本次 token：回滚内容但不回退 fence 高水位
                let mut m = om.clone();
                m.fence_token = Some(fence_token);
                self.write_meta_on(drive, bucket, key, &m).await?;
            }
            None => match tokio::fs::remove_file(dir.join(meta::META_FILE)).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            },
        }
        Ok(true)
    }

    /// 补偿恢复（远端节点，Phase 0 fenced）：旧内容带本次 token 重跑 prepare+restore-commit
    /// （服务端仅在当前 token 更大时跳过）；`old = None` 先读回该节点 token，更新则跳过删除。
    ///
    /// shortcut: 恢复是 check-then-act（old=Some 的 prepare 会覆盖既有 `.new`，old=None 的
    /// 读 token 与删除之间也可能插入并发写）——依赖调用方持有的 fenced 锁；Task 4/5 在对象
    /// 锁内串行化恢复或提供 token 条件写/删后移除该假设。
    async fn restore_meta_remote(
        &self,
        node: &str,
        bucket: &str,
        key: &str,
        old: Option<&XlMeta>,
        fence_token: u64,
    ) -> Result<()> {
        let cl = self.cfg.cluster.as_deref().expect("cluster 分支");
        match old {
            Some(om) => {
                let mut m = om.clone();
                m.fence_token = Some(fence_token);
                let ow = crate::mesh::MetaWrite {
                    bucket: bucket.into(),
                    key: key.into(),
                    meta: bytes::Bytes::from(m.encode()?),
                    fence_token: Some(fence_token),
                    restore: true,
                    slots: Vec::new(),
                    control_quorum: true,
                };
                match cl.transport.prepare_meta(node, ow.clone()).await {
                    Ok(_) => cl.transport.commit_meta(node, ow).await.map(|_| ()),
                    Err(e) => Err(e),
                }
            }
            None => {
                let snap = cl
                    .transport
                    .read_meta(
                        node,
                        crate::mesh::MetaRead {
                            bucket: bucket.into(),
                            key: key.into(),
                        },
                    )
                    .await?;
                let cur = match snap.meta {
                    Some(bytes) => XlMeta::decode(&bytes)?.fence_token.unwrap_or(0),
                    None => 0,
                };
                if cur > fence_token {
                    tracing::warn!(
                        node,
                        fence_token,
                        current = cur,
                        "补偿删除跳过：已有更新 token"
                    );
                    return Ok(());
                }
                cl.transport
                    .delete_meta(
                        node,
                        crate::mesh::MetaRead {
                            bucket: bucket.into(),
                            key: key.into(),
                        },
                    )
                    .await
            }
        }
    }

    /// 清掉各盘对象目录里的 `xl.meta.new` 残骸（评审 R7：翻转全失败/半途遗留的暂存 meta）。
    /// best-effort——残骸无害（永不被读为 meta），这里只是顺手收干净。
    pub(in crate::store) async fn clear_meta_new(&self, bucket: &str, key: &str) {
        for drive in &self.cfg.drives {
            if let Ok(dir) = layout::object_dir_for(drive, bucket, key) {
                let _ = tokio::fs::remove_file(dir.join(meta::META_NEW_FILE)).await;
            }
        }
    }

    /// 清对象目录内除进行中 MPU 暂存外的数据（`purge_key` 用）；目录删空后移除目录本身。
    async fn clean_object_dir_except_mpu(&self, dir: &std::path::Path) {
        let mut rd = match tokio::fs::read_dir(dir).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => {
                tracing::warn!(dir = %dir.display(), error = %e, "读取对象目录失败（残骸由 GC 回收）");
                return;
            }
        };
        while let Ok(Some(ent)) = rd.next_entry().await {
            let path = ent.path();
            let is_dir = ent.file_type().await.map(|t| t.is_dir()).unwrap_or(false);
            if is_dir {
                if tokio::fs::try_exists(path.join(mpu::MPU_META_FILE))
                    .await
                    .unwrap_or(false)
                {
                    continue; // 进行中的 MPU 暂存区
                }
                if let Err(e) = tokio::fs::remove_dir_all(&path).await {
                    tracing::warn!(path = %path.display(), error = %e, "删除版本目录失败（残骸由 GC 回收）");
                }
            } else if let Err(e) = tokio::fs::remove_file(&path).await {
                tracing::warn!(path = %path.display(), error = %e, "删除残件失败（残骸由 GC 回收）");
            }
        }
        let _ = tokio::fs::remove_dir(dir).await; // 仍有 MPU 暂存时保留目录
    }

    /// 硬删整键（控制台/内部）。返回 **是否真的删掉了对象**（`false` = 键本就不存在，
    /// 幂等空删）——M6 P2-1：调用方据此决定是否发 `ObjectRemoved` 事件（同锁内判定，
    /// 无 head→delete TOCTOU；也避免 SSE-C 对象 head 需客户钥而误判不存在）。
    pub async fn delete_object(&self, bucket: &str, key: &str) -> Result<bool> {
        // M9 S3：删桶 quiesce 屏障（与版本删/写同口径）。
        let _writer = self.begin_write(bucket)?;
        self.ensure_bucket(bucket).await?;
        // 与 put 同键串行：删除进行中不得有写者把新版本 rename 进来（否则版本目录会被连带删掉）
        let _guard = self.lock_object(bucket, key).await?;
        // M5 切片 4（B1 复验补）：硬删（控制台/内部）与 S3 面同口径——链上任一锁定版本即拒；
        // 控制台删对象端点经此收口（原直达 purge_key 绕过守卫，admin 可销毁 COMPLIANCE 对象）
        let existed = match self.read_meta(bucket, key).await? {
            Some(m) => {
                if let Some(why) = version::chain_active_lock(&m) {
                    return Err(Error::ObjectLocked(format!("键存在锁定版本：{why}")));
                }
                true
            }
            None => false,
        };
        self.purge_key(bucket, key).await?;
        Ok(existed)
    }

    /// 整键清理（meta 可见性提交 + 数据目录）：[`Self::delete_object`] 与版本链清空
    /// （M4 切片 3 的「删最后一个版本」）共用。**调用方须已持对象锁**。
    pub(in crate::store) async fn purge_key(&self, bucket: &str, key: &str) -> Result<()> {
        // 评审 R2：不在册盘上的副本删不到——静默成功会让「插回后对象复活」（内联对象直接
        // 200 返回已删字节，EC 对象转永久 500）。fail-closed：任一配置盘不在册 → 拒绝删除。
        for drive in &self.cfg.drives {
            if !drives::drive_up(drive).await {
                return Err(Error::QuorumUnmet(format!(
                    "盘 {} 不在册，删除中止（防插回复活）",
                    drive.display()
                )));
            }
        }
        // ① 可见性提交点（与写入协议对偶——读只信 xl.meta，删也以 meta 为准）：
        // 各盘依次删 xl.meta（连同 .new 残骸）。此前读者读到旧 meta 仍见旧对象（读己之写），
        // 此后一律 NoSuchKey——**不会**再出现「meta 还在、分片被逐个删掉」的中间态
        // （那会让严格轮读报 CorruptMeta，并发删除的裂口由此关闭）。失败即中止（可重试）。
        for drive in &self.cfg.drives {
            let dir = layout::object_dir_for(drive, bucket, key)?;
            for f in [meta::META_FILE, meta::META_NEW_FILE] {
                match tokio::fs::remove_file(dir.join(f)).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        self.forget_cached_key(bucket, key);
        // ①' 集群：远端 meta 删除是可见性提交点的远端分派——**失败即上抛**（评审：
        //     best-effort 吞掉会让对象在部分节点「复活」而删除已报成功；不可达同样上抛=fail-closed）
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                cl.transport
                    .delete_meta(
                        &n.id,
                        crate::mesh::MetaRead {
                            bucket: bucket.into(),
                            key: key.into(),
                        },
                    )
                    .await?;
            }
        }
        // ② 数据清理：删各盘对象目录下 meta 已不引用的数据；**跳过进行中的 MPU 暂存目录
        // （含 mpu.meta）**——删除对象不终止在途分片上传（S3 语义）。失败只留不可见残骸，
        // 由 GC 按 mtime 回收。
        for drive in &self.cfg.drives {
            let dir = layout::object_dir_for(drive, bucket, key)?;
            self.clean_object_dir_except_mpu(&dir).await;
        }
        // ②' 集群：远端对象目录清理（幂等；失败 warn——对象已不可见，残骸由该节点 GC 按龄回收）
        if let Some(cl) = self.cfg.cluster.as_deref() {
            let self_id = cl.sets.flat.self_node().id.clone();
            for n in &cl.sets.flat.nodes {
                if n.id == self_id {
                    continue;
                }
                let d = crate::mesh::VersionDirRef {
                    bucket: bucket.into(),
                    key: key.into(),
                    uuid: String::new(), // 空 = 整对象目录
                };
                if let Err(e) = cl.transport.delete_version(&n.id, d).await {
                    tracing::warn!(node = %n.id, error = %e, "远端对象目录清理失败（残骸由该节点 GC 回收）");
                }
            }
        }
        Ok(())
    }

    pub async fn copy_object(
        &self,
        src_bucket: &str,
        src_key: &str,
        dst_bucket: &str,
        dst_key: &str,
    ) -> Result<ObjectInfo> {
        // ponytail: 读出整份字节再写回（内存中介）。EC 读已分块流式，但 copy 的 Bytes API
        // 仍物化整份；分片级服务端复制（不过内存）是后续独立项。
        let (info, bytes) = self.get_object(src_bucket, src_key).await?;
        // 默认 metadata-directive=COPY：元数据随对象走（REPLACE 指令不在 M2a 切片）
        self.put_object_with_meta(
            dst_bucket,
            dst_key,
            bytes,
            info.content_type,
            info.user_metadata,
        )
        .await
    }
}

/// 拓扑记录的唯一构造器（M4 切片 5；切片 8 加 set；shrink 加 v4）：`Store::open` 补缺、
/// `cluster-shrink commit` 写盘与控制台展示共用——两处再漂移即回归（verifier F9）。
/// **positional 或 `explicit = None`：set==0 恒写 v2（逐字节兼容）；set>0 写 v3**
/// （slot = **组内槽**）。**显式槽表（`Some((epoch, hash))`）：写 v4，set=0 也带 `set=`**；
/// v4 只能由 commit 写——启动补缺必须传 None，否则会把未 commit 的节点伪装成新拓扑。
/// 旧解析器把「set= 但非 v3」视为人为错改而拒启，旧二进制不会带新槽表启动。
pub fn topo_record(set: u16, node: &str, slot: u16, explicit: Option<(u64, &str)>) -> String {
    match explicit {
        Some((epoch, hash)) => {
            format!("v4 set={set} node={node} slot={slot} epoch={epoch} hash={hash}")
        }
        None if set == 0 => format!("v2 node={node} slot={slot}"),
        None => format!("v3 set={set} node={node} slot={slot}"),
    }
}

/// 原子写拓扑记录（temp + rename + fsync）：commit 逐盘写，崩溃只留完整旧记录或完整新记录。
pub(in crate::store) async fn write_topo_record(path: &Path, content: &str) -> Result<()> {
    let tmp = path.with_file_name("topo.tmp");
    {
        let mut f = tokio::fs::File::create(&tmp).await?;
        AsyncWriteExt::write_all(&mut f, content.as_bytes()).await?;
        f.flush().await?;
        f.sync_all().await?;
    }
    tokio::fs::rename(&tmp, path).await?;
    if let Some(dir) = path.parent() {
        Store::sync_dir(dir).await;
    }
    Ok(())
}

/// 每块本地盘的拓扑记录坐标 `(扁平盘下标, set, 组内槽)`。`Store::open` 的指纹校验与
/// `cluster-shrink commit` 的写盘共用，防两处对 self_ranges 的解释漂移。
pub(in crate::store) fn local_topo_entries(
    sets: &drives::ClusterSets,
    drives: usize,
) -> Result<Vec<(usize, u16, u16)>> {
    let mut out = Vec::with_capacity(drives);
    for di in 0..drives {
        let (set, off) = sets
            .self_ranges
            .iter()
            .find(|&&(_, off, len)| di >= off && di < off + len)
            .map(|&(set, off, _)| (set, off))
            .ok_or_else(|| Error::Encode("盘下标不在任何 set 段（内部不一致）".into()))?;
        out.push((di, set, (di - off) as u16));
    }
    Ok(out)
}

/// v4 拓扑记录（显式槽表）：`v4 set=S node=N slot=X epoch=E hash=H`。`hash` 是
/// `ClusterSets::topology_hash` 的 16 hex canonical 指纹（节点身份无关）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoRecordV4 {
    pub set: u16,
    pub node: String,
    pub slot: u16,
    pub epoch: u64,
    pub hash: String,
}

/// 严格 v4 解析：恰好五个字段 + 版本头；缺字段/未知段/非数字/坏 hash 一律 None。
/// 未知更高版本（v5+）同样 None（fail-closed）。
fn parse_topo_record_v4(s: &str) -> Option<TopoRecordV4> {
    let mut v4 = false;
    let (mut set, mut slot, mut epoch) = (None, None, None);
    let (mut node, mut hash) = (None, None);
    for part in s.split_whitespace() {
        if part == "v4" {
            if v4 {
                return None;
            }
            v4 = true;
        } else if let Some(v) = part.strip_prefix("set=") {
            set = Some(v.parse::<u16>().ok()?);
        } else if let Some(v) = part.strip_prefix("node=") {
            node = Some(v.to_string());
        } else if let Some(v) = part.strip_prefix("slot=") {
            slot = Some(v.parse::<u16>().ok()?);
        } else if let Some(v) = part.strip_prefix("epoch=") {
            epoch = Some(v.parse::<u64>().ok()?);
        } else {
            // 未知段（含 v5 版本头）→ 拒收
            hash = Some(part.strip_prefix("hash=")?.to_string());
        }
    }
    let hash = hash?;
    if !v4 || hash.len() != 16 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) || node.is_none() {
        return None;
    }
    Some(TopoRecordV4 {
        set: set?,
        node: node?,
        slot: slot?,
        epoch: epoch?,
        hash,
    })
}

/// 拓扑记录解析（v1/v2/v3 兼容）：返回 `(set, node, slot)`；v1/v2 均视为 set 0。
/// v1 形如 `v1 slots=12 node=n1 slot=0`（slots 段被忽略）；v2 = set0；v3 形如
/// `v3 set=1 node=n1 slot=0`。**`v3` 且 set=0 = 拒启**（写路径永不产出该形态）。
/// v4（显式槽表）由 [`parse_topo_record_v4`] 处理；本函数对 v4 行返回 None——这正是
/// v1.19 旧二进制的拒启行为（set= 存在但 v3 缺失），旧二进制不会带旧槽表启动。
/// 未知版本头（v5+）同样拒收（fail-closed）。
fn parse_topo_record(s: &str) -> Option<(u16, String, u16)> {
    let mut node = None;
    let mut slot = None;
    let mut set: Option<u16> = None;
    let mut version: Option<u32> = None;
    for part in s.split_whitespace() {
        if let Some(v) = part.strip_prefix('v').and_then(|x| x.parse::<u32>().ok()) {
            // 重复/冲突版本头 → 0（非法，后续拒收）
            version = Some(if version.is_some() { 0 } else { v });
            continue;
        }
        if let Some(v) = part.strip_prefix("node=") {
            node = Some(v.to_string());
        }
        if let Some(v) = part.strip_prefix("slot=") {
            slot = v.parse::<u16>().ok();
        }
        if let Some(v) = part.strip_prefix("set=") {
            set = v.parse::<u16>().ok();
        }
    }
    let is_v3 = match version {
        Some(1 | 2) => false,
        Some(3) => true,
        _ => return None, // 缺版本头 / v4+ / 未知版本
    };
    // P3-2 不变量：写路径 **set= 字段存在 ⟺ v3**——v1/v2 带 set=（或 v3 缺 set=）都是
    // 人为错改的形态，一律拒收（不再只靠「v3+set0」单点判）。全等比对仍按解析三元组（R2）。
    if set.is_some() != is_v3 {
        return None;
    }
    let set = set.unwrap_or(0);
    if is_v3 && set == 0 {
        return None; // 拒启：v3+set0 是人为错改的形态
    }
    Some((set, node?, slot?))
}

fn now_secs() -> i64 {
    now_nanos() / 1_000_000_000
}

fn now_nanos() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_cmk_rewrap;
#[cfg(test)]
mod tests_crypto;
#[cfg(test)]
mod tests_dp1;
#[cfg(test)]
mod tests_key_cache;
#[cfg(test)]
mod tests_lock;
#[cfg(test)]
mod tests_mpu_mesh;
#[cfg(test)]
mod tests_parts;
#[cfg(test)]
mod tests_replication;
#[cfg(test)]
mod tests_shrink;
#[cfg(test)]
mod tests_shrink_apply;
#[cfg(test)]
mod tests_sync;
#[cfg(test)]
mod tests_tags;
#[cfg(test)]
mod tests_tier;
#[cfg(test)]
mod tests_topo_record;
#[cfg(test)]
mod tests_uploads;
#[cfg(test)]
mod tests_versioning;
