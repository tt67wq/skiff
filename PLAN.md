# skiff — 一个最小可用的多 group Raft 共识库

> 状态：草案 v1 · 2026-12-30 · 待确认项见 §10
> dragonboat 只作参考，不照抄代码；构建顺序自下而上，每层独立可测。

## 0. 一句话

skiff 用 Go 重写**最小功能集合**的多 group Raft 共识库：
选举、日志复制、快照、成员变更、session 幂等、线性读、重启恢复。
不兼容 dragonboat 的 API 与磁盘格式，也不追求吞吐极限。

## 1. 目标与非目标

### 目标

- 3/5 节点集群，容忍少数派故障，**不丢已提交的数据**
- 一个进程（Host）跑多个 Raft group，各自独立选举与复制
- 写：Propose / SyncPropose（带 session 幂等去重）
- 读：ReadIndex 线性读、SyncRead（等 apply 完成）、StaleRead
- 快照：定期快照 + 日志压缩；重启从快照 + 日志恢复
- 成员变更：单次一个的 AddNode / RemoveNode
- 首版零第三方依赖（只用标准库）

### 非目标（明确不做）

| 砍掉 | 理由 |
|---|---|
| gossip / memberlist | 地址由配置静态给出；同时去掉一条重依赖 |
| witness / observer 节点 | 只做 voter |
| protobuf 生成代码 | 手写 varint 编码，消息种类 ~12 种 |
| 压缩（snappy） | 日志与快照不压缩 |
| metrics / 限流 / 事件监听 | 首版不做可观测性 |
| 并发状态机 / 磁盘状态机 | 只保留内存版 `StateMachine` 接口 |
| snapshot streaming / chunk | 快照走普通分片消息 |
| Quiesce / leadership transfer / TLS | 后续按需加 |
| 兼容 dragonboat 的 API 与 pebble 格式 | 明确不需要 |

## 2. 对外 API 草图

```go
package skiff

type Host struct{ ... }

func NewHost(cfg HostConfig) (*Host, error)
func (h *Host) Close() error
func (h *Host) StartCluster(cfg ClusterConfig) error
func (h *Host) StopCluster(clusterID, nodeID uint64) error

func (h *Host) Propose(ctx context.Context, clusterID uint64, cmd []byte) (Result, error)
func (h *Host) ProposeSession(ctx context.Context, clusterID uint64, s *Session, cmd []byte) (Result, error)
func (h *Host) SyncRead(ctx context.Context, clusterID uint64, cmd []byte) (Result, error)
func (h *Host) StaleRead(clusterID uint64, cmd []byte) (Result, error)

func (h *Host) GetSession(ctx context.Context, clusterID uint64) (*Session, error)
func (h *Host) AddNode(ctx context.Context, clusterID, nodeID uint64, addr string) error
func (h *Host) RemoveNode(ctx context.Context, clusterID, nodeID uint64) error
func (h *Host) Leader(clusterID uint64) (nodeID uint64, ok bool)
```

```go
type StateMachine interface {
    Update(cmd []byte) (any, error)          // 必须确定性
    Lookup(cmd []byte) (any, error)          // 只读
    SaveSnapshot(w io.Writer) error
    RecoverFromSnapshot(r io.Reader) error
    Close() error
}
```

## 3. 分层（自下而上）

依赖图（上依赖下，同层互不依赖）：

```
              L7  加固：模型测试 / 故障注入 / 基准
                        ↑
              L6  Host：多 group 门面 + 生命周期
                        ↑
              L5  Session 幂等 + 读语义
                        ↑
              L4  驱动：每 group 一个循环，Effect → IO
              ↙         ↓          ↘
   L1  WAL + 快照   L3  Raft 核心   L2  消息 + TCP 传输
              ↘         ↓          ↙
                 L0  原语（编码 / 原子文件）
```

构建顺序：**L0 → L1 → L2 → L3 → L4 → L5 → L6 → L7**。
每一层都有独立的接口契约与完成定义；下层没通过 DoD 不往上走。

### L0 原语层 — `internal/codec` `internal/fileutil`（~450 行，细节见 `docs/L0.md`）

两个包，**零业务概念**（不知道 Raft），所有上层共用。

| 包 | 文件 | 内容 | 谁用 |
|---|---|---|---|
| internal/codec | encoder.go / decoder.go / frame.go / errors.go | 位置型字节读写器、帧格式、CRC32C | WAL、快照、wire |
| internal/fileutil | atomic.go / fs.go | 原子写、SyncDir、临时文件、截尾 | WAL、快照、meta |

**codec**
- `Encoder`：`U64 / U32 / Bytes / String / Bool`（内部走 `binary.AppendUvarint`）
- `Decoder`：对应读取；**所有长度字段先做上限校验**（默认 max 64 MiB），防恶意长度 OOM
- 帧：`len(4) | crc32c(4) | payload`；`WriteFrame` / `ReadFrame(maxLen)` / `ScanFrame`
- 错误可区分：`ErrShort`（截断）/ `ErrCorrupt`（校验和不对）/ `ErrTooLarge`

**fileutil**
- `AtomicWrite(path, data)`：tmp → fsync → rename → fsync(dir)
- `AtomicWriteStream(path, fn)`：流式版，大快照不攒内存
- `SyncDir(dir)`、`MkdirAll(dir)`、`Exists(path)`
- `TempFile(dir, pattern)`：唯一临时名
- `TruncateTail(f, size)`：恢复时砍掉坏尾巴

**不在 L0**：索引/缓存（L1）、连接/重试（L2）、日志/指标、ID 生成（L5 里用 crypto/rand 三行搞定）。
时钟抽象也不要：L4 驱动的 tick 通道构造时注入（生产传 `time.Ticker.C`，测试传自己的 chan）。

- DoD：round-trip fuzz 1 万次通过；随机垃圾输入不 panic；`len=0xFFFFFFFF` 被拒；
  模拟崩溃（只写 tmp 不 rename）→ 文件不可见；坏尾巴能被识别并截掉。

### L1 存储层 — `internal/storage` `internal/wal` `internal/snapshot` `internal/meta`（~1000 行，细节见 `docs/L1.md`）

- 职责：分段预写日志（append / read range / 冲突截断 / 前缀压缩 / 重启恢复）、
  快照文件读写（临时文件 + 原子替换）、元数据文件（term / vote / commit）。
- 接口：
  ```go
  type LogStore interface {           // 只认 index/term 数字，不懂 Raft
      Append(entries []Entry) error       // 只写页缓存
      Sync() error                        // 单独刷盘（便于批量）
      Read(from, to uint64) ([]Entry, error)
      Term(index uint64) (uint64, error)
      TruncateAfter(last uint64) error    // 冲突覆盖
      CompactBefore(boundary uint64) error// 快照后砍前缀
      Reset(index, term uint64) error     // 装完快照后清空日志
      FirstIndex() uint64
      Last() (index, term uint64, ok bool)
      Close() error
  }
  type SnapshotStore interface { Save(meta, func(io.Writer) error) error; Open() (meta, io.ReadCloser, bool, error); List(); KeepOnly(index) error }
  type MetaStore interface { Save(HardState) error; Load() (HardState, bool, error) }
  ```
- 内存实现 `internal/storage/memstore`（带故障注入钩子）供上层测试。
- DoD：随机写 10 万条 → 重启读回一致；断点截断可自愈；`Append+fsync` 延迟基准留档。

### L2 消息与传输层 — `internal/wire` `internal/transport`（~800 行）

- 职责：消息类型定义（Vote / AppendEntries / InstallSnapshot / 各类 Resp / 心跳）、手写编解码、
  TCP 监听与拨号、连接复用与重连、发送队列、失败回调。
- 接口：
  ```go
  type Transport interface {
      Send(to uint64, msgs []Message) error
      Start(onMsg func(from uint64, msgs []Message))
      Stop()
  }
  ```
- **不依赖 Raft 逻辑**：对 transport 来说，消息只是带类型的字节载荷。
- 可测性要求：注入「丢包 / 延迟 / 重排」的 wrapper 必须存在。
- DoD：回环互发通过；对端断开自动重连；5% 丢包下不阻塞；`-race` 干净。

### L3 Raft 核心层 — `internal/raft`（~1800 行，**纯逻辑**）

- 职责：term / votedFor / 角色、日志内存索引、复制进度 tracker、选举与心跳、日志匹配与提交规则
  （**只提交当前 term**）、快照触发判定、单步成员变更、ReadIndex 状态。
- 关键设计：**纯函数式状态机**，不碰 IO、不碰时钟、不起 goroutine：
  ```go
  type State struct{ ... }
  func NewState(cfg Config, peers map[uint64]string) *State
  func (s *State) Tick(now uint64) []Effect
  func (s *State) Step(msg Message) []Effect
  ```
  `Effect` 是「意图」：`Send(to,msg)` / `Persist(entries, hardState)` / `TruncateAfter(i)` /
  `Commit(i)` / `Apply(i, entries)` / `TakeSnapshot(i)` / `CompactBefore(i)`。
  真正的 IO 由 L4 执行。
- DoD：本层用**内存假 transport** 就能跑起 3 节点集群并完成选主 + 复制；
  不变量检查全过（同 term 最多一个 leader、index-term 唯一、已提交不丢、apply 单调无空洞）。

### L4 驱动层 — `internal/group`（~1200 行）

- 职责：把 L1/L2/L3 粘起来。每 group 一个 goroutine，统一处理 tick / 收消息 / 客户端请求；
  把 `Effect` 落实为真实 IO：**先持久化（fsync）再发消息/apply**；apply 循环调 `StateMachine.Update`；
  快照：触发 → SaveSnapshot 到临时文件 → 原子替换 → 写元数据 → 压缩日志；
  恢复：读 meta + 最新快照 + 重放日志。
- DoD：单 group 单节点「写 → 持久化 → apply → 重启 → 恢复」全闭环；
  3 节点真 TCP 读写通过；杀 1 个仍可用。

### L5 会话与读语义层 — `internal/session` + 读路径（~500 行）

- 职责：session 注册/注销/去重（随状态机快照一起持久化）、ReadIndex（心跳确认多数派）、
  SyncRead（等 applyIndex 追上）、StaleRead。
- DoD：同 session 同序列号重复提交只应用一次；leader 失联后不返回旧读；SyncRead 立即可见。

### L6 宿主层 — `host.go` `cluster.go` `config.go`（~600 行）

- 职责：多 group 的注册表与生命周期（StartCluster / StopCluster / Close）、请求路由、
  启动时扫描数据目录恢复所有 group、配置校验。
- DoD：2 个以上 group 并行互不影响；Host 重启后所有 group 恢复；关闭干净无残留 goroutine。

### L7 加固（不新增包）

- 模型测试（随机事件 + 随机分区/杀节点 + 最终一致性比对）、故障注入、基准、文档。
- DoD：1000 个随机种子全部通过（见 §7）。

## 4. 关键设计决策

| # | 决策 | 取值 | 理由 |
|---|---|---|---|
| D1 | 语言 / 版本 | Go 1.24 | 与现有部署环境一致 |
| D2 | 日志存储 | 自写分段 WAL，不引 pebble | 零依赖；数据量级不需要 LSM |
| D3 | 编码 | 手写 varint + tag | 去掉 6k 行生成代码 |
| D4 | 并发模型 | 每 group 单 goroutine + channel | 简单、无锁；性能后置 |
| D5 | Raft 核心形态 | 纯函数：`Step/Tick → []Effect` | 可确定性测试，IO 与算法彻底分离 |
| D6 | 成员变更 | 一次一个节点，串行生效 | 不做 joint consensus，但保证单步安全 |
| D7 | 提交规则 | 只提交当前 term 的条目 | Raft 论文 §5.4.2，经典坑 |
| D8 | 读 | ReadIndex + 心跳确认多数派 | 不依赖时钟 |
| D9 | 快照 | 全量写临时文件再原子改名 | 无分片、无压缩 |
| D10 | 持久化顺序 | 日志 fsync 先于应答/发消息 | 真正确认语义 |
| D11 | 传输 | TCP，长度前缀帧，消息打包 | 首版不做 TLS |
| D12 | 不做 VFS | 可替换边界放 L1 的 store 接口（`LogStore`/`SnapshotStore`/`MetaStore`）；`os` 调用只允许出现在 `internal/fileutil` | 换文件系统不是真需求（Raft 依赖 fsync/原子 rename，NFS/S3 给不了）；VFS 的 15 个方法会扩散到上层。故障注入走 store 层 wrapper，内存盘用 `memstore` 实现 L1 接口 |

## 5. 磁盘布局

```
<data-dir>/<clusterID>-<nodeID>/
    wal/000001.seg                             # 分段日志（约 64 MiB 一段）
    wal/000002.seg
    snapshot/0000000000000100.snap             # 快照：首个帧是 meta，后面是状态机数据
    state                                      # HardState：term / vote / commit（原子替换）
```

快照 meta 内嵌在 `.snap` 文件里（首帧），不再单独有 `.meta` 文件——meta 与数据同一次原子替换。

恢复顺序：读 state → 读最新快照 → 装载状态机 → 重放快照之后的日志 → 恢复 commitIndex。

## 6. 里程碑（与层对齐）

| 阶段 | 完成层 | 验收 | 估时 |
|---|---|---|---|
| P0 | L0 | 编解码 / 帧 / 原子写单测通过 ✅ 2026-12-30 | 0.5 周 |
| P1 | L1 | WAL 与快照的写读、截断、崩溃自愈通过 + 基准 ✅ 2026-12-30 | 1 周 |
| P2 | L2 | TCP 传输回环、重连、丢包注入通过 | 1 周 |
| P3 | L3 | **内存 3 节点集群**选主 + 复制跑通，不变量全过 | 1.5 周 |
| P4 | L4 | 单 group 端到端 + 重启恢复；3 节点真 TCP 可用 | 1.5 周 |
| P5 | L5 | 幂等 + 线性读 + SyncRead 通过 | 1 周 |
| P6 | L6 | 多 group 并行 + Host 重启恢复 | 1 周 |
| P7 | L7 | 模型测试 1000 轮 + 故障注入 + 基准 | 2 周 |

合计约 9.5 周（单人）。**P3 是第一个真正的里程碑**：此时算法已被证明可用，之后全是接 IO。

## 7. 测试策略

1. **每层自带单测**（见各层 DoD），下层不稳不往上建
2. **集群集成**：3 节点 / 5 节点同步读写
3. **故障注入**：随机杀 leader、随机重启、随机丢包与延迟
4. **模型测试**：随机事件序列 + 随机分区，结束后比对所有节点状态机
5. **不变量**（每条都断言）：
   - 已提交的日志不丢
   - 同一 index 上不出现两个不同 term 的条目
   - 任意时刻最多一个 leader（同 term）
   - apply 顺序单调、无空洞
6. **重启一致性**：任意时间点重启，恢复后与快照状态一致

一根红线：M3（L3）阶段就写「内存集群 + 不变量检查」，后面每加一层都跑它，不许退化。

## 8. 风险

| 风险 | 影响 | 应对 |
|---|---|---|
| Raft 细节写错（提交规则、日志匹配） | 丢数据且难察觉 | 严格照论文 §5.4；模型测试兜底 |
| 快照与日志边界不一致 | 重启后状态错 | 快照点单点写入 + 原子改名 + 单测覆盖 |
| 成员变更与选举并发 | 双 leader | 单步变更 + 变更期间禁选（论文 §4.2 思路） |
| 分层后上层返工改下层接口 | 返工 | 每层接口先在 PLAN 里定死；改动走决策表 |
| 性能太差 | 不可用 | 首版不优化；P7 后按需做批量/流水线 |
| scope 蔓延 | 写不完 | 非目标表当合同，新增需明确同意 |

## 9. 与 dragonboat 的对应（只作参考）

| skiff 层 | dragonboat 对应 | 差别 |
|---|---|---|
| L0 原语 | internal/fileutil, internal/utils, internal/id | 重写，去掉 vfs/bitmap 等 |
| L1 存储 | internal/logdb（pebble + sharded） | 改自写分段 WAL，零依赖 |
| L2 传输 | internal/transport + raftpb | 手写编解码；砍 gossip/chunk/metrics |
| L3 核心 | internal/raft | 改成纯函数 `Step → []Effect` |
| L4 驱动 | node.go, engine.go, internal/rsm | 砍掉 worker 池/bitmap 调度，先单 goroutine |
| L5 会话/读 | client, internal/rsm/session* | 保留语义，实现简化 |
| L6 宿主 | nodehost.go | 找回来只留必要方法 |

## 10. 待确认

- [ ] 语言确认：Go 1.24（假设）
- [ ] 数据规模：单 group 日志量级、快照大小（决定 WAL 分段大小与快照方式）
- [ ] 是否需要 TLS / 多数据中心
- [ ] P3 之前是否引入「状态机 + 校验」的可视化/调试工具

## 11. 变更记录

- 2026-12-30 初稿：目标、非目标、API 草案、决策、里程碑（v0）
- 2026-12-30 v1：改为自下而上分层（L0–L7），每层给接口契约与 DoD，里程碑对齐层次
- 2026-12-30 v2：展开 L0 明细（三个包的清单、接口、DoD）
- 2026-12-30 v3：L0 细节落盘到 docs/L0.md；砍掉 clock 包（tick 通道注入）
- 2026-12-30 v4：L0 已实现（internal/codec + internal/fileutil），P0 完成
- 2026-12-30 v5：新增 D12（不做 VFS，可替换边界放 L1 接口）
- 2026-12-30 v6：L1 细节落盘 docs/L1.md；Append/Sync 拆分；磁盘布局改为每节点一目录，快照 meta 内嵌
- 2026-12-30 v7：L1 已实现（storage/wal/snapshot/meta/memstore），P1 完成
