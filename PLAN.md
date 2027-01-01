# skiff — 一个最小可用的多 group Raft 共识库

> 状态：v11 · 2026-12-31 · 待确认项见 §11
> dragonboat 只作参考，不照抄代码；构建顺序自下而上，每层独立可测。
> **维护规则**：已完成层在 §3 只留一行（细节进 `docs/LN.md`）；每次更新顺手删掉已过期的话。
> **评审不入库**：评审报告与测试签核报告（`reviews/*.md`）**不进 main**——只留在 worker 分支，用 `git show <branch>:reviews/...` 读；issues/PLAN 引用评审一律写「分支 @ SHA」。

## 0. 一句话

skiff 用 Go 重写**最小功能集合**的多 group Raft 共识库：
选举、日志复制、快照、成员变更、session 幂等、线性读、重启恢复。
不兼容 dragonboat 的 API 与磁盘格式，也不追求吞吐极限。

## 1. 目标与非目标

### 目标

- 3/5 节点集群，容忍少数派故障，**不丢已提交的数据**
- 选举带 **PreVote 预投票**：分区节点回归时不涨 term、不打断在任 leader
- 一个进程（Host）跑多个 Raft group，各自独立选举与复制
- 写：Propose / SyncPropose（带 session 幂等去重）
- 读：ReadIndex 线性读、SyncRead（等 apply 完成）、StaleRead
- 快照：定期快照 + 日志压缩；重启从快照 + 日志恢复
- 成员变更：单次一个的 AddNode / RemoveNode
- 首版零第三方依赖（只用标准库）

### 非目标（明确不做，新增需同意）

| 砍掉 | 理由 |
|---|---|
| gossip / memberlist | 地址由配置静态给出 |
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

构建顺序：**L0 → L1 → L2 → L3 → L4 → L5 → L6 → L7**，下层没通过 DoD 不往上走。

| 层 | 状态 | 细节 |
|---|---|---|
| L0 原语 `internal/codec` `internal/fileutil` | ✅ 2026-12-30 | `docs/L0.md` |
| L1 存储 `internal/storage` `wal` `snapshot` `meta` `memstore` | ✅ 2026-12-30 | `docs/L1.md` |
| L2 传输 `internal/wire` `internal/transport` | ✅ 2026-12-31 | `docs/L2.md` |
| L3 Raft 核心 `internal/raft` | 📝 设计定稿（未实现）2026-12-31 | `docs/L3.md` |

### L2 消息与传输层 — `internal/wire` `internal/transport`（~1000 行，细节见 `docs/L2.md`）

- 职责：12 种消息（含 PreVote 两种）的手写编解码、TCP 长连接与重连、发送队列与批量、
  `MemTransport`（L3 集群测试用）与 `FaultTransport`（丢包/延迟/重排/分区）。
- 接口：`Transport{Start(onMsg); Send(clusterID, to, msgs) error; Stop()}`；`Send` 永不阻塞，满了丢弃（raft 会重试）。
- DoD：往返编解码全过；TCP 回环 + 自动重连；5% 丢包下 `Send` 不阻塞；`-race` 干净。

### L3 Raft 核心层 — `internal/raft`（~1800 行，**纯逻辑**）

- 职责：term / votedFor / 角色、**PreVote 预投票**、日志内存索引、复制进度 tracker、选举与心跳、
  日志匹配与提交规则（**只提交当前 term**）、快照触发判定、单步成员变更、ReadIndex 状态。
- 关键设计：**纯函数式状态机**，不做 IO 副作用（只读 `LogView` 查询除外，C4）、不碰时钟、不起 goroutine：
  ```go
  type State struct{ ... }
  func NewState(cfg Config, peers map[uint64]string) *State
  func (s *State) Tick(now uint64) []Effect
  func (s *State) Step(msg Message) []Effect
  ```
  `Effect` 是「意图」：`Send(to,msg)` / `Persist(entries, hardState)` / `TruncateAfter(i)` /
  `Commit(i)` / `Apply(i, entries)` / `TakeSnapshot(i)` / `CompactBefore(i)` / `Reset(snapshot)`（C5 增补）。真正的 IO 由 L4 执行。
- DoD：本层用**内存假 transport** 就能跑起 3 节点集群并完成选主 + 复制；
  不变量检查全过（同 term 最多一个 leader、index-term 唯一、已提交不丢、apply 单调无空洞）；
  **PreVote 用例**：落后节点（term 落后、日志落后）发起预投票被拒，term 不涨、leader 不被打断。

### L4 驱动层 — `internal/group`（~1200 行）

- 职责：把 L1/L2/L3 粘起来。每 group 一个 goroutine，统一处理 tick / 收消息 / 客户端请求；
  把 `Effect` 落实为真实 IO：**先持久化（fsync）再发消息/apply**；apply 循环调 `StateMachine.Update`；
  快照：触发 → SaveSnapshot 到临时文件 → 原子替换 → 写元数据 → 压缩日志；
  恢复：读 meta + 最新快照 + 重放日志。
- L1 基准提示：fsync 是瓶颈，**leader 必须攒批再 Sync**（100 条一批比逐条快 ~100 倍）。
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
- DoD：1000 个随机种子全部通过（见 §8）。

## 4. 关键设计决策

| # | 决策 | 取值 | 理由 |
|---|---|---|---|
| D1 | 语言 / 版本 | Go 1.24 | 与现有部署环境一致 |
| D2 | 日志存储 | 自写分段 WAL，不引 pebble | 零依赖；Raft 日志是纯顺序访问，LSM 用不上 |
| D3 | 编码 | 手写 varint + tag | 去掉 6k 行生成代码 |
| D4 | 并发模型 | 每 group 单 goroutine + channel | 简单、无锁；性能后置 |
| D5 | Raft 核心形态 | 纯函数：`Step/Tick → []Effect`（无副作用、无时钟、无 goroutine；允许经只读 `LogView` 查询，界定见 §11.1 C4） | 可确定性测试，IO 副作用与算法彻底分离 |
| D6 | 成员变更 | 一次一个节点，串行生效 | 不做 joint consensus，但保证单步安全 |
| D7 | 提交规则 | 只提交当前 term 的条目 | Raft 论文 §5.4.2，经典坑 |
| D8 | 读 | ReadIndex + 心跳确认多数派 | 不依赖时钟 |
| D9 | 快照 | 全量写临时文件再原子改名 | 无分片、无压缩 |
| D10 | 持久化顺序 | 日志 fsync 先于应答/发消息 | 真正确认语义 |
| D11 | 传输 | TCP，长度前缀帧，消息打包 | 首版不做 TLS |
| D12 | 不做 VFS | 可替换边界放 L1 的 store 接口；`os` 调用只允许出现在 `internal/fileutil` | 换文件系统不是真需求；故障注入走 store 层，内存盘用 `memstore` |
| D13 | 不做时钟抽象 | tick 通道构造时注入（生产传 `time.Ticker.C`） | 测试直接喂 chan，不需要接口 |
| D14 | 选举 | 带 PreVote 预投票（论文 §9.6） | 分区节点回归时不涨 term、不打断在任 leader；代价是 2 种消息 + 约 100 行 |

## 5. 磁盘布局

```
<data-dir>/<clusterID>-<nodeID>/
    wal/000001.seg                             # 分段日志（约 64 MiB 一段）
    wal/000002.seg
    snapshot/0000000000000100.snap             # 快照：首个帧是 meta，后面是状态机数据
    state                                      # HardState：term / vote / commit（原子替换）
```

恢复顺序：读 state → 读最新快照 → 装载状态机 → 重放快照之后的日志 → 恢复 commitIndex。

## 6. 里程碑

| 阶段 | 完成层 | 验收 | 估时 |
|---|---|---|---|
| P0 | L0 | 编解码 / 帧 / 原子写单测通过 ✅ 2026-12-30 | 0.5 周 |
| P1 | L1 | WAL 与快照的写读、截断、崩溃自愈通过 + 基准 ✅ 2026-12-30 | 1 周 |
| P2 | L2 | TCP 传输回环、重连、丢包注入通过 | 1 周 |
| P3 | L3 | **内存 3 节点集群**选主（含 PreVote）+ 复制跑通，不变量全过 | 1.5 周 |
| P4 | L4 | 单 group 端到端 + 重启恢复；3 节点真 TCP 可用 | 1.5 周 |
| P5 | L5 | 幂等 + 线性读 + SyncRead 通过 | 1 周 |
| P6 | L6 | 多 group 并行 + Host 重启恢复 | 1 周 |
| P7 | L7 | 模型测试 1000 轮 + 故障注入 + 基准 | 2 周 |

剩余约 8.5 周（单人）。**P3 是第一个真正的里程碑**：此时算法已被证明可用，之后全是接 IO。

## 7. 已完成记录

| 层 | 包 | 非测试行 | 覆盖率 | 验证 |
|---|---|---:|---:|---|
| L0 | `internal/codec` | 270 | 95.9% | fuzz 各 5s（~400 万次）通过；帧截断/位翻转/超长长度边界通过 |
| L0 | `internal/fileutil` | 159 | 79.5% | 原子写、崩溃点（tmp 存在但未 rename）测试通过 |
| L1 | `internal/storage` | 99 | — | 类型 + 三个接口 |
| L1 | `internal/wal` | 837 | 81.2% | 模型测试 20 种子 × 300 步；尾帧截断/坏 crc/中间段坏/段头坏各有用例 |
| L1 | `internal/snapshot` | 189 | 76.8% | 原子替换、旧快照保留、坏文件跳过 |
| L1 | `internal/meta` | 79 | 76.5% | 往返、覆盖写、损坏报错 |
| L1 | `internal/storage/memstore` | 308 | 77.9% | 故障注入钩子 `FailAppendN/FailSyncN/FailTruncN/FailSaveN` |

- 全量校验：`gofmt -l .` 干净、`go vet ./...` 通过、`go test ./... -race -count=1` 通过。
- 基准（M4 Pro / APFS）：`Append` 1 条 + fsync ≈ 4.9 ms；100 条 + fsync ≈ 4.2 ms（每条 42 µs）。
- 提交：`2195057` L0、`beb29b1` L1（另有 docs 提交 `58009d4` D12、`3039f74` L1 设计）。

## 8. 测试策略

每层自带单测（见各层 DoD），下层不稳不往上建。往上再加：3/5 节点集成、故障注入（杀 leader /
重启 / 丢包 / 延迟）、模型测试（随机事件 + 随机分区，结束后比对所有节点状态机）。

**四条不变量**（每条都断言）：已提交日志不丢；同一 index 不出现两个 term；同 term 最多一个
leader；apply 顺序单调无空洞。重启一致性：任意时间点重启，恢复后与快照状态一致。

红线：L3 阶段就写「内存集群 + 不变量检查」，后面每加一层都跑它，不许退化。

## 9. 风险

| 风险 | 影响 | 应对 |
|---|---|---|
| Raft 细节写错（提交规则、日志匹配） | 丢数据且难察觉 | 严格照论文 §5.4；模型测试兜底 |
| 快照与日志边界不一致 | 重启后状态错 | 快照点单点写入 + 原子改名 + 单测覆盖 |
| 成员变更与选举并发 | 双 leader | 单步变更 + 变更期间禁选（论文 §4.2 思路） |
| 分层后上层返工改下层接口 | 返工 | 每层接口先在 PLAN 里定死；改动走决策表 |
| 自写 WAL 格式没人验证过 | 数据损坏 | L1 模型测试 + 崩溃截断用例；接口可换实现（D12） |
| scope 蔓延 | 写不完 | 非目标表当合同，新增需明确同意 |

## 10. 与 dragonboat 的对应（只作参考）

| skiff 层 | dragonboat 对应 | 差别 |
|---|---|---|
| L0 原语 | internal/fileutil, internal/utils, internal/id | 重写，去掉 vfs/bitmap 等 |
| L1 存储 | internal/logdb（pebble + sharded） | 改自写分段 WAL，零依赖 |
| L2 传输 | internal/transport + raftpb | 手写编解码；砍 gossip/chunk/metrics |
| L3 核心 | internal/raft | 改成纯函数 `Step → []Effect` |
| L4 驱动 | node.go, engine.go, internal/rsm | 砍掉 worker 池/bitmap 调度，先单 goroutine |
| L5 会话/读 | client, internal/rsm/session* | 保留语义，实现简化 |
| L6 宿主 | nodehost.go | 找回来只留必要方法 |

## 11. 待确认

- [ ] 数据规模：单 group 日志量级、快照大小（决定 WAL 分段大小与快照方式）
- [ ] 是否需要 TLS / 多数据中心
- [ ] P3 之前是否引入「状态机 + 校验」的可视化/调试工具

### 11.1 L3 待决（2026-12-31 记，等拍板后才开始 L3）

来源：L3 设计草案 `hold/l3-draft`（`c2ab9ad`，482 行，未进 main）§9 + T-16R 评审（`5225933`，`reviews/T-16-review.md`）。草案文件：`git show hold/l3-draft:docs/L3.md`。「倾向」= 文档建议，未拍板前按待确认处理。

**A. 草案待确认（C1–C5）**

| 编号 | 问题 | 倾向 | 阻塞 |
|---|---|---|---|
| C1 | ReadIndex 请求关联 ID / 心跳轮次没字段可带（`wire.Message` 无通用 context） | **已定（2026-12-31，参照 dragonboat）**：复用 `Hint` 装 ctx，**不加字段、不改 L2 编码**。ctx = 每次读请求新生成的随机非零 `uint64`（deadline 归 L5，不上 wire）。语义：`ReadIndex.Hint = ctx`；leader 记 `readStatus{index, ctx, acks}`；`Heartbeat.Hint = 待确认读的 ctx`；`HeartbeatResp.Hint` 原样回显；`ReadIndexResp{LogIndex, Hint = s.ctx}`（回**请求自己的** ctx——dragonboat `handleReadIndexLeaderConfirmation` 回的是确认那轮心跳的 `m.Hint`，多 ctx 被一次 confirm 放行时老请求会收错 ctx，别学）；follower 转发 `ReadIndex` 时原样带 Hint。写进 `docs/L2.md` §3.3（Hint 在 4 种消息里的含义）与 L3 §3.5。dragonboat 参照：`raftpb.SystemCtx{Low,High}` 拆进 `Message.Hint/HintHigh`（`request.go` `pendingReadIndex.genCtx`、`internal/raft/readindex.go`、`raft.go` `handleLeaderReadIndex`/`handleHeartbeatMessage`/`handleLeaderHeartbeatResp`） | §1.4 / §3.5 定稿与 L5 对接 |
| C2 | AddNode 要不要要求新节点先追平 | **已定（2026-12-31，不设守卫）**：AddNode 立即生效——leader 应用后 `setRemote(new, match=0, next=lastIndex+1)`，新节点立刻进 quorum，靠正常复制/`InstallSnapshot` 追平；**不做追平守卫、不加 observer/learner 角色**（`match >= lastIndex - CatchUpEntries` 的守卫行不通：非成员收不到复制，match 永远是 0）。参照 dragonboat 默认行为（`internal/raft/raft.go` `addNode`；它另有 observer 角色走「先观察者追平再转正」，skiff 首版不做）。风险与运维注记写进 L3 §3.7 / §6：追平慢或不可达的新节点会立即拉高 quorum、降可用性；调用方应先确保新节点已启动可达再 Add。一次只允许一个 pending 成员变更、被移除节点不得加回 | §3.7 Add 路径与成员变更用例 |
| C3 | PreVote 要不要 Config 开关 | **已定（2026-12-31）**：恒开，无开关（`Config` 无 PreVote 字段）；混合开关的集群行为未定义、测试矩阵翻倍。写进 L3 修订稿 §1.2/§6 | §1.2 Config 字段 / NewState 签名 |
| C4 | D5「不碰 IO」字面界定 | **已定（2026-12-31，按倾向 (a)）**：D5 修订为「**无副作用、无时钟、无 goroutine；允许对 L4 拥有的状态做只读查询**」。L3 持只读 `LogView` 接口（`FirstIndex/LastIndex/Term/Entries`），L4 用 wal 包适配器注入（`Term`→`LogStore.Term`、`Entries`→`LogStore.Read`、快照点 term 由 wal position 记录回答），测试用内存实现；**日志的一切修改只经 Effect 发生**。拒绝 (b)：Step 要查哪些 index 取决于消息内容，L4 预灌等于复刻 L3 判断逻辑。参照 dragonboat 的只读 `Log` 接口 / etcd/raft `Storage` 同构 | §2.2 边界定稿（§3.3 Hint 扫描、§3.2 日志新旧比较照草案写） |
| C5 | Effect 名单缺 `Reset`（InstallSnapshot 覆盖本地日志需要） | **已定（2026-12-31，按 (a)）**：增补 `EffectReset`（PLAN §3 L3 Effect 名单与修订稿 §1.3 同步）；`EffectReset` 必带快照（见 P2-4）。拒绝 (b)：`TruncateAfter(0)` 表达不了快照点 term。L1 `LogStore.Reset(index, term)` 已就绪（先写 position 标记 fsync 再删旧段） | §1.3 Effect 定稿与 §3.4 InstallSnapshot 路径 |

**B. 评审新增待确认（CR-1..CR-5）**

| 编号 | 问题 | 倾向 |
|---|---|---|
| CR-1 | 选举随机化 Seed 来源；全集群同值时 `Seed^id` 首输出可能相关 | **已定（2026-12-31）**：每节点独立 Seed，L4 用 `hash(clusterID, nodeID, 启动盐)` 派生；文档写死「不得全集群同值」；State 内 splitmix64 状态 = `cfg.Seed ^ id`；测试用固定 Seed |
| CR-2 | `Tick(now)` 的 now 单位/起点/跳变；ElectionTick 与 HeartbeatTick 是否同单位 | **已定（2026-12-31）**：now = tick 计数（整数）、起点 0、两者同单位；允许跳变（一次前进多个 tick）——到期事件一次性触发、不按跳过量补发，deadline 重设一律基于 now；now 回退视为调用方 bug，该次 Tick 忽略 |
| CR-3 | StaleRead 走不走 L3 | **已定（2026-12-31）**：不走，L4/L5 直接读本地 appliedIndex 上的状态，不经 L3、不发消息 |
| CR-4 | 同一次返回里多个 `Persist` 的合并规则（L4 要攒批 fsync） | **已定（2026-12-31）**：约定一次返回至多一个 `Persist`（写进 L3 修订稿 §1.3 次序约定），L4 每批只做一次 fsync |
| CR-5 | `ClusterID` 谁填（L3 State 无 clusterID 字段） | **已定（2026-12-31）**：L4 发送前统一填（写进 `EffectSend` 注释）；State 不持有 clusterID |

**C. 4 条 P2（照草案原文写码会写错，派实现前先出修订稿）**

| 编号 | 问题 | 修法 |
|---|---|---|
| P2-1 | ReadIndex 的 acks 无轮次锚点（旧 resp 也算数 → 被废黜 leader 可能用旧 ack 凑多数，线性一致性窗口） | **已定（2026-12-31，同 C1 机制）**：ctx 回显当轮次锚点，不加水水位/轮次号。`readIndex.pending` 用 `map[ctx]*readStatus`；只计 `HeartbeatResp{Hint == 该 ctx}` 的 ack；旧轮 resp 带旧 ctx 或 0 → pending 查不到 → 不计；放行后从 pending 删；退位清空 pending。dragonboat `internal/raft/readindex.go` `confirm(ctx, from, quorum)` 同构 |
| P2-2 | `Hint` 回退守卫不足（过期拒绝能把 next 拉回 match 以下）；首句公式与后文不一致 | **已定（2026-12-31）**：统一 `next = max(Hint+1, match+1, snapMeta.Index+1)`，删含混公式；I5 补断言 `next >= match+1`、`next >= snapMeta.Index+1`（写进修订稿 §3.3/§5） |
| P2-3 | `recentActive` 语义未定义（谁置/何时清/判活用啥） | **已定（2026-12-31，首版删掉）**：`Progress` 不要 `recentActive` 字段；leader 不因失联主动退位（§6）；PreVote 的「leader 还活着」判据是 follower 自己的 `now < electionDeadline`（收合法心跳/AppendEntries 重设） |
| P2-4 | `EffectReset` 不带快照 Meta/Data，L4 没法「先装快照再 Reset」 | **已定（2026-12-31，随 C5 一并进修订稿）**：`Effect` 加 `Snapshot *wire.Snapshot`（Meta+Data 必填，仅 EffectReset 用）；`EffectReset` 的 `Index/Term` = 快照点、`Snapshot` 必非 nil。L4 执行序写死：**`RecoverFromSnapshot(Snapshot.Data)` → `LogStore.Reset(Index, Term)` → commitIndex = Index 并持久化 → `Send(InstallSnapshotResp)`**（状态机恢复失败 fail-stop，不得 Reset）。修订稿 §1.3 Effect 注释 + §3.4 第 3 点按此写 |

**D. 还挂着的老 ISSUE（open，动前不改）**

| ISSUE | 内容 | 严重度 |
|---|---|---|
| 3 | Append 批内失败留下部分写入，失败语义未定义（L1） | medium |
| 4 | D12「os 只允许在 fileutil」与实现不符（L1） | medium |
| 5 | `storage.ErrCorrupt` 从未被返回（L1） | medium |
| 21 | `CompactBefore` 把 boundary 钳到 lastIndex（L1） | medium |
| 37 | L0 API 表达力缺口（low） | low |

**E. 拍板后的建议顺序**：① 定 A/B → 草案修订版（收 P2-1..4 + C/CR 结论）落进 main 并评审 → ② L3 实现 TDD 红→绿（纯函数 `State`/`Effect` + 内存 3 节点选主/复制 + 不变量）→ ③ D 的 5 条老 ISSUE 是否在 L3 前清掉。

## 12. 变更记录

- 2026-12-30 v0–v2：初稿、改为自下而上分层 L0–L7、展开 L0 明细
- 2026-12-30 v3：L0 细节落盘 `docs/L0.md`；砍掉 clock 包（tick 通道注入）
- 2026-12-30 v4：L0 已实现（codec + fileutil），P0 完成
- 2026-12-30 v5：新增 D12（不做 VFS）
- 2026-12-30 v6：L1 细节落盘 `docs/L1.md`；Append/Sync 拆分；磁盘布局每节点一目录
- 2026-12-30 v7：L1 已实现（storage/wal/snapshot/meta/memstore），P1 完成
- 2026-12-30 v8：**瘦身**：L0/L1 详情移出 §3 只留一行、§8 测试策略压成一段；新增 §7 已完成记录；补 D13（不做时钟抽象）；风险表加「自写 WAL」
- 2026-12-30 v9：PreVote 纳入第一期（D14）：L2 加两种消息，L3 加预投票
- 2026-12-30 v10：L2 细节落盘 `docs/L2.md`（12 种消息、PreVote 两种、MemTransport/FaultTransport）
- 2026-12-31 v11：评审报告不入库（`reviews/` 从 main 清理，只留 worker 分支）；`issues/ISSUE-1..38` 承接 L0/L1 评审发现
- 2026-12-31 v12：L2 完成（wire + transport TCP + mem + fault；T-18..T-24）；L3 设计草案（`hold/l3-draft`，482 行）待 C1..C5/CR-1..5 拍板后落盘
- 2026-12-31 v13：§11.1 记录 L3 待决清单（C1–C5、CR-1..5、P2-1..4、老 ISSUE 3/4/5/21/37），拍板后才开始 L3
- 2026-12-31 v14：wire 协议加版本号（T-25，合并 `e6b9e5f`）：batch 头 `uvarint version=1` + 每消息 `uvarint msgLen` 定界（同版本内只许在消息尾部追加字段，不兼容改动必须升版本）+ hello 帧带版本（不符 `wire.ErrVersion` 拒连）；`docs/L2.md` §3.1/§3.2/§5.1/§9 同步
- 2026-12-31 v15：磁盘格式加版本号（T-26，合并 `0dea511`）：`state` 与快照 meta 帧头部 `uvarint FormatVersion=1`，不符返 `storage.ErrVersion`（快照 `List`/`Open` 上抛不跳过）；WAL 段头版本错 wrap `storage.ErrVersion`；`docs/L1.md` §3/§4/§5 同步
- 2026-12-31 v16：§11.1 拍板 C1 与 P2-1——ReadIndex 复用 `Hint` 装 ctx（不加字段、不改 L2 编码），`Heartbeat.Hint` 带 ctx、`HeartbeatResp.Hint` 回显，ctx 回显即轮次锚点（参照 dragonboat，回包必须回请求自己的 ctx）
- 2026-12-31 v17：§11.1 拍板 C2——AddNode 不设追平守卫，立即给投票权，靠正常复制/快照追平（同 dragonboat 默认，不加 observer/learner 角色）
- 2026-12-31 v18：§11.1 拍板 C4——D5 界定为「无副作用、无时钟、无 goroutine；允许经只读 LogView 做只读查询」，D5 决策表与 §3 L3 描述同步
- 2026-12-31 v19：§11.1 拍板 C5（增补 `EffectReset`）与 P2-4（`EffectReset` 必带 `Snapshot` Meta+Data，L4 执行序 RecoverFromSnapshot → Reset → Commit → Send）；§3 L3 Effect 名单同步
- 2026-12-31 v20：§11.1 拍板余下全部 C3 / CR-1..5 / P2-2 / P2-3；L3 修订稿落盘 `docs/L3.md`（进 main）；`docs/L2.md` §3.3 补 `Hint` 在 Heartbeat/ReadIndex 四种消息里的语义（C1）
