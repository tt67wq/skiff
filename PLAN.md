# skiff — 一个最小可用的多 group Raft 共识库

> 状态：v36 · 2027-01-02 · 待确认项见 §11（L0–L6 已合入 main（L6 `3d53aa0`）；L7 设计 v2.1 定稿、D-L7-1~5 已拍板（照稿）、实现 T-60 已派）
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
| 并发状态机 / 磁盘状态机 | 只保留内存版 `StateMachine` 接口（L4 v5 可选 `AsyncSnapshotter` 只把快照写盘移出 loop，不是并发状态机，待评审） |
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
func (h *Host) ProposeSession(ctx context.Context, clusterID uint64, s *Session, cmd []byte) error
// 口径（T-36 P3-5 → docs/L6.md v2 D-L6-6）：返回值不承载业务结果（重复返 (nil,nil)，docs/L5.md §2.2 C1'），
// 已去掉 Result（v31 回改）；要值走 SyncRead/StaleRead。
func (h *Host) Addr() string // 共享 transport 实际监听地址（ListenAddr 含 :0 时回填对端地址表；docs/L6.md v2 补，D-L6-12）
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
| L3 Raft 核心 `internal/raft` | ✅ 2027-01-01 | `docs/L3.md` |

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
  显式指名恢复（**不扫目录**，v31 回改；D-L6-5）、共享 transport 与 tick 扇出、配置校验。设计见 `docs/L6.md` v2。
- DoD：2 个以上 group 并行互不影响；Host 重启后所有 group 恢复；关闭干净无残留 goroutine。

### L7 加固（不新增包）

- 模型测试（随机事件 + 随机分区/杀节点 + 最终一致性比对）、故障注入、基准、文档。设计见 `docs/L7.md` v2.1（D-L7-1~5 已拍板 2027-01-02：照稿）。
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
| P2 | L2 | TCP 传输回环、重连、丢包注入通过 ✅ 2026-12-31 | 1 周 |
| P3 | L3 | **内存 3 节点集群**选主（含 PreVote）+ 复制跑通，不变量全过 ✅ 2027-01-01 | 1.5 周 |
| P4 | L4 | 单 group 端到端 + 重启恢复；3 节点真 TCP 可用 ✅ 2027-01-02 | 1.5 周 |
| P5 | L5 | 幂等 + 线性读 + SyncRead 通过 ✅ 2027-01-02 | 1 周 |
| P6 | L6 | 多 group 并行 + Host 重启恢复 ✅ 2027-01-02 | 1 周 |
| P7 | L7 | 模型测试 1000 轮 + 故障注入 + 基准 | 2 周 |

剩余约 2 周（单人，P7）。P6 已过（2027-01-02）：L6 合入；接下来是模型测试（L7）。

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
| L4 | `internal/group` | 1722 | — | 22 契约测试（21 验收 + `TestProposalRoundWaitValues`）+ T-33 子测（`mergePersistsHardState`）+ v5 异步子测 8 个（G14–G18）；变异 15/15（T-32T2）+ 5/5（T-32R）+ **v5 15/15**（T-39 13 杀 + T-44 补杀 m10/m13，T-45 复签 pass @ `dc73de3`）；`-race` 全绿；docs/L4.md v5 已实现合入（`9cb8a30`） |
| L5 | `internal/session` | 667 | — | 12 契约测试（T-43）；评审 T-47 pass @ `bb3b200`；签核 T-48 **fail** @ `d1a2f7f`（m11/m17 存活）→ T-49 补丁 `d5a4cd2`（P2-1 补偿取消 + P3-1/2/3 + 两条杀手）→ T-50 复签 **pass** @ `3d68796`（13/13 杀）；`-race` 全绿 |
| L6 | `skiff`（根包） | 651 | — | 8 契约测试（T-51）；评审 T-52 pass @ `1f48d2b`（P2×1：StartCluster‖Close 竞态 + P3×7）；签核 T-53 **fail** @ `f6c45a7`（m6/m8/m9/m10 存活）→ T-58 补丁 `022ab76`（4 杀手子测 + m3mid + P2-1 startWG + P3-2/4/6）→ T-59 复签 **pass** @ `4c42ead`（10/10 杀）；`-race` 全绿 |
| L3 | `internal/raft` | 1890 | — | 25 契约测试（24 + `TestSnapshotResult` 8 子测）；变异 12/12（T-28T2）+ 7/7（T-30T2 @ `1d5ffec`）；I1–I9 + I-snap-1~3 断言；`-race` 全绿 |

- 全量校验：`gofmt -l .` 干净、`go vet ./...` 通过、`go test ./... -race -count=1` 通过。
- 基准（M4 Pro / APFS）：`Append` 1 条 + fsync ≈ 4.9 ms；100 条 + fsync ≈ 4.2 ms（每条 42 µs）。
- 提交：`2195057` L0、`beb29b1` L1（另有 docs 提交 `58009d4` D12、`3039f74` L1 设计）。
- L2（`internal/wire` + `internal/transport`，含 `mem` / `fault`）：DoD 全过（`docs/L2.md` §8），`go test ./... -race` 全绿（合入 `e525857`）。
- L3（`internal/raft`，纯函数状态机 `Step/Tick → []Effect`）：DoD 全过（`docs/L3.md` §7）；TDD 红 `96decef` → 绿 `6df4ef5`；评审 fail（T-28R）→ 补断言 T-28P `c45a277` + 修 2 P1/3 P2/3 P3 T-28F `8309e5f`；复核 T-28R2（fx1）与复签 T-28T2（fx3）均 pass @ `8309e5f`；合入 `2f6c460`；P3-1 记 ISSUE-44（推迟）；T-29 审计（`99622e4`）→ ISSUE-46/47/48；T-30 修（红 `afb7511` → 绿 `d9faf3c`）+ T-30P 补测 `36f29c8` + T-30P2 P3 收尾 `1d5ffec`；评审 T-30R2 + 签核 T-30T2 双 pass @ `1d5ffec`（7/7 变异杀）；ISSUE-46/47 closed。
- L4（`internal/group`，单 loop goroutine + proposal 轮合批）：DoD 全过（`docs/L4.md` v4 §7）；设计 v1→v2（overlayLog）→v3（T-31 P2×4/P3×6）→v4（T-32 偏差 6 条 + 评审回灌）；TDD 红 `30b4acb` → 绿 `5edbd7d`（21 用例）；评审 T-32R fail（P1-1 同轮等待值、P2×3）→ 补 T-32P `3c11da9`（m7 钉住）+ T-32Q `eb047d1`（P1-1/P2-1/P2-2/P2-3）；复签 T-32T2（fx3）15/15 变异杀 + 复评 T-32R2（fx1）均 pass @ `eb047d1`；合入 `eafc312`；P3 记 ISSUE-52；L3 缝隙记 ISSUE-50/51；T-33 `3ceffb6` 钉 ISSUE-52 P3-b（`TestEffectOrder/mergePersistsHardState`，m1 必杀：m1 下旧 22 名 21 PASS/1 FAIL）。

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

## 11. 待确认与已定记录

- [ ] 数据规模：单 group 日志量级、快照大小（决定 WAL 分段大小与快照方式）
- [ ] 是否需要 TLS / 多数据中心
- [ ] P3 之前是否引入「状态机 + 校验」的可视化/调试工具

### 11.1 L3 待决 —— 已全部拍板（2026-12-31）

来源：L3 草案 `hold/l3-draft`（`c2ab9ad`）+ T-16R 评审（`skiff-fx1` @ `5225933`）。
**C1–C5、CR-1..CR-5、P2-1..P2-4 共 14 条全部已定**——逐条依据见 `docs/L3.md` §9 溯源表，
`Hint` 语义见 `docs/L2.md` §3.3。速查：

| # | 结论一行 |
|---|---|
| C1 / P2-1 | ReadIndex 复用 `Hint` 装 ctx（随机非零 uint64，deadline 归 L5 不上 wire）；`Heartbeat.Hint` 带 ctx、`HeartbeatResp.Hint` 回显、`ReadIndexResp.Hint` 回**请求自己的** ctx（dragonboat 回确认轮的 `m.Hint`，别学）；ctx 回显即轮次锚点，`reads map[ctx]*readStatus`，只认 `reads[Hint]` 命中的 resp |
| C2 | AddNode 不设追平守卫：立即 `match=0, next=lastIndex+1` 进 quorum，靠正常复制/快照追平；不加 observer/learner；一次一个成员变更、被移除节点不得加回 |
| C3 | PreVote 恒开，`Config` 无开关 |
| C4 | D5 = 无副作用、无时钟、无 goroutine；允许只读 `LogView` 查询（`FirstIndex/LastIndex/Term/Entries`） |
| C5 / P2-4 | 增补 `EffectReset`，必带 `Snapshot`（Meta+Data）；L4 序 `RecoverFromSnapshot → LogStore.Reset → 持久化 commitIndex → Send(InstallSnapshotResp)`，恢复失败 fail-stop |
| CR-1 | Seed 每节点独立：`hash(clusterID, nodeID, 启动盐)`，不得全集群同值；State 内 splitmix64 种子 = `cfg.Seed ^ id` |
| CR-2 | `now` = tick 计数、起点 0、与 ElectionTick/HeartbeatTick 同单位；允许跳变（到期事件一次触发，不补发）；回退忽略该次 Tick |
| CR-3 | StaleRead 不走 L3（L4/L5 直接读本地 appliedIndex） |
| CR-4 | 一次返回至多一个 `Persist` |
| CR-5 | `ClusterID` 由 L4 发送前填，State 不持有 |
| P2-2 | `next = max(Hint+1, match+1, snapMeta.Index+1)`，I5 补断言 |
| P2-3 | 删 `Progress.recentActive`；PreVote 判活用 follower 自身 `now < electionDeadline` |

老 ISSUE 仍 open（D 组，动前不改）：ISSUE-3（Append 批内失败语义）、ISSUE-4（D12 与实现不符）、
ISSUE-5（`storage.ErrCorrupt` 未返回）、ISSUE-21（`CompactBefore` 钳 boundary）、ISSUE-37（L0 API 缺口）。
顺序：① L3 文档评审 T-27（fx1 @ `37979fc`，**pass**；P2-1 快照兜底死循环 / P2-2 PreVote 同意条件反写 → 已在 `docs/L3.md` 订正）→ ② L3 实现 TDD 红→绿 → ③ 上述老 ISSUE 是否 L3 前清。

## 12. 变更记录

- 2026-12-30 v0–v13：初稿 → 自下而上分层 L0–L7；L0（codec+fileutil）、L1（storage/wal/snapshot/meta/memstore）、L2（wire+transport）依次完成；决策：v5 D12 不做 VFS、v8 首次瘦身（已完成层只留一行 + 新增 §7）、v9/D14 纳入 PreVote、v11 评审不入库（`reviews/` 只留 worker 分支，`issues/ISSUE-1..38`）、v12 L3 草案 `hold/l3-draft`、v13 §11.1 记 L3 待决清单
- 2026-12-31 v14：wire 协议版本号（T-25，合并 `e6b9e5f`）：batch 头 `uvarint version=1` + 每消息 `uvarint msgLen` 定界（同版本只许尾部追加字段）；hello 帧带版本，不符 `wire.ErrVersion` 拒连；`docs/L2.md` 同步
- 2026-12-31 v15：磁盘格式版本号（T-26，合并 `0dea511`）：`state` 与快照 meta 头 `uvarint FormatVersion=1` → `storage.ErrVersion`（快照 `List`/`Open` 上抛）；WAL 段头版本错 wrap `storage.ErrVersion`；`docs/L1.md` §3/§4/§5 同步
- 2026-12-31 v16–v20：§11.1 C1–C5/CR-1..5/P2-1..4 全部拍板；L3 修订稿落盘 `docs/L3.md`（`5c0f293`，`3756604` 订正 ReadIndex 入口与放行分支）；`docs/L2.md` §3.3 补 `Hint` 四种消息语义
- 2027-01-01 v22：T-27 评审（fx1 pass）→ `docs/L3.md` 修 2 个 P2（Hint 回退快照判定提到钳制前、PreVote 同意条件正写）+ 5 个 P3 + 补 C2「被移除节点不得加回」（`everRemoved` 进 `SnapshotMeta.Config` 编码）
- 2027-01-01 v23：**L3 完成并合入**（`2f6c460`）：`internal/raft` 10 生产文件 1855 行 + 3 测试文件；T-28 红→绿→评审 fail（2 P1：ReadIndex 非 voter ack 凑多数、无快照截断回滚失效；3 P2：PreVote Term 与文档矛盾、`stepPreVoteResp/stepVoteResp` 无 voter 校验、Skipf 放水）→ T-28P 补断言（3 存活变异 b/e/h 杀）→ T-28F 修（`8309e5f`）→ T-28R2 + T-28T2 双 pass（12/12 变异杀）；文档裁定落 `c3d17e9`（§3.1 voter 通条、§3.2 PreCandidate 只计 voter 与 Term 钉当前 term、§3.3 日志不匹配拒绝回显请求 term、§3.4 `j` 用新快照点 `idx`、§3.5 ack 只计 voter）；ISSUE-44（harness 挪 `rafttest` 子包，P3-1 推迟）立案；§3 删 L3 小节、§6 P3 ✅、§7 增 L3 行
- 2027-01-01 v21：**二次瘦身**：§11.1 的 14 条长表压成速查表（详版在 `docs/L3.md` §9）；§3 删已完成的 L2 小节、Effect 名单改指 `docs/L3.md` §1.3；§7 补 L2 一行；§6 标 P2 完成、剩余工期订正；§12 旧条目压缩；头条状态行订正 v11 → v21；派 T-27（fx1 审 `docs/L3.md`）
- 2027-01-01 v24：**T-30 补丁链合入**（`0b25f71`）：T-29 审计（`99622e4`）发现 ISSUE-46（已提交前缀可截断，high）/ ISSUE-47（Remove-self 窗口 self 票，medium）/ ISSUE-48（高 term RequestVote 重置计时，low，记账未派）→ T-30（红 `afb7511` → 绿 `d9faf3c`：Reject 形态守卫 `Hint=commitIndex` + `maybeCommitLeader`/`recordRead` self 票查 voters）→ T-30T 判 fail（m2「Hint→LastIndex」变异存活）→ T-30P `36f29c8` 补「未提交尾部」边界场景杀 m2 → T-30R pass（P3-1 混合序缺口、P3-3 非 voter 竞选、P3-2 Hint 回路备忘）→ T-30P2 `1d5ffec`（P3-3 `Tick` 加 `!voters[s.id]` 守卫 + P3-1 混合序回归钉，红 `ca4297a`）→ T-30R2 + T-30T2 双 pass @ `1d5ffec`（7/7 变异杀：m1/m1'/m2/m3/m4/m5/m6）→ 合入 `0b25f71`（24 契约测试 = 19 验收 + 5 补丁；生产 10 文件 1890 行）；`docs/L3.md` §3.3 补「已提交前缀不可截断」+ Hint 回路语义、§3.7 补 dying 窗口 self 不计票 / Propose 裁定 / 非 voter 不竞选 / 已提交配置不可截断；ISSUE-46/47 closed
- 2027-01-02 v25：**T-33 合入**（`3ceffb6`）：ISSUE-52 P3-b 清账——`mergePersists` 的「Commit 取第一个」从集成时序依赖变成合成输入硬断言（`TestEffectOrder/mergePersistsHardState`，不改顶层 22 名）；m1 变异下旧 22 名 21 PASS / 1 FAIL（唯一 FAIL 是新子测），还原 PASS，`ACC_EXIT=0`。
- 2027-01-02 v26：**issue 归档**：40 条 closed issue 移到 `issues/archive/`（加 `issues/archive/README.md` 索引）；`issues/` 顶层只留 12 条 open + `issues/README.md` 索引（严重程度 + 标题）；`docs/L1.md` 的 3 条路径引用改指 archive。编号不复用，代码注释里的 ISSUE-N 是历史编号。
- 2027-01-02 v27：**L4 v5 草案**（`docs/L4.md`，T-35 pass @ `e667e3a`，未实现）：针对「同步 `SaveSnapshot` 阻塞 loop」给出「可选 `AsyncSnapshotter` + 快照完成反馈」——`PrepareSnapshot(idx)` 在 loop 上冻结视图、`WriteTo(w, stop)` 写盘移到快照 goroutine（§3.11）；L3 新增 `State.SnapshotResult(idx, ok) []Effect`，`maybeSnapshot` 不再乐观推 `snapMeta`、不再同批出 `CompactBefore`，`snapPendingIdx` 抑重复，`stepInstallSnapshot` 清在途（§10）；`Reset`/`Stop` 经 `cancelPending` 先等回落再继续；`ErrSnapshotAborted` 丢弃重试、其它写错 fail-stop；G1 例外 + G14–G18、R4/R5、D-L4-14~20 经 T-35 判全部成立；未实现 SM 行为与 v4 一致。
- 2027-01-02 v28：**T-35 评审 pass + 回灌**（review `e667e3a`，doc 回灌即本条所在提交）：`docs/L4.md` v5 **定稿**（未实现）——回灌 P2-1 `internal/raft/testutil.go` exec 适配（§10 #7：TakeSnapshot 就地 `SnapshotResult(true)`+`CompactBefore`，既有两用例断言口径不变）、P2-2 `snapMeta` 使用处 6→8（补触发阈值、`membership` 截断基底改论据）、P2-3 `snapDataCache` 失效时机（`doReset`/`handleSnapDone` 显式清）；P3-1~6（`%w` 包装契约、丢弃分支计 `SnapshotsFailed`、`asyncDowngradedComplete` + Release 计数断言、不重触发角落 + L6 看门狗、计数口径 + G6/G17 口径、L3 新测顶层名口径）；D-L4-14~20 全成立；PLAN §12 v27/v26 时间序订正。
- 2027-01-02 v29：**L5 v2 草案 + 并行派 T-36（L5 v2 文档评审）/ T-37（L4 v5 实现）**：`docs/L5.md` v2（`d4009fa`+`265546e`）回灌 T-34 评审 P2×3（Session 两步法 `Next`/`Confirm`/`inflight`、`GetSession` 等 register apply、`ProposeSession` 重试同 sid）+ P3×6（§2.2 对外契约/未注册写=调用方错误、`encoding/binary`、§3.3 快照四句+EOF 校验+`Close` 转调、每 group 恰一 Reader/`ErrReaderExists`/`readyWait` 不撤销、心跳重发措辞+ctx 唯一性范围=单 group、§6 补 7 行用例、D-L5-8 sentinel error 划掉）+ 新增 §3.6 / D-L5-9 异步快照透传（`Machine` 总是实现 `AsyncSnapshotter`：inner 支持→真异步委托、否则 Prepare 内存序列化降级）；S9 = 可恢复等价（不假设任意 SM 序列化确定）；T-36（fx1 评审）/ T-37（fx2 实现，TDD + docs/L4.md v5 定稿 @ `bbe0a1f`）同波派发。
- 2027-01-02 v30：**L5 v3 定稿**（T-36 pass @ `fedd224`，回灌 P2×2 + P3×5）：`Confirm(sid)` 边界写死（仅 `sid==inflight` 生效、
  其余 no-op 幂等）；Reader 登记表生命周期（`NewReader`/`NewReaderWithSeed` 同登记、`Close`+pump err 退出注销、`r.err` 统一优先：
  `Close`→`ErrReaderClosed`）；§2.1 尾部多余仅 kind 2/3；§6 补 Confirm 负例/WithSeed 拒绝/死 group 注销/session 禁 `t.Parallel`/异步③ 排序
  SM；§7 旧 cid 迟到 register 残留无害；PLAN §12 时间序（v27→v28→v29→v30）与 §2 `ProposeSession` 返回口径（L6 定）；D-L5-9 判成立。

- 2027-01-02 v31：**L6 v2 定稿**（T-41 评审 fail @ `6c98fb7`，P1×2 + P2×4 + P3×5 回灌；D-L6-1~10 成立 + 新增 D-L6-11/12）：
  P1-1 transport 生命周期入文档（`NewHost` 内 `transport.New`+`tr.Start(h.onMsg)`，注入替身同样 Start，`Host.Addr()`，注入矛盾报错）；
  P1-2 Join 首启口径（新节点 `Members`=目标成员表含自己 + 全量 Nodes，PreVote 常开保证不涨 term/不当选；上游等待态记 ISSUE-53）；
  P2-1 投递 goroutine 不死锁论证更正、P2-2 重启 Members 必须与首启一致（initVoters 基底）、P2-3 NumGoroutine 短轮询收敛、
  P2-4 并发 API 子测；P3×5（NewSession 措辞/未知 To/不 close(ticks)/§3.4 引用/fileutil 白名单）；U-1~U-4 全部拍板；
  PLAN §2 `ProposeSession` 改 `error` + 增 `Addr()`、§3 L6「扫描数据目录」→「显式指名恢复」。
  **T-42 复审 pass @ `2a34a7d`**（P1×2/P2×4/P3×5 逐条核对到位；新 P3×3 措辞级 ← 已随手清：`Addr()` 注入备注、§3.5 旧句、§2.2 时态）。

- 2027-01-02 v32：**L4 v5 合入 main（`9cb8a30`）**——T-37 实现（`06cc6f4`，red `ff8a0e9`）+ T-44 测试补丁（`39f9eba`）。
  三签：T-38 评审 pass @ `5c30326`；T-39 签核 **fail** @ `3ade880`（m10 KeepOnly 无断言 / m13 `cancelWriter` 无测，13/15 杀）；
  T-44 补 `asyncSingleFlight` 的 `List()==1` 断言 + 新子测 `asyncStopIgnoringSM`（无视 stop 的 SM）；T-45 复签 **pass** @ `dc73de3`
  （m10/m13/m8/m15 4/4 杀、纯增量零弱化、22/22、`-race` 全绿）。`docs/L3.md` v5 回灌已落（`063da6c`：快照回执制 + I-snap-1~3）。
  L5 实现任务 T-43（`internal/session`，12 顶层名）已备好待派。

- 2027-01-02 v33：**L5 合入 main（`e8d62ca`）**——`internal/session` 667 生产 / 1500 测试行，12 顶层测试名。
  T-43 实现（red `9011152` → green `fa685d7` + `a5993ae` → 报告 `c95c76d`）；T-47 评审 **pass** @ `bb3b200`（P2×1 + P3×4）；
  T-48 签核 **fail** @ `d1a2f7f`（m11 缓冲 1、m17 无 leader StaleRead 存活，15/17 杀）；T-49 补丁 `d5a4cd2`
  （P2-1 读点泄漏补偿取消 + P3-1/2/3 + m11/m17 两条杀手子测）；T-50 复签 **pass** @ `3d68796`（13/13 杀）。
  新开 ISSUE-54（L4 `RequestReadIndex` 用 `context.Background()` 提交，忙 loop 下调用方 ctx 不可中断；L5 已绕行）。
  `docs/L5.md` 补 T-47 P3 注记（`71174d8`）。L6 实现任务 T-51 已备好待派。
- 2027-01-02 v34：**L7 设计 v2.1 定稿并入 main**（`docs/L7.md` 369 行）——T-46 v1 @ `08b5986`；T-54 评审 **fail** @ `363539c`（P1×2：memstore 复用在 g.Stop 关 log 后不可行、session→group 单向依赖使 group 包测试不能 import session；P2×4 + P3×5）；
  T-55 v2 @ `237405b` 全 11 条回灌；T-56 复审 **pass** @ `b487a29`（P3×3：崩溃点 ① 行映射方向相反等）；T-57 v2.1 @ `9b6ef14` 微修。D-L7-1~5 全部评审可拍、待 user 拍板。
  L6：T-51 实现 @ `dedcce9`（生产 621 行 + host_test 1128 行，8 顶层、4/4 变异杀）；T-52 评审 **pass** @ `1f48d2b`（P2×1：StartCluster‖Close 竞态留活 cluster；P3×7）；T-53 签核进行中。
- 2027-01-02 v35：**L6 合入 main（`3d53aa0`）**——根包 `skiff`：`config.go` 128 + `host.go` 281 + `cluster.go` 242 = **651 生产行**；`host_test.go` 1406 行，8 顶层测试名。
  T-51 实现 @ `dedcce9`（4/4 自证变异杀）；T-52 评审 **pass** @ `1f48d2b`（P2×1 + P3×7）；T-53 签核 **fail** @ `f6c45a7`（m6/m8/m9/m10 回归存活，全为测试缺口）；
  T-58 补丁 `022ab76`（4 杀手 + m3mid + onMsg 满队/无 leader StaleRead 子测 + P2-1 `startWG` 排空 + closeDone）；T-59 复签 **pass** @ `4c42ead`（10/10 杀）。
- 2027-01-02 v36：D-L7-1~5 **拍板（照稿）**——1 memstore 包装器+真盘 100 种子抽检；2 group 白盒+根包 host_model；3 ISSUE-51 规避+另设计；4 基准不进 CI；5 5 节点/双 group 各 1/10。L7 实现任务 T-60 已派（fx1）。
