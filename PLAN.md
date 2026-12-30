# skiff — 一个最小可用的多 group Raft 共识库

> 状态：草案 v0 · 2026-12-30 · 待确认项见 §9

## 0. 一句话

skiff 用 Go 重写 dragonboat 的**最小功能集合**：进程内多 Raft group、
选举、日志复制、快照、成员变更、session 幂等、线性读、重启恢复。
不追求兼容 dragonboat 的 API 与磁盘格式，也不追求吞吐极限。

## 1. 目标与非目标

### 目标

- 3/5 节点集群，容忍少数派故障，**不丢已提交的数据**
- 一个进程（Host）跑多个 Raft group，各自独立选举与复制
- 写：Propose / SyncPropose（带 session 幂等去重）
- 读：ReadIndex 线性读、SyncRead（等 apply 完成）、StaleRead
- 快照：定期快照 + 日志压缩；重启从快照 + 日志恢复
- 成员变更：单次一个的 AddNode / RemoveNode
- 依赖尽量少：**标准库 + 无第三方**（首版）

### 非目标（明确不做）

| 砍掉 | 理由 |
|---|---|
| gossip / memberlist | 地址由配置静态给出；同时去掉一条重依赖 |
| witness / observer 节点 | 只做 voter |
| protobuf 生成代码 | 手写 varint 编码，消息种类 ~15 种 |
| 压缩（snappy） | 日志与快照不压缩 |
| metrics / 限流 / 事件监听 | 首版不做可观测性 |
| 并发状态机 / 磁盘状态机 | 只保留内存版 `StateMachine` 接口 |
| snapshot streaming / chunk | 快照走普通分片消息 |
| Quiesce / leadership transfer / TLS | 后续按需加 |
| 兼容 dragonboat 的 pebble logdb 格式与 Go API | 明确不需要 |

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

配置只需要：`NodeID / ClusterID / DataDir / ListenAddr / Members / ElectionRTT / HeartbeatRTT /
SnapshotEntries / CompactionOverhead`。

## 3. 架构

```
skiff/
  host.go           对外门面：group 注册表、请求路由
  cluster.go        单个 group 的驱动循环（tick / step / apply / snapshot）
  config.go         配置与校验
  session.go        session 幂等
  statemachine.go   用户接口
  internal/
    raft/           共识核心：纯状态机，不碰 IO
      raft.go       step(state, msg) -> effects
      log.go        日志条目内存视图
      tracker.go    进度跟踪 + 多数派
      readindex.go
    wal/            分段预写日志（自写，零依赖）
    snapshot/       快照文件读写
    transport/      TCP，定长帧 + 批量消息
    wire/           消息编解码（手写 varint）
    rsm/            状态机管理、快照触发、apply 循环
```

三条铁律：

1. **raft 核心是纯函数**：输入消息与本地事件，输出待发消息与待持久化条目。
   单 group 单 goroutine 驱动，便于确定性测试。
2. **时钟由外部驱动**：`tick` 由 `time.Ticker` 触发，测试里手动推进。
3. **持久化先于应答**：日志与 vote 必须先 fsync 再回包或发消息。

## 4. 关键设计决策

| # | 决策 | 取值 | 理由 |
|---|---|---|---|
| D1 | 语言 / 版本 | Go 1.24 | 与现有部署环境一致 |
| D2 | 日志存储 | 自写分段 WAL，不引 pebble | 零依赖；数据量级不需要 LSM |
| D3 | 编码 | 手写 varint + tag | 去掉 6k 行生成代码 |
| D4 | 并发模型 | 每 group 单 goroutine + channel | 简单、无锁；性能后置 |
| D5 | 成员变更 | 一次一个节点，串行生效 | 不做 joint consensus，但保证单步安全 |
| D6 | 提交规则 | 只提交当前 term 的条目 | Raft 论文 §5.4.2，经典坑 |
| D7 | 读 | ReadIndex + 心跳确认多数派 | 不依赖时钟 |
| D8 | 快照 | 全量写到临时文件再原子改名 | 无分片、无压缩 |
| D9 | fsync | 每批 commit 前 fsync 一次 | 真正确认语义 |
| D10 | 传输 | TCP，长度前缀帧，消息打包 | 首版不做 TLS |

## 5. 磁盘布局

```
<data-dir>/
  wal/<clusterID>/<nodeID>/000001.seg          # 分段日志（约 64 MiB 一段）
  wal/<clusterID>/<nodeID>/state.json          # 任期/投票/commitIndex（原子替换）
  snapshot/<clusterID>/<nodeID>/<index>.snap   # 快照数据
  snapshot/<clusterID>/<nodeID>/<index>.meta   # 快照元数据（index/term/成员）
```

恢复顺序：读快照 → 装载状态机 → 依序 replay 快照之后的日志 → 恢复 commitIndex。

## 6. 里程碑

| 里程碑 | 内容 | 验收 | 估时 |
|---|---|---|---|
| M0 | 骨架、wire 编解码、分段 WAL、配置 | 编解码 + WAL 单测通过 | 1 周 |
| M1 | 单节点：选举、追加、提交、apply | 单节点写读闭环 | 1 周 |
| M2 | 多节点：TCP 传输、选举、复制、心跳 | 3 节点正常读写，杀 1 个仍可用 | 1.5 周 |
| M3 | 快照 + 压缩 + 重启恢复 | 写 N 条后重启，状态一致 | 1.5 周 |
| M4 | Session 幂等 + ReadIndex / SyncRead | 重复提交只生效一次；读不返回旧值 | 1 周 |
| M5 | 成员变更 + 多 group 并发 | 增删节点后集群正常；2 个 group 互不影响 | 1.5 周 |
| M6 | 加固：模型测试 + 故障注入 + 文档 | 见 §7 全部通过 | 2 周 |

合计约 9 周（单人）。

## 7. 测试策略（真正的验收）

1. **单测**：raft 核心的所有状态迁移（确定性输入输出）
2. **集群集成**：3 节点 / 5 节点，同步读写
3. **故障注入**：随机杀 leader、随机重启、随机丢包与延迟
4. **模型测试**：随机事件序列 + 随机分区，结束后比对所有节点状态机
5. **不变量检查**（每条都断言）：
   - 已提交的日志不丢
   - 同一 index 上不出现两个不同 term 的条目
   - 任意时刻最多一个 leader（同 term）
   - apply 顺序单调、无空洞
6. **重启一致性**：任意时间点重启，恢复后与快照状态一致

通过标准：上述测试跑 1000 轮随机种子全部通过。

## 8. 风险

| 风险 | 影响 | 应对 |
|---|---|---|
| Raft 细节写错（提交规则、日志匹配） | 丢数据且难察觉 | 严格照论文 §5.4；模型测试兜底 |
| 快照与日志边界不一致 | 重启后状态错 | 快照点单点写入 + 原子改名 + 单测覆盖 |
| 成员变更与选举并发 | 双 leader | 单步变更 + 变更期间禁选（Raft 论文 §4.2 思路） |
| 性能太差 | 不可用 | 首版不优化；M6 后按需做批量/流水线 |
| scope 蔓延 | 写不完 | 非目标表当合同，新增需明确同意 |

## 9. 待确认

- [ ] 语言确认：Go 1.24（假设）
- [ ] 是否需要被现有业务直接替换（若需要，API 需对齐 dragonboat）
- [ ] 数据规模：单 group 日志量级、快照大小（决定 WAL 分段与快照方式）
- [ ] 是否需要 TLS / 多数据中心（决定传输层复杂度）
- [ ] 仓库可见性：GitHub 私有，之后可改

## 10. 变更记录

- 2026-12-30 初稿（基于对 dragonboat v3.3.5 内部 fork 的考察）
