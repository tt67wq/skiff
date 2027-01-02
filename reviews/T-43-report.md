# T-43 — L5 internal/session 实现报告（TDD red → green → report）

## 提交

| 阶段 | SHA | 说明 |
|---|---|---|
| red | `9011152` | 12 个钉死顶层测试 + 白盒 stub（能编译）；`go test ./internal/session -count=1` **RED_EXIT=1，12/12 FAIL**（1.098s，/tmp/t43-red.log） |
| green | `fa685d7` | 四生产文件实现；12 顶层全绿（NAMED_EXIT=0 PASS=12） |
| green 补 | `a5993ae` | **S5 修正**：`RequestReadIndex` 上游用 `context.Background` 提交（见「发现」#1），忙 loop 下调用方 deadline 会被无视——SyncRead 把提交与 caller ctx 赛跑；cancel 测试改为确定性 gated-Lookup 构造 |
| report | 本提交 | reviews/T-43-report.md |

## 改动文件与行数（对照 §0 预算）

| 文件 | 行数 | 预算 | 说明 |
|---|---:|---:|---|
| session.go | 108 | 90 | +18：信封解码错误分支逐 kind 展开 + 注释 |
| manager.go | 98 | 150 | 富余 |
| machine.go | 193 | 140 | +53：machineView 两档 WriteTo/Release + byteReader 适配（§3.3 EOF 探针需要 ByteReader+Reader 双接口）+ 注释 |
| read.go | 229 | 150 | +79：**发现 #1 的 ctx 赛跑**（~25 行）+ 终态错误三处复查（P2-2 统一口径）+ 注释 |
| 生产合计 | 628 | 520 | **+20.8%**，超 10%：主因 read.go 的 S5 修正与终态复查、machine.go 的双档 view；均为契约必需，无镀金 |
| basic_test.go | 285 | — | 信封/句柄/去重/快照/重试 5 个顶层 |
| read_test.go | 492 | — | 读路径 6 个顶层 + 异步透传 |
| harness_test.go | 387 | — | 排序序列化 testSM、mem 3 节点 harness、fixedSM/shortSM/pauseSM、有界 driveUntil |
| 测试合计 | 1164 | 500~700 | **超预算**：12 顶层 × 平均 3 子测 + 确定性 park 构造（pauseSM/entered 信号）+ 三种特殊 SM；无重复断言，每个子测钉一条契约 |

## 需求 → 实现映射（docs/L5.md v3 @4a3d820）

| 契约 | 位置 |
|---|---|
| §1 Session 两步法（Next 不推进/Confirm 只认 inflight） | session.go:28/37 |
| §2.1 信封 kind 0-3、kind 0/1 透传无前缀、kind 2/3 尾多余拒 | session.go:53-107（decodeEnvelope:77） |
| §2.1 空 Data/非法 kind/uvarint 截断 → error；空 payload session 合法 | session.go:78-105 |
| §2.2 C1 重试同号（inflight 复用） | session.go:29-33 |
| §3.1 分派（plain/session/register/unregister；cid/sid==0 拒） | machine.go:29-56 |
| §3.2 去重 `sid <= respondedTo` 短路、未注册 nil、注册幂等 | manager.go:31-43（:33 短路）、:19 register |
| §3.3 blob `[uvarint version=1][uvarint count]{cid,respondedTo}` 升序 | manager.go:47-63 |
| §3.3 前缀合流 `[uvarint len][blob][inner]` + EOF 探针 | machine.go:72-109（probe :101-102，errTrailingSnapshot read.go:18） |
| §3.3 Load 版本!=1 报错、截断报错、尾多余报错 | manager.go:65-97 |
| §3.4 pump 常驻单飞、缓冲 1、迟到丢弃 | read.go:79-107 |
| §3.4 nextID splitmix64 跳 0 | read.go:111-125 |
| §3.4 超时 CancelReadIndex + 双删 pending | read.go:165/187-191 |
| §3.4 登记表两构造器同拒 ErrReaderExists；Close+pump err 双注销 | read.go:24-27/54-69/71-75/93/227 |
| §3.4 终态错误统一口径（ErrReaderClosed 优先/Stop→ErrStopped/fail→failed） | read.go:216-229（closed 先置 err）+ pump :84-86 |
| §3.6 两档 Prepare（真异步逐方法转发/降级 loop 内存序列化） | machine.go:114-135 |
| §3.6 WriteTo 先 prefix 后 inner、不读活表、降级分块查 stop | machine.go:143-166 |
| §3.6 Release 恰一次（真异步转调/降级清引用） | machine.go:170-178 |
| §3.6 错误原样透传（%w 链不吞不改） | machine.go:120/148（无包装） |
| S8 生产零时钟 | grep 空（验收段） |
| 编译期断言 5+3 | machine.go:19-20 |

## S1–S9 → 断言子测

| # | 子测 |
|---|---|
| S1 | TestMachineDedup/sameTwice（calls==1）；TestMachineSnapshot/roundTrip（恢复后重提 calls==0）；TestSessionRetryEndToEnd（端到端 calls==1） |
| S2 | TestMachineDedup/unregistered（未注册+unregister 后 inner 不调） |
| S3 | TestMachineDedup/nonContiguous（跳号 apply、低号永久 dup） |
| S4 | TestSyncReadSingleNode（写后读最新 v1→v2）；TestSyncReadCancelAndLateReady（超时 v==nil） |
| S5 | TestSyncReadCancelAndLateReady（DeadlineExceeded + pending 双删 np==0 + 迟到 Ready 后第三读干净） |
| S6 | TestStaleRead（无 tick 立即返回本地值） |
| S7 | TestMachineSnapshot/roundTrip+versionConflict+trailingExtra（fixedSM 尾字节 + shortSM 探针两路） |
| S8 | 验收 grep 空 |
| S9 | TestAsyncSnapshotPassthrough 四子测（trueAsyncDelegate 含 goroutine 归属断言 + 字节==同步；downgraded；stopAborts；closeForwards） |

## 12 顶层 × 子测清单

1. **TestEnvelopeRoundTrip**：fourKinds（4 kind 往返逐字段）、badEnvelopes（7 负例 + 空 payload 合法 + kind0 透传含 0xff 字节）
2. **TestSessionHandle**：nextReentrant（重入同号不推进）、confirmAdvances、confirmNegatives（sid+1/0/重复全 no-op）
3. **TestMachineDedup**：sameTwice、nonContiguous、differentClients、unregistered、plainAndIdempotentRegister、badEnvelopeFails（cid0/sid0/非法 kind）
4. **TestMachineSnapshot**：roundTrip（表+状态还原+新 sid 可写）、versionConflict（version=2 拒）、trailingExtra（fixedSM 尾字节拒 + shortSM 留尾探针拒）
5. **TestSyncReadSingleNode**：写后读 v1、再写读 v2（DoD③）
6. **TestSyncReadFollower**：3 节点 mem，follower SyncRead 经 L3 转发读到 leader 写入值
7. **TestSyncReadCancelAndLateReady**：gated-Lookup park loop → 读#2 ctx 50ms 超时（DeadlineExceeded、v==nil、np==0）→ 放闸 → 迟到 Ready 丢弃 → 读#3 干净
8. **TestReaderLifecycle**：二次 NewReader/WithSeed 拒、Close 幂等、Close 后两读 ErrReaderClosed、重建允许、group Stop 后 pump 注销表项（白盒 readers.m）
9. **TestAsyncSnapshotPassthrough**：trueAsyncDelegate（Prepare/Release 在调用 goroutine、WriteTo 不在——runtime.Stack gid 断言；counts 1/1/1；字节==同步；恢复去重）、downgraded（字节==同步+恢复）、stopAborts（errors.Is）、closeForwards
10. **TestStaleRead**：无 tick 立即本地读（S6）
11. **TestConcurrentReadsAndWrites**：6 goroutine × 8 轮 ProposeAndWait+SyncRead+StaleRead，终值逐 key 断言，-race 干净
12. **TestSessionRetryEndToEnd**：register→Propose 落盘（模拟超时）→同句柄 Next 同号→ProposeAndWait 重试 (nil,nil)→calls==1→Confirm 推进

## 验收命令输出

```
gofmt -l internal/session                      → 空
go vet ./internal/session                      → exit 0
grep -nE 'time\.(Now|Since|Tick|NewTicker|Sleep)' internal/session/*.go | grep -v _test.go → 空
12 名 -v -count=1                              → NAMED_EXIT=0，'^--- PASS' 计数 = 12
go test ./internal/session -count=1            → G7_EXIT=0（ok 1.514s）
go test ./... -race -count=1                   → RACE2_EXIT=0（13 包全 ok；session 3.521s、group 117.5s、wal 18.6s）
```

红阶段：RED_EXIT=1，12/12 顶层 FAIL（stub 期）。t.Parallel/t.Skip grep 空；测试无真实秒 sleep（harness 等待全部有界 tick 循环；仅 tickSure 50ms 兜底 timer 与测试 ctx deadline 属测试文件，S8 只约束生产）。

## 变异自证（/tmp/t43-mut{,2,3}，工作树零污染）

| # | 变异 | 结果 |
|---|---|---|
| m1 | manager.go 去掉 `sid <= respondedTo` 短路 | **杀**：TestMachineDedup/sameTwice FAIL（calls==2）+ TestMachineSnapshot + TestSessionRetryEndToEnd 连带杀 |
| m2 | read.go 超时分支删 `delete(pending)`（保留 CancelReadIndex） | **杀**：TestSyncReadCancelAndLateReady `pending not cleaned after timeout: 1 (double-delete path)`（read_test.go:175；M2H_EXIT=1。注：Fatalf 后 defer g.Stop() 等忙 loop 致 90s 超时 panic，击杀断言在 panic 前已触发，栈帧实证） |
| m3 | machineView.Release 真异步档调两次 innerView.Release | **杀**：TestAsyncSnapshotPassthrough/trueAsyncDelegate FAIL（releases==2，S9 恰一次） |

m2 构造过程如实记录：最初「删 CancelReadIndex」变异**不可杀**——取消与否在该场景不可观测（迟到 Ready 两路都被 pump 丢弃）；改为契约点名的另一可选变异「删双删」后稳定击杀。这也说明 CancelReadIndex 本身的价值在 L3 侧（停心跳重发），L5 黑盒不可观测，属 L3 测试面。

## 发现（文档 vs 代码，未改上游）

1. **`group.RequestReadIndex` 用 `context.Background` 提交**（request.go:152→group.go:406 submit）：忙 loop（如 SM.Lookup 阻塞）下该调用**阻塞到 loop 回复**，调用方 ctx 无法中断。docs/L5.md §3.4 伪码直接顺序调用它，照抄会让 S5「ctx 到期返回 ctx.Err()」在忙 loop 场景失效（实测：park loop 后 SyncRead 卡死 >2s）。**L5 侧修法**（已实现，read.go:150-176）：提交放 goroutine 与 caller ctx 赛跑，超时照样 CancelReadIndex+双删。建议 conductor 开 issue：L4 `RequestReadIndex` 增加 ctx 参数或改非阻塞提交（fire-and-forget 如 CancelReadIndex），L5 可随之简化。
2. **§3.4 伪码 `ch <- rr`（ReadReady 值）与「pump err 唤醒全部等待者」未给机制**：实现用 `chan uint64`（只传 Index）+ err 路径 `close(ch)` 唤醒、等待者复查 r.err——语义等价，文档可补一句实现建议（P3）。
3. **docs §3.3「RecoverFromSnapshot 恰读到 EOF」对 inner 的要求**：group recover 路径把剩余流直接给 SM（L4 recover.go），inner 若 ReadAll 则尾字节被 inner 吞掉、Machine 探针看不到。测试用 fixedSM（定长 blob）验证探针路径 + shortSM 验证留尾路径两路都拒；文档可注明「inner 须恰好消费自身字节」（P3，与 T-36 P3-2 呼应）。

## 已知风险 / 遗留

- SyncRead 每次读起一个短命 goroutine 提交 RequestReadIndex（发现 #1 的代价）；L4 修掉 Background 提交后应移除。
- m2 变异击杀依赖白盒 pending 断言；CancelReadIndex 调用本身黑盒不可观测（见变异段）。
- 超预算：生产 +20.8%、测试 +66%（理由见行数表；无占位、无弱化断言、无 TODO 遗留）。

## 没做的

- 未动 internal/group/raft/docs/PLAN（发现 #1 只记录不修）。
- 未做 L6 接线（§7 属 T-40+）。
- 未跑 -race ×N 稳定性循环（合同只要求全仓 -race 一遍，RACE2_EXIT=0；cancel 子测单独 -count=3 复跑过）。
- 未 push、未合 main。

