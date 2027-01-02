# T-51 — L6 宿主层实现报告（根包 skiff，TDD red → green → report）

## 提交（base a92f558）

| 阶段 | SHA | 说明 |
|---|---|---|
| red | `45dd05f` | 8 个钉死顶层测试 + stub（能编译）；`go test . -count=1` **T51RED_EXIT=1，8/8 FAIL** |
| green | `e7bf562` | config/host/cluster 三生产文件；8 顶层全绿 |
| 测试加固 | `dc1e036` | stopOrderReaderClosed 子测（杀停止顺序反）+ 失败 ProposeSession 不推进句柄（杀无条件 Confirm） |
| report | 本提交 | reviews/T-51-report.md |

## 改动文件与行数（对照 §0 预算）

| 文件 | 行数 | 预算 | 说明 |
|---|---:|---:|---|
| config.go | 128 | 120 | +8：校验注释 |
| host.go | 256 | 240 | +16：Close 竞态回滚分支 + lookup/Leader 注释 |
| cluster.go | 237 | 240 | 达标 |
| 生产合计 | 621 | 600 | **+3.5%**，10% 内 |
| host_test.go | 1128 | ~700 | **+61%**：8 顶层 × 平均 4 子测 + 真 TCP 子测 + primeElection harness + 确定性 park 构造（gated kvSM）+ 并发/泄漏循环；无重复断言 |

## 需求 → 实现映射（docs/L6.md v2）

| 契约 | 位置 |
|---|---|
| §1 别名 Result/Session/StateMachine | config.go:15-22 |
| §1 NewHost 校验 1-4（Dir/Ticks/注入矛盾/ListenAddr） | config.go:57-73 + host.go:48-56 |
| §1 步骤 5 tr.Start(h.onMsg)（注入同样 Start；失败自建先 Stop） | host.go:69-76 |
| §1 步骤 6 扇出 goroutine | host.go:78-79/131-160 |
| §2.1 Propose=EncodePlain→ProposeAndWait | cluster.go:136-142 |
| §2.1.1 ProposeSession 伪码逐字（nil/mismatch 显式 error；成功才 Confirm） | cluster.go:147-167 |
| §2.1 SyncRead/StaleRead（Background，D-L6-7） | cluster.go:170-184 |
| §2.1.1 GetSession（rand 非零重取一次→等 register apply→才 NewSession） | host.go:230-262 |
| §2.3 AddNode 地址先写→提案→AwaitApplied→失败回滚 | cluster.go:187-215 |
| §2.3 RemoveNode 不预删、apply 后删 | cluster.go:218-237 |
| §3.1 一 cid 一节点、重复 ErrClusterExists、nid 校验 | cluster.go:40-44/113-116 |
| §3.2 addrFunc 查注册表、未知 peer error | host.go:96-106 |
| §3.2 onMsg 防御分组+满丢计数+绝不阻塞 | host.go:108-129 |
| §3.2 投递 goroutine range deliverCh | cluster.go:93-100 |
| §3.3 StartCluster 校验→New→Start→NewReader→注册后起投递；失败逆序回收 | cluster.go:32-102 |
| §3.3 Join 口径（Members 含自己+全量 Nodes）godoc | cluster.go:27-31 |
| §3.4 扇出快照列表+缓冲 1 select-default+droppedTicks；不 close(c.ticks) | host.go:147-159 |
| §3.4 唯一 time.NewTicker | host.go:138 |
| §3.5 StopCluster 顺序：摘表→关 deliverCh 等退→r.Close→g.Stop | cluster.go:105-133 |
| §3.5 Close 幂等/串行停首错继续/tr.Stop/扇出退/WaitGroup | host.go:201-228 |
| §3.5 Close 后全 API ErrHostClosed、Leader (0,false) | host.go:169-199 + 各 lookup |
| ErrNotLeader 原样透出（group.ErrNotLeader 结构体，errors.As） | 不包装（cluster.go 转调直返） |

## H1–H7 → 断言子测

| # | 子测 |
|---|---|
| H1 | TestHostNoGoroutineLeak（×10 起停+失败注入，NumGoroutine 短轮询 ≤2s/20ms 收敛基线+2） |
| H2 | TestHostLifecycle/startStopRestart（重复 Start → ErrClusterExists） |
| H3 | TestHostMultiGroupIsolation（A 的 Lookup park 住 loop，B 写读照常） |
| H4 | TestHostProposeAndRead/roundTrip（kvSM.seen 逐条无信封前缀） |
| H5 | TestHostLifecycle/failedStartNoResidue（nil SM 失败后注册表空+后续 Start 可用）；TestHostNoGoroutineLeak 失败注入轮 |
| H6 | TestHostMultiGroupIsolation（停 A/Close A 后 B 写读+选主不受扰） |
| H7 | TestHostRestartRecovery/singleNode（applied 不回退、状态+去重表延续、重启后写读）+ threeHostKillOne（StopCluster 杀 1→2/3 继续写→同 Host 重开追平） |

## 8 顶层 × 子测清单

1. **TestHostLifecycle**：newHostValidation（5 负例）、stopOrderReaderClosed（park 读在 Stop 时拿 ErrReaderClosed）、startStopRestart（重复/nid 不符/重开恢复）、closeIdempotentAndAPIs（10 个 API 逐个 ErrHostClosed）、failedStartNoResidue、realTCP（2 Host :0+Addr 回填、真 Ticker 选主、写读往返）、concurrentAPIsAndClose（4 goroutine × 20 轮 + 并发 Close，-race 干净）
2. **TestHostMultiGroupIsolation**：双 cluster 并行选主复制、A Lookup park、B 独立写、停 A 后 B 不受扰、Close A 后 B 仍 leader
3. **TestHostProposeAndRead**：roundTrip（Propose/SyncRead/StaleRead + H4）、notLeader（errors.As 取 LeaderID≠0）
4. **TestHostSessionIdempotence**：GetSession 形状、首写 Confirm 推进、同 sid 重试 dedup（calls==1）、失败写不推进句柄、nil/跨 cluster 拒、GetSession 死 ctx
5. **TestHostRestartRecovery**：singleNode（5 写+session 写→Close→同 Dir 重开：applied/状态/去重表延续+新写读）、threeHostKillOne（杀 follower→2/3 写→重开追平）
6. **TestHostMembership**：AddNode 第 4 节点（Join 口径）追平+SyncRead、pending 期间第二变更（ErrRejected 显式）、重复 Add ErrRejected、RemoveNode 后原集群仍可写
7. **TestHostLeaderAndUnknown**：Start 前/选举前/选出/未知 cid/Close 后 Leader；8 个 API 未知 cid 逐个 ErrUnknownCluster
8. **TestHostNoGoroutineLeak**：×10 起停（含失败注入）+Close，短轮询收敛

## 验收命令输出（最终树 dc1e036）

```
gofmt -l .                                                  → 空
go vet ./...                                                → exit 0
grep -nE 'time\.(Now|Since|Sleep|After|Tick|NewTimer)' config.go host.go cluster.go → 仅 host.go:134 `var ticker *time.Ticker`（类型声明，允许；NewTicker 在 :138 唯一一处）
grep -rn 't\.Parallel\|t\.Skip' *_test.go                   → 空
8 名 -v -count=1                                            → NAMED_EXIT=0，'^--- PASS' = 8
go test . -count=1                                          → exit 0（ok 2.809s）
go test . -count=3                                          → C3B_EXIT=0
go test ./... -race -count=1                                → RACE2_EXIT=0（14 包全 ok，根包 6.637s）
```

## 变异自证（/tmp/t51-mut{,2,3,4}，工作树零污染）

| # | 变异 | 结果 |
|---|---|---|
| m1 | stopCluster 先 g.Stop 再 r.Close | **杀**：TestHostLifecycle/stopOrderReaderClosed `parked read at Stop: group: stopped want ErrReaderClosed` |
| m2 | 扇出改阻塞投递（去 default） | **杀**：TestHostMultiGroupIsolation 挂死（A park 时扇出卡在 c.ticks<-，B 无拍；45s 超时 panic，栈帧 host.go:218 tickLoop 实证）|
| m3 | StartCluster 先登记再校验（不回滚） | **杀**：TestHostLifecycle/failedStartNoResidue `failed Start left registry entry (H5): 1`（M3_EXIT=1）|
| m4 | ProposeSession 无条件 Confirm | **杀**：TestHostSessionIdempotence 失败写子测（dead ctx 后 SeriesID 被推进）|

m1/m4 初版变异存活（现有测试测不到）→ 按 TDD 补两条子测后稳定击杀，过程如实记录。

## 发现（文档 vs 代码，未改上游）

1. **mem.Node 路由键 = (clusterID, nodeID)**：一个 Host 多 cluster 时注入单个 mem.Node 只能服务一个 cid（L2 mem 无共享监听语义）。测试用「每 group 一个 mem.Node」；真 TCP 路径（realTCP 子测）覆盖共享 transport 集成。docs §6「注入 mem.Network 的 mem.Node」未写明此限制——建议补一句（P3）。
2. **mem.Node Start 后 Stop 不可重 Start**（transport.ErrStopped）：threeHostKillOne 的「杀 1 重开」用同 Host StopCluster→StartCluster（transport 保持），不能 NewHost 复用旧 node。docs §3.5「重新 StartCluster」口径与此一致，无冲突；记录测试构造约束。
3. **waitLeader 必须用 primeElection 形状**（prime 最后一个节点使其 lease 过期→grant 他人 PreVote，drive 其余节点）：对称喂拍三节点全 PreCandidate 活锁（T-32R 已知 ISSUE-47 形状）；最初「只 tick host0」构造也被否——host0 的 PreVote 需要**对端** lease 过期才获 grant。已照 internal/group harness 逐字复刻，-count=3 稳定。
4. **kvSM 计数口径**：register 信封由 Machine 消化不进 inner.Update；kvSM.calls 只数 payload 写（'=' 切分成功），否则 dedup 断言口径错。

## 已知风险 / 遗留

- 测试超预算 +61%（理由见行数表；8 顶层覆盖矩阵 + 真 TCP + 确定性 park 构造，无占位/弱化）。
- stopOrderReaderClosed 用 50ms sleep 编排 Stop 与 gate 释放的先后（测试文件允许；Stop 的 r.Close 在 g.Stop 之前是同步序，sleep 只为让 Stop 进入 g.Stop 等待段）。
- m2 击杀表现为挂死超时（阻塞扇出的本质症状），栈帧实证卡在 tickLoop。

## 没做的

- 未动 internal/*、docs、PLAN（发现只记录）。
- 未做 metrics/leadership transfer/gossip（§5 明确不做）。
- 未 push、未合 main。
- 地址表回滚的「提案失败」负例用重复 Add（ErrRejected）覆盖；ctx 超时回滚路径与提案失败共用同一代码段（cluster.go:203-212），未单独造超时用例（需 park loop + 短 ctx，构造成本高，代码路径同一）。

