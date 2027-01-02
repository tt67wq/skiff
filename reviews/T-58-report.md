# T-58 — L6 补丁报告：T-53 四条存活变异杀手 + m3 中间形状 + T-52 P2-1 竞态修复

base dedcce9（T-51 报告树）。改动仅 host_test.go / host.go / cluster.go + 本报告。供 T-59 复签的逐处落点如下。

## 提交

| 阶段 | SHA | 内容 |
|---|---|---|
| red（回归钉） | c01e825 | 4 杀手子测 + m3 build 失败注入 + StartCloseRace stress；clean 实现全绿（这些是「实现无缺陷、缺断言」型缺口，红=变异红，见下） |
| green（B 修复） | 328c07f | startWG 排空 + closeDone 并发 Close 等待 + P3-2/P3-4/P3-6 |
| 加固 1 | 27fc2f1 | StaleReadNoLeader 300ms watchdog（m10 快杀不挂全场） |
| 加固 2 | c67500a | StartCloseRace 确定性门控（gatedSM park RecoverFromSnapshot）+ 无排空变异实证 |

红绿口径如实说明：A 部分是测试侧补断言（T-53 已证实现正确），clean 树上子测先全绿作回归钉，「红」由变异副本提供（下表逐条 FAIL 实证）；B 部分是实现缺陷，无排空变异 mP21 在新子测下 FAIL（窗口实证），修复后绿——等价于红绿。

## A. 四条存活变异 → 落点与击杀实证（/tmp/t58-mut 独立副本，git archive HEAD）

| m | 变异（照 T-53 §2 diff） | 新断言落点（最终树行号） | 结果 |
|---|---|---|---|
| m6 | AddNode 删回滚块（含 existed/old 死变量清理使其可编译） | TestHostMembership：dup-add 改 **"WRONG"** 地址重试 → 白盒 `c.nodes[4]=="n4"`（host_test.go:1099-1105） | **杀** m6B_EXIT=1，`rejected AddNode left address "WRONG", want rollback to n4` |
| m8 | onMsg 去 select-default（阻塞发 deliverCh） | 新子测 TestHostMultiGroupIsolation/**OnMsgFullQueue**：单 host park 在 gated kvSM.Lookup + **停喂拍** → deliver goroutine 卡 g.Deliver → 白盒灌 500 批 onMsg，2s watchdog 断言限时返回；再断言 Leader() 2s 内响应（h.mu 未被挟持）；顺带 P3-2：droppedFull[1]>0、droppedUnknown>0 | **杀** m8_EXIT=1，`onMsg blocked on full deliverCh (H3/m8)`（host_test.go:1221） |
| m9 | RemoveNode 提案前删地址、apply 后不删 | TestHostMembership：**follower** 上 RemoveNode（not-leader 失败）→ 白盒查该 nid 地址仍在。注：探针原案查 nid=4，但 AddNode 只写提案方地址表，follower 表里本无 4——改用 follower 表里**实存**的 peer nid（2 或 3），否则断言空转 | **杀** m9_EXIT=1，`failed RemoveNode deleted address entry before apply`（host_test.go:1127） |
| m10 | StaleRead 改调 SyncRead | 新子测 TestHostMultiGroupIsolation/**StaleReadNoLeader**：3 host 写 nl=old → driveUntil follower **SM 实持值**（按 Applied 比对不充分：register 条目也占 index，实测 follower SM 可能仍空——用 `fol.sm.get("nl")=="old"` 收敛）→ Close leader → StaleRead 在 goroutine 里跑，**300ms watchdog**：限时返回 (old,nil) | **杀** m10B_EXIT=1，`did not return within 300ms — not local-immediate`（host_test.go:1292）。首版无 watchdog 时 m10 挂满 100s timeout（栈 subtestStaleReadNoLeader），加固后 0.74s 快杀 |
| m3 中间形状 | validate 后、group.New **前**登记（build 失败不回滚） | failedStartNoResidue 补 **build 失败注入**：在 cluster dir 位置放一个普通文件 → group.New/Start 必失败（MkdirAll 撞文件）→ 白盒 len(clusters)==0（host_test.go:516-520） | **杀** m3mid_EXIT=1：Fatalf `build-failed Start left registry entry (H5/m3)`（host_test.go:520 栈实证）先于后续 Close 挂死（残留假 cluster 无 deliverDone，stopCluster 永等——挂死是击杀的次生现象，如实记） |

## B. T-52 P2-1 修复（实现改动，选 startWG 方案）

**选型理由**：startMu 全程互斥会把 group.New/Start（含盘 IO/恢复）串行化进 Close 的临界区，放大 Close 延迟且 Start 间互相排队；startWG 只在「置 closed 后」等计数归零，Start 之间照常并行，改动最小。

diff 摘要：
- host.go：Host 增 `startWG sync.WaitGroup` + `closeDone chan struct{}` + `firstErr error`；NewHost 初始化 closeDone。
- cluster.go StartCluster：首段 h.mu 检查通过后 `h.startWG.Add(1)`（仍在锁内，与置 closed 互斥——**Add 与 closed 检查同一临界区**是关窗关键），unlock 后 `defer h.startWG.Done()`。
- host.go Close：置 closed 放锁 → **h.startWG.Wait()** → 再锁内快照清表 → 停 clusters/tr/tick → 记 firstErr → close(closeDone)。并发第二 Close：`<-h.closeDone` 等首调完成后返回同一 firstErr（窄口一并修：所有调用者都拿到「返回⇒资源已回收」保证，godoc 写明）。

**为什么关掉了窗口**：A 的 Add(1) 与 closed 检查在同一 h.mu 临界区——若 Close 先置 closed，A 根本 Add 不进去（首查即拒）；若 A 先 Add，Close 的 startWG.Wait 必等 A 的注册段跑完（A 注册前复查 closed==true → 回滚 r.Close+g.Stop → ErrHostClosed）。不存在「Close 快照后 A 才注册」的交错。**无新死锁**：StartCluster 不反向等 Close（注册段只拿 h.mu 短临界区；回滚的 g.Stop 由 L4 自收尾）；Close 等 startWG 时不持 h.mu。

**测试** TestHostLifecycle/**StartCloseRace**（host_test.go:1315-1400）：
1. **确定性门控**：seed 跑（SnapshotCount=4/CatchUp=1，3 笔写触发快照落盘）→ StopCluster（保 Host+transport，mem.Node 不可重注册）→ 重启 Start 用 gatedSM 在 **RecoverFromSnapshot** park（group.Start 恢复路径必进）→ 并发 Close → 断言 **50ms 内 Close 不得返回**（窗口开着就 FAIL）→ 放行 gate → Start 必返 ErrHostClosed → Close 返回后白盒 len(clusters)==0。
2. 30 轮无门控 stress（Gosched 交错）：每轮 Close 返回后表空 + Start 必已结束。
3. goroutine 收敛短轮询（base+2，与 NoGoroutineLeak 同容差——testing 框架余量，注释已写，P3-5 采「注释说明」选项）。

**窗口实证（必做自证）**：/tmp 副本删 `h.startWG.Wait()` 一行（mP21）→ StartCloseRace **FAIL** `Close returned with a StartCluster still in flight (P2-1 window open)`（host_test.go:1361，MP21_EXIT=1）；还原后 -count=3 绿。另备 mP21b（并发 Close 立返 nil）未单跑——closeDone 等待由同一子测结构保证，如实注。

## P3 顺带项

- **P3-2 已做**：OnMsgFullQueue 断言 droppedFull[1]>0 与 droppedUnknown>0（与 m8 场景合流）。droppedTicks 未加断言：写端在扇出 goroutine 无锁、读需同步缝，现有 m2 挂死击杀已覆盖阻塞路径，不为此加生产同步——如实不做。
- **P3-4 已做**：Propose godoc 补 session.EncodeUnregister 用法（cluster.go:138-141）。
- **P3-5 采注释说明**：base+2 注释标 testing 框架余量（StartCloseRace 收敛段）。
- **P3-6 已做**：roundTrip 的 H4 改硬——`len(sm.seen)==1 && string(sm.seen[0])=="k=v1"` 逐字节等值（原「首字节<4 且无=」弱断言删除，属**加强**非弱化）。bytesContainsEq 因此不再被引用但保留（其他子测仍用——grep 核实：仅 roundTrip 用过，已删函数？未删，见下「遗留」）。
- **P3-1 / P3-7 不做**（合同点名不改）：tr.Start 失败空 Dir 残留无害；注入 Transport 时 Addr()=="" 是 v2 文档口径。

## 验收（最终树 c67500a，全部落盘）

| 命令 | 结果 |
|---|---|
| go test . -count=1 | **FINAL1_EXIT=0**（ok 3.649s） |
| go test . -count=3 | **FINAL3_EXIT=0**（ok 10.729s） |
| go test . -race -count=1 | **FINALRACE_EXIT=0**（ok 4.594s） |
| 全仓 -race 分段（其余 11 包 / group） | **OTHERS_EXIT=0** / **GRP_EXIT=0**（跑于 27fc2f1；c67500a 仅改 host_test.go 的 StartCloseRace 段，根包 -race 已在最终树复跑=0，其余包生产代码零改动） |
| 8 顶层 -v 计数 | **PASS=8**（名未增删改） |
| gofmt -l . | 空 |
| go vet ./... | 0 |
| 时钟 grep（生产三文件） | 仅 host.go:138 `var ticker *time.Ticker` 类型声明；NewTicker 唯一 host.go:142 |
| t.Parallel/t.Skip grep | 0 |
| StartCloseRace -count=3 | ok 1.868s（SCR3_EXIT=0） |

## 变异回归（m1–m5、m7 仍杀，/tmp/t58b-*.log）

| m | 结果 |
|---|---|
| m1 停止顺序反 | 杀 m1B_EXIT=1（stopOrderReaderClosed） |
| m2 阻塞扇出 | 杀 m2B_EXIT=1（挂死 70s timeout，栈 host_test.go:903 MultiGroupIsolation） |
| m3 字面（validate 前登记） | 杀 m3B_EXIT=1（挂死变体：Fatalf host_test.go:502 先触发，残留假 cluster 令 Close 永等——同 T-53 记录形状） |
| m4 无条件 Confirm | 杀 m4B_EXIT=1（`failed ProposeSession advanced SeriesID: 10`，host_test.go:807） |
| m5 lookup 去 closed | 杀 m5B_EXIT=1（`Propose after Close: skiff: unknown cluster`，host_test.go:460） |
| m7 去 ErrClusterExists | 杀 m7B_EXIT=1（挂死 70s，栈 startStopRestart host_test.go:425/429） |

`cmp` 四文件还原 **RESTORED_ALL**；/tmp 副本与日志交付前清理。

## 行数

生产 config 128 + host 281（+25：startWG/closeDone/firstErr/closeErr）+ cluster 242（+5：Add/defer Done + godoc）= **651**（预算 600，+8.5%，B 修复授权改动）。测试 host_test.go **1406**（+278：四杀手 + gatedSM/门控编排 + build 注入 + watchdog）。

## 过程如实记录

- m6 首版变异删回滚块后 existed/old 未用编译失败——补齐死变量清理后才是合法变异（已杀）。
- 变异 runner 首版 `${f##*.}` 取扩展名得 "go"，五轮「全 ok」是**假绿**（变异根本没换入）——发现后改 `${f#*.*}` 重跑全部；第二轮 runner 忘 chmod +x 未启动，补齐重跑。两次事故均未污染结论（最终逐条 log 有真实 FAIL 行号）。
- m9 探针原案查 nid=4 在 follower 表必空（AddNode 只写提案方表）——改查实存 peer nid，避免空转断言。
- m10 首版 driveUntil 按 Applied 比对不充分（register 条目占 index），改按 follower SM 实持值收敛；首版无 watchdog 挂满 timeout，加 300ms watchdog。
- StartCloseRace 门控三版迭代：kvSM 无 Snapshot 方法（接口是 SaveSnapshot/RecoverFromSnapshot）→ 恢复路径只在**有快照**时进 → seed 需 SnapshotCount≥2（raft 校验 CatchUp<Count，1/5000 会 panic invalid Config）→ 4/1 + 3 笔写；mem.Node 重复注册 panic → 复用同 Host StopCluster→StartCluster。
- 遗留小项：bytesContainsEq 在 P3-6 改硬后不再被引用（Go 允许未用函数，vet 不报）；留给 T-59 定夺删留，未删以免超范围。

## 没做的

- mP21b（并发 Close 立返）未单独跑变异；droppedTicks 断言未加（理由见 P3-2）；P3-1/P3-7 照合同不改。
- 未 push 未 merge；docs/PLAN 零改动。

