# T-49 — L5 评审回灌补丁报告（P2-1 + P3-1/2/3 + T-48 签核追加 m11/m17）

## 提交（base c95c76d）

| 阶段 | SHA | 说明 |
|---|---|---|
| red | `6c17cf9` | 3 条回灌子测挂既有顶层（12 不变）+ 测试缝 requestReadIndex/cancelReadIndex + P3-1 死代码删除；**CancelBeforeRegister FAIL（budget exhausted: compensating cancel）、ReaderReadyBeatsDone FAIL（buffered Ready lost）**；LeaderIsolated 现实现即绿（回归钉，DoD②） |
| green | `9710899` | P2-1 abort 补偿取消 + P3-3 waitReady ch 优先；全部子测绿，cancel ×3 稳定 |
| 测试加固 | `7bbe72e` | LeaderIsolated 全隔离构造（leader+peer 双切、先追赶后分区、只 tick 读节点）——-race 下 10/10 绿（此前 tickAll 会让两 follower 合法选出新 leader 致读成功，实测翻车后修正，如实记录） |
| 追加 | `fc86ba3` + `bb47956` | **T-48 签核回灌**：m11 杀手 PumpHoldsChAfterWaiterLeaves + m17 杀手 StaleRead/NoLeader；两变异自证 FAIL、还原绿 -count=5 |
| race 修 | `bb47956` | m11 杀手内缝还原时序：等补偿 cancel（第 2 次门控调用）观测到后再还原缝变量——此前还原与提交 goroutine 的缝读发生 data race（全仓 -race 实测抓到，已修） |
| report | 本提交 | reviews/T-49-report.md |

## P2-1 修法与论证（read.go:150-176/195-215）

形状：`abort := make(chan struct{})`；提交 goroutine 在 `requestReadIndex(r.g, id)` **返回之后** select abort——已关则补一次 `cancelReadIndex(r.g, id)` 再投 reqDone。超时分支与 r.done 分支都 `close(abort)`。

**硬契约逐条**：
1. 「reqRead 最终被处理 ⇒ 必有一次 cancel 在其后」：超时先 cancel（可能 no-op）+ close(abort)；提交 goroutine 在 RequestReadIndex **返回后**（= loop 已处理该请求：注册成功或失败）见 abort 已关 → 补 cancel。此时读点必已注册（或请求失败无需取消），cancel 幂等 → 双取消无害。abort 的 close 发生在超时分支返回前，goroutine 的检查发生在 RequestReadIndex 返回后——happens-before 由 channel close 保证，无窗口。
2. 「ctx 到期立即返回 ctx.Err()」：SyncRead 主体**不等 reqDone**（select ctx.Done() 直接返回），S5 不回退——CancelBeforeRegister 子测断言 2s 内必返（实测 ~100ms deadline 即返）。

**goroutine 不泄漏（三路径）**：正常路径 RequestReadIndex 返回 → 投 reqDone（缓冲 1）→ 退出；超时路径同上（多一次补 cancel）；Stop 路径 group.submit 在 stopCh 关闭时返回 err（group.go:406 select stopCh）→ goroutine 必退。reqDone 缓冲 1，无人收也不阻塞。

**确定性验证子测** `TestSyncReadCancelAndLateReady/SyncReadCancelBeforeRegister`：测试缝把 RequestReadIndex 门控在**调用前**（entered/release），保证 ctx 到期时 reqRead  provably 未被 loop 处理；cancelReadIndex 缝计数「RequestReadIndex 返回之后的 cancel」；放闸后 driveUntil 断言补偿 cancel ≥1；随后新读成功（无残留毒化）。白盒点：两个包级函数变量缝（read.go:126-130，生产恒走真 group 方法；defer 还原；包内禁 t.Parallel 已有约束）。

**变异自证（P2-1 回退）**：goroutine 不查 abort 不补 cancel（`_ = abort`）→
```
--- FAIL: TestSyncReadCancelAndLateReady/SyncReadCancelBeforeRegister (0.15s)
    read_test.go:269: driveUntil(compensating cancel): budget exhausted
MUT_FINAL=1
```
还原后全绿。

## P3-1/2/3 落法

- **P3-1**：basic_test.go trailingExtra 删 `extra` 构造与 `_ = extra`；注释如实写「inner ReadAll 吞尾路径 Machine 不可观测，由 inner 契约（恰好消费自身字节）保证」；fixedSM/shortSM 两段有效断言原样。
- **P3-2**：`TestSyncReadCancelAndLateReady/SyncReadLeaderIsolated`——cluster3WithNet 写值→读节点追赶→**全隔离**（leader 与 peer 都 Partition）→只 tick 读节点→500ms deadline→断言 `(nil, DeadlineExceeded)` 不返回旧值（S4/DoD②）。构造教训如实记录：只隔离 leader 时 tickAll/消息唤醒会让两 follower 合法选主、读成功（-race 实测）；全隔离+单节点 tick 后 **-race ×10 全绿**。
- **P3-3**：waitReady 入口先 non-blocking 收 ch（有值直接 LookupAfter），仅无值才进原 select——r.done 不再抢走已确认读点。子测 `ReaderReadyBeatsDone`：白盒裸 Reader（无 pump）+ 预填 ch + close(done)，正是「pump 投完即退」的终态；红 FAIL（v=nil err=nil）→绿 v="1"。

## 追加：T-48 签核 m11/m17（单列）

### m11 杀手 `TestSyncReadCancelAndLateReady/PumpHoldsChAfterWaiterLeaves`

确定性编排（双门控，无 sleep 赌时序）：
1. requestReadIndex 缝把提交**门控在调用前**（pending 已注册、reqRead 未提交）；
2. cancel() → 等待者走 waitReady ctx 分支，cancelReadIndex 缝把它**门控在 pending delete 之前**（此后它永不可能再收 ch）；
3. 放闸提交 → loop 确认 → pump 锁内取 ch、删表、解锁、发送——**缓冲 1 发送即回；无缓冲 pump 永久卡死**；
4. driveUntil 见 pending[id] 消失（必是 pump 删的：等待者仍被门控）→ 放闸等待者 → 断言 (nil, Canceled)；
5. 还原缝 → 新 SyncRead 3s 内必须成功——证明 pump 活着。

变异（`make(chan uint64, 1)` → 无缓冲）FAIL 输出：
```
TestSyncReadCancelAndLateReady/PumpHoldsChAfterWaiterLeaves (59s)
read_test.go:776: pump wedged after abandoned send (m11): v=<nil> err=context deadline exceeded
M11_EXIT=1（最终版复验 M11B_EXIT=1，read_test.go:784 同断言）
```
（注：Fatalf 后 defer n.g.Stop() 等被卡 pump 关联的 loop 清理，60s 测试超时 panic 兜底；击杀断言在 panic 前已触发，栈帧 read_test.go:776 实证。）
还原（缓冲 1）→ `-run '^Test(StaleRead|SyncReadCancelAndLateReady)$' -count=5` **ADD2_EXIT=0**。

### m17 杀手 `TestStaleRead/NoLeader`

cluster3 写值 → follower 追赶 → `lead.g.Stop()` → follower 上 StaleRead 700ms ctx → 断言 `(old, nil)` 立即返回（S6 后半：无 leader 仍本地直读）。
变异（StaleRead → SyncRead）FAIL 输出：
```
--- FAIL: TestStaleRead/NoLeader (0.84s)
    read_test.go:810: no-leader StaleRead: v=<nil> err=context deadline exceeded want (old, nil)
M17_EXIT=1（最终版复验 M17B_EXIT=1，read_test.go:818）
```
还原 → 同上 -count=5 绿。**RESTORED 确认**：工作树 read.go:143 `make(chan uint64, 1)`、:250 `LookupAfter(ctx, 0, cmd)`（变异只做在 /tmp/t49-m11、/tmp/t49-m17 副本）。

## 行数变化（相对 T-43 的 628/1164）

| 文件 | 前 | 后 | Δ |
|---|---:|---:|---:|
| read.go | 229 | 268 | +39（abort 补偿 ~20、waitReady 提取+ch 优先 ~12、缝 2 行+注释） |
| session/manager/machine.go | 399 | 399 | 0 |
| 生产合计 | 628 | 667 | +39 |
| basic_test.go | 285 | 287 | +2（P3-1 注释换死代码） |
| read_test.go | 492 | 820 | +320（5 条新子测：CancelBeforeRegister ~90、LeaderIsolated ~60、ReadyBeatsDone ~30、PumpHoldsCh ~110、NoLeader ~30） |
| harness_test.go | 387 | 393 | +6（cluster3WithNet） |
| 测试合计 | 1164 | 1492 | +328 |

## 验收输出（最终树 bb47956）

```
gofmt -l internal/session                                   → 空
go vet ./internal/session                                   → exit 0
生产时钟 grep                                               → 空
t.Parallel()/t.Skip grep                                    → 空
go test ./internal/session -run '^Test' -v -count=1         → NAMED_EXIT=0，'^--- PASS' = 12（顶层不变）
go test ./internal/session -count=1                         → exit 0（ok 2.234s）
go test ./internal/session -race -count=1                   → exit 0（ok 3.371s）
go test ./... -race -count=1                                → FULLRACE3_EXIT=0（13 包全 ok）
追加：-run '^Test(StaleRead|SyncReadCancelAndLateReady)$' -count=5 → ADD2_EXIT=0；-race -count=5 → ADD3_EXIT=0（ok 7.951s）
LeaderIsolated 专项 -race ×10                                → 10/10 exit 0
```

## 没做的

- P3-4（register/unregister cid==0 文档补注）归 conductor，未动 docs。
- 未改 internal/group（RequestReadIndex Background 提交的上游 issue 仍开放，L5 侧 ctx 赛跑保留）。
- 未新增/改名顶层测试（12 不变）；未 push/merge。
- m11 编排迭代多版（gated-Lookup 版会因单节点 ReadIndex 即时确认而测不到目标交错；r.mu 冻结版无法保证 Ready 已在 pump 手中）——最终双门控版不依赖任何 sleep，全部信号通道驱动；过程如实记录。


## 追加过程注（如实）

- m11 杀手首版在全仓 -race 下抓到**测试自身**的 data race：缝变量还原写 vs 提交 goroutine 的缝读（read.go:168）。修法：门控 cancel 计数（atomic），driveUntil 观测到第 2 次（补偿）cancel 后才还原缝——提交 goroutine 彼时已读完缝。修后 -race -count=5 与全仓 -race 全绿。实现代码零改动（缺口纯在测试编排）。
- m11/m17 变异 FAIL 均在最终测试版上复验（M11B/M17B），击杀断言先于兜底 panic 触发，栈帧实证。

