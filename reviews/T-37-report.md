T-37 done

# T-37 报告 — docs/L4.md v5 实现：可选异步快照 AsyncSnapshotter + 快照完成反馈

- 基线：main `18b08db`（fetch + reset --hard，按 task.md）
- **red SHA：`ff8a0e9`**（契约测试 + 接口/占位桩；raft 8 子测 FAIL、group 8 子测 FAIL）
- **green SHA：`06cc6f4`**（完整实现，全绿）
- 报告 commit：本文件
- docs/L4.md v5 真值 @ `bbe0a1f`（724 行）已通读；未改 docs/PLAN/issues。

## 实现要点 ↔ docs 映射（文件:行）

### L3（§10 全节）

| docs | 实现 |
|---|---|
| §10 #1 在途字段 | `internal/raft/state.go:103-106`（`snapPendingIdx`/`snapPendingMeta`；NewState 零值即清） |
| §10 #1 install 清在途 | `internal/raft/snapshot.go:71-74`（stepInstallSnapshot 接受分支清两字段） |
| §10 #2 maybeSnapshot | `internal/raft/snapshot.go:12-31`：开头在途短路；触发只记 pending、**不推 snapMeta、只返回 TakeSnapshot**（无同批 CompactBefore） |
| §10 #2 公式 helper | `internal/raft/snapshot.go:33-46` `snapshotCompactIndex(idx, firstIndex)`（原公式逐字搬，含 T-28 偏差注释） |
| §10 #3 SnapshotResult | `internal/raft/snapresult.go:6-18`：stale/无在途 nil；ok=false 只清；ok=true 推 snapMeta + 恰一条 CompactBefore(j)（j 用**完成时刻** FirstIndex） |
| §10 #4 8 个 snapMeta 使用点 | 未改动（replication.go want<=snapMeta.Index / sendSnapshot / state.go Term 回退 / membership.go 基底）——在途留旧值安全，docs 已核对；`TestInstallSnapshotReset` 主用例回归覆盖旧快照兜底 |
| §10 #7 testutil 适配 | `internal/raft/testutil.go:197-208`：exec 的 TakeSnapshot 就地 `SnapshotResult(e.Index,true)` + 形状断言 + `p.log.CompactBefore`（不递归 c.exec，保 Send 序）；`TestSnapshotTriggerAndCompact`/`TestSnapshotFallbackNoDeadlock` 断言未动、全绿 |

### L4（§1/§3.2/§3.5/§3.9/§3.10/§3.11）

| docs | 实现 |
|---|---|
| §1 导出类型 | `internal/group/snapshot.go:14-28`：`AsyncSnapshotter`/`SnapshotView`/`ErrSnapshotAborted`（形状逐字） |
| §1 Stats 计数 | `internal/group/group.go:72-73` `SnapshotsTaken`/`SnapshotsFailed`；`Status.Snap` 仍=已落盘 snapMeta.Index（publishStatus 未改） |
| §3.11.2 在途状态 | `internal/group/group.go`：`snapPending *pendingSnap` + `snapDoneCh chan snapDone`（New 建，容量 1） |
| §3.2 第三类输入 | `internal/group/loop.go:61-62`：`case res := <-g.snapDoneCh: g.handleSnapDone(res)`（pendingReq 优先级/排空规则未动） |
| §3.3.2 TakeSnapshot 分派 | `internal/group/persist.go:46-66`：最外层类型断言 → 异步 `startAsyncSnapshot`；否则 v4 同步 + `SnapshotResult(idx,true)` 同轮就地执行（形状断言）；Save 错不调 SnapshotResult |
| §3.11.2 #1 触发 | `internal/group/snapshot.go:51-69`：pending 断言（违约 fail-stop）、Prepare 在 loop、worker **值捕获** store/meta/view/stop |
| §3.11.2 #2 cancelWriter | `internal/group/snapshot.go:33-44`：Write 前非阻塞查 stop → ErrSnapshotAborted |
| §3.11.2 #3 handleSnapDone | `internal/group/snapshot.go:75-113`：不匹配→SnapshotsFailed++ 返回（P3-2 可观测）；Release 先且恰一次；abort→SnapshotResult(false)+计数+afterRound 不 fail-stop；其它错→fail；成功序=meta/refreshBaseView/清缓存→KeepOnly→SnapshotResult(true) 形状断言→execEffects→afterRound→SnapshotsTaken++ |
| §3.5 Reset 第 0 步 | `internal/group/persist.go:81-83`：`cancelPending()` + 显式 `snapDataCache=nil`（P2-3），先于 RecoverFromSnapshot |
| §3.11.4 cancelPending | `internal/group/snapshot.go:120-133`：close(stop)→**等**完成事件→丢弃→Release 恰一次→SnapshotsFailed++→SnapshotResult(idx,false)；stale 文件由 Reset 第 5 步 KeepOnly 清 |
| §3.10 退出前汇合 | `internal/group/loop.go:11-15`：loop defer 首步 `cancelPending()`，再 log.Close/SM.Close/releaseAllWaiters |
| §3.9 异步崩溃两行 | 无新代码：L1 原子写（临时文件无 .snap 后缀）+ 恢复钳位既有路径覆盖；`TestResetCrashPoints` 回归绿 |

## G14–G18 断言位置

| 不变量 | 子测（文件:行见 git） | 断言 |
|---|---|---|
| G14 | `TestSnapshotAndCompaction/asyncOffloadsLoop`（async_test.go） | 闸门卡 WriteTo 期间 4 个 ProposeAndWait 值正确 + tick 推进；放行后落盘 |
| G15 | `asyncSingleFlight` | 在途推进 12 条（>2×阈值）Prepare 计数==1；完成后重触发 ≥2 且 Release==Prepare |
| G16 | `asyncOffloadsLoop` | 在途 Status.Snap / wal FirstIndex 不动；完成后两者前进 |
| G17 | `asyncAbortOnReset`（TestInstallSnapshotReset 子测）、`asyncAbortOnStop`（TestConcurrentAPIStop 子测）、`asyncDowngradedComplete` | stop 收敛（WriteTo 返 ErrSnapshotAborted）、Release 恰一次、List() 只剩当前快照、NumGoroutine 无泄漏、Reset 后可再拍；downgraded：worker 先完成（postSave 闸门确定性构造）→ Reset 作废成功写，SnapshotsFailed=1/Taken=0、stale 被 KeepOnly 清 |
| G18 | 既有 22 顶层全绿（断言未动）；`TestFailStop` 4 个注入子测仍杀同步 SaveSnapshot 路径（save 注入走 TestFailStop 既有 kind 表） | 同步路径 v4 语义保持，唯一变化 CompactBefore 由 SnapshotResult 驱出 |
| G1 例外 | `asyncOffloadsLoop` | PrepareSnapshot gid == Release gid（loop）；WriteTo gid != loop gid |

## 新增测试清单

**internal/group（顶层仍 22，全部 t.Run 子测，无 t.Parallel/t.Skip）**：
- `TestSnapshotAndCompaction/`：`asyncOffloadsLoop`、`asyncSingleFlight`、`asyncSpontaneousAbort`、`asyncDowngradedComplete`（recover_test.go:228-231 挂接）
- `TestFailStop/`：`asyncWriteErrorFailStop`、`asyncPrepareErrorFailStop`（group_test.go:587-588）
- `TestConcurrentAPIStop/asyncAbortOnStop`（group_test.go:717）
- `TestInstallSnapshotReset/asyncAbortOnReset`（snapshot_test.go:88）
- 新测试文件：`async_test.go`（8 子测体）、`async_harness_test.go`（asyncSM/asyncView 并发安全假 SM、postSaveSnap 确定性闸门、probe helper）

**internal/raft（新顶层 1 个：`TestSnapshotResult`，24→25）**，9 子测（snapresult_test.go）：
`triggerOnlyTakeSnapshot`、`inFlightSuppress`、`okTrueAdvancesAndCompacts`、`jUsesCompletionTimeFirstIndex`、`okFalseOnlyClears`、`staleAndNoPendingNil`、`repeatCallNil`、`retriggerAfterAdopt`、`installSnapshotClearsPending`。
（命名口径按 §7 T-35 P3-6：由本任务定名，PLAN 计数口径请 conductor 收尾同步。）

## red 证据（ff8a0e9）

- raft：`TestSnapshotResult` 9 子测 8 FAIL（`installSnapshotClearsPending` 在旧代码下偶然过——旧 stepInstallSnapshot 本就替换 snapMeta；其余全红），`RAFT_EXIT=1`。
- group：8 个新 async 子测全 FAIL（`WriteTo never entered` / `timeout waiting for ...`），既有子测（append/sync/metasave/update/resetClearsVoteOnTermRaise）PASS，`GROUP_EXIT=1`。

## 变异自证（/tmp/t37-mut 干净副本，3+1 条）

**(a) 删 `snapresult.go` 的 `s.snapMeta = s.snapPendingMeta`**：
```
--- FAIL: TestSnapshotResult/okTrueAdvancesAndCompacts (0.00s)   （raft 单测）
--- FAIL: TestSnapshotAndCompaction/asyncSingleFlight (0.69s)    （async 用例红）
FAIL	github.com/tt67wq/skiff/internal/group	1.269s
```
注：`asyncOffloadsLoop` 单跑在此变异下仍 PASS（它断言的是 L4 g.snapMeta，由 handleSnapDone 直接推进；L3 snapMeta 不推进由 asyncSingleFlight 的重触发断言与 raft 单测钉住）——如实记录。

**(b) 删 `maybeSnapshot` 的 `snapPendingIdx` 短路**：
```
async_test.go:131: AwaitApplied(6): group: TakeSnapshot while pending
--- FAIL: TestSnapshotAndCompaction/asyncSingleFlight (0.18s)
FAIL	github.com/tt67wq/skiff/internal/group	0.854s
```
（L4 的 pending 断言兜底把 L3 违约转成 fail-stop，被 G15 用例捕获。）

**(c) 删 `cancelPending` 的 `<-g.snapDoneCh` 等待**（保留 close(stop)）：
```
async_test.go:361: SnapshotsFailed = 2, want 1
--- FAIL: TestInstallSnapshotReset/asyncAbortOnReset (0.20s)
FAIL	github.com/tt67wq/skiff/internal/group	16.705s
```
（不等待→完成事件漏到 handleSnapDone 的「无 pending」分支多计一次 Failed。）

**(c2) 删 `cancelPending` 的 `close(p.stop)`**（保留等待）：
```
async_test.go:416: Stop never converged
--- FAIL: TestConcurrentAPIStop/asyncAbortOnStop (10.16s)
FAIL	github.com/tt67wq/skiff/internal/group	10.662s
```

**还原后**：副本恢复三个文件 → `RESTORE_EXIT=0`（group 18.99s）、`RAFT_EXIT=0`。工作树生产文件从未被变异。

## 验收（逐字命令，exit 0）

```
ok  	github.com/tt67wq/skiff/internal/group	116.848s
ok  	github.com/tt67wq/skiff/internal/raft	1.436s
ok  	github.com/tt67wq/skiff/internal/wal	19.389s
（其余包全 ok）
ACC_EXIT=0
```

22 名计数门、gofmt（group+raft）、生产时钟 grep、vet（group+raft）、全仓 -race 全过。
`go test ./internal/raft -count=1` 单独全绿（25 顶层）。

## git diff --stat（18b08db..06cc6f4）

```
 internal/group/async_harness_test.go | 258 ++++++
 internal/group/async_test.go         | 452 ++++++++++
 internal/group/group.go              |  49 ++--
 internal/group/group_test.go         |   5 +
 internal/group/harness_test.go       |  31 ++-
 internal/group/loop.go               |   7 +
 internal/group/persist.go            |  23 +-
 internal/group/recover_test.go       |   5 +
 internal/group/snapshot.go           | 133 ++++
 internal/group/snapshot_test.go      |   2 +
 internal/raft/snapresult.go          |  18 +
 internal/raft/snapresult_test.go     | 181 ++++
 internal/raft/snapshot.go            |  40 ++--
 internal/raft/state.go               |   4 +
 internal/raft/testutil.go            |  11 +
 15 files changed, 1179 insertions(+), 40 deletions(-)
```

只动 internal/raft、internal/group（+本报告）；wal/snapshot/codec/wire/docs/PLAN/issues 未动；未 push/merge。
生产行数：group 1722（v4 1528 + snapshot.go 133 + 零星 ~61，预算 ~1690 略超 32 行，来自形状断言与注释）；raft 增量 ~73 行（预算 ~40+15，超出部分为 §10 注释与 helper 拆分）。

## 遗留风险 / 疑点

1. **`asyncOffloadsLoop` 对变异 (a) 不敏感**（见上）：L4 成功分支自己推进 `g.snapMeta`，L3 侧推进由 raft 单测 + asyncSingleFlight 钉住。组合覆盖完整，但单条用例不是全链杀手——如实披露。
2. **`handleSnapDone` 成功分支第 2–4 步 fail-stop 时两计数都不加**：docs §3.11.6 T-35 P3-5 口径如此，照做。
3. **中止后无新提交则不再触发**（§3.11.5 T-35 P3-4 角落）：照 docs 不补偿；`asyncSpontaneousAbort` 用新提交驱动重触发。
4. **测试适配披露**：`asyncDowngradedComplete` 用 postSaveSnap 闸门把「worker 先完成、loop 才取消」做成确定性时序（docs §7 允许白盒；reqSwap 安装发生在快照触发**前**，遵守「换 g.snap 不得有在途」约束）；`asyncAbortOnStop` 的收敛断言经 Release 报告 WriteTo 返回值（Stop 等 loop defer 的 cancelPending，语义等价且无竞态）。
5. raft 新顶层名 `TestSnapshotResult`（24→25）：PLAN 的 L3 测试计数口径需 conductor 收尾同步（docs §7 P3-6 授权实现任务定名）。
