T-32Q done

# T-32Q 报告 — T-32R 评审 P1-1 + P2-1/2/3 修复

- 基线：`4913db6`（T-32P 报告，接在同分支，未 reset）
- 修复 commit：**`eb047d1`**（只动 `internal/group/`；10 文件 +256/−16）
- 报告 commit：本文件
- docs/L4.md 以 main `cecfb93`（v4）为准，未改 docs。

## P1-1 — ProposeAndWait 同轮合并批按自己 index 取结果（客户端可见数据错）

**修法（做法 A，roundValues 映射）**：
- `group.go`：新增 `g.roundValues map[uint64]any`（本轮 index → SM.Update 返回值）。
- `effect.go` `execEffects` 开头重建该 map（每轮清空）。
- `apply.go` `doApply`：每条 Normal entry apply 后记录 `g.roundValues[g.applied] = val`。
- `loop.go`：proposal 轮的 wait 应答改读 `g.roundValues[req.index]`，不再用 `g.lastValue` 末值。
  非 Normal entry（cc/noop）的等待者拿 nil，语义与单条路径一致。

**新增顶层用例**：`TestProposalRoundWaitValues`（唯一新增顶层名，总数 21→22）。
构造：`gatedSM` 在 Start 前装好，park 住 `Update("lead=0")`（tick 驱动，无 goroutine 竞态）；
3 个 `ProposeAndWait("1"/"2"/"3")` 排队后释放，落进同一 proposal 轮；tick 驱动到全部应答。
断言：三个等待者各拿到自己的值 "1"/"2"/"3"、`MergedRequests>=3`、`ProposalRounds==2`（lead-in 轮 + 合并轮）。

**修前红证据**（/tmp/t32q-red 副本，prod 文件回退到 5edbd7d，测试保留；3 次复现均 FAIL）：

```
group_test.go:778: wait 0 got value 3, want its own "1" (same-round batch must not answer with the last value)
--- FAIL: TestProposalRoundWaitValues (0.20s)
group_test.go:778: wait 2 got value 1, want its own "3" (same-round batch must not answer with the last value)
--- FAIL: TestProposalRoundWaitValues (0.20s)
group_test.go:778: wait 2 got value 2, want its own "3" (same-round batch must not answer with the last value)
--- FAIL: TestProposalRoundWaitValues (0.20s)
FAIL	github.com/tt67wq/skiff/internal/group	0.999s
```

修后：3× 连跑 PASS（各 ~0.20s），并进入下方 22 名验收与 -race 全仓。

## P2-1 — 删 Stats.DroppedTicks（L6 统计，docs v4）

`group.go` 的 `Stats.DroppedTicks` 字段及自增点全部删除；`grep -rn DroppedTicks internal/group/` = 0 处。
tick 通道满仍然丢 tick（行为不变），只是不再计数——按 v4 归 L6。

## P2-2 — 选举预算加固（15s + tickSure 事件驱动）

`waitLeader`（harness_test.go 两处）、`primeElection`、tcp `waitLeader`、Remove-self 等待环：
全部改成 **15s 墙钟预算**（原来按固定轮数），循环内 `tickSure`（发送失败重试的 tick 驱动）
并在超时时输出各节点 role/term 诊断。测试代码允许 time.Now（clock-grep 只查生产文件，为空）。

**-count=10 证据**（含 -race，4 个选举相关用例）：

```
go test ./internal/group -run '^(TestConfigChangeAndRemoveSelf|TestRemoveSelfViaSnapshot|TestNotLeaderError|TestReadIndexHandoff)$' -count=10 -race -timeout 15m
ok  	github.com/tt67wq/skiff/internal/group	588.904s
EXIT=0
```

`--- FAIL` 计数 = 0（40 次运行全过）。

## P2-3 — doReset 抬 hs.Term 时清 hs.Vote

`persist.go` doReset 第 4 步：`hs.Term = max(hs.Term, Meta.Term)`，**抬高时 `hs.Vote = 0`**，再 Save
（docs v4 §3.5 step 4）。

**用例**：`TestInstallSnapshotReset/resetClearsVoteOnTermRaise`（子测，不加顶层名）：
白盒构造 `hs.Vote != 0` + `Meta.Term = cur+3 > hs.Term`、`Meta.Index = Applied+1` 的在途
InstallSnapshot，经 Deliver 走完整 Reset 路径；断言 `hs.Vote == 0` 且 `hs.Term == Meta.Term`。

**变异红证据**（/tmp/t32q-mut 副本删 `hs.Vote = 0` 行）：

```
=== RUN   TestInstallSnapshotReset/resetClearsVoteOnTermRaise
    snapshot_test.go:302: hs.Vote=1 after term-raising Reset, want 0 (old-term ballot must be voided)
--- FAIL: TestInstallSnapshotReset (15.79s)
    --- FAIL: TestInstallSnapshotReset/resetClearsVoteOnTermRaise (0.16s)
FAIL	github.com/tt67wq/skiff/internal/group	16.278s
```

工作树未动变异；还原态该子测 PASS。

## 可选 P3

- `logview.go` hits 计数已加注释（近似观测，Term 内 +2；docs v4 §3.3.1）。
- errProposalKind 注入用例未做（可选项，未列必做）。

## T-32P m7 仍被杀（回归确认）

```
go test ./internal/group -run '^TestRecoveryChecks$' -count=1 -v
=== RUN   TestRecoveryChecks/shortReadWithCommitWithinLast
--- PASS: TestRecoveryChecks (0.62s)
ok  	github.com/tt67wq/skiff/internal/group	0.817s
```

4 个子测（clamp / shortReplay / emptyLogWithCommit / shortReadWithCommitWithinLast）全 PASS。

## 验收（逐字命令，exit 0）

按 task.md 单行命令原样执行（22 名 -run + gofmt + clock-grep + vet + 全仓 -race）：

```
ok  	github.com/tt67wq/skiff/internal/group	116.256s
ok  	github.com/tt67wq/skiff/internal/raft	1.594s
ok  	github.com/tt67wq/skiff/internal/wal	17.521s
（其余包全 ok）
ACC_EXIT=0
```

按名计数复核（同 -run 列表单独 -v 跑）：`--- PASS` = **22**，`--- FAIL` = 0：

```
ok  	github.com/tt67wq/skiff/internal/group	97.326s
NAMED_EXIT=0
```

## 纪律核对

- 只改 `internal/group/` + `reviews/`；raft/wal/docs/issues/PLAN 未动；未 push/merge。
- 21 个旧顶层名未改；唯一新增顶层名 `TestProposalRoundWaitValues`；无 `t.Skip`；无断言改弱
  （P2-2 是把固定轮数预算换成更宽的 15s+事件驱动，断言本身不变）。
- 生产代码 clock-grep 为空；gofmt 干净；vet exit 0。

## 备注（工程环境，非代码问题）

长时 go test（>5min）在本机以 nohup/& 后台方式启动会被会话回收杀掉；改用
`perl -MPOSIX -e 'fork&&exit;setsid;exec@ARGV'` 脱离会话后 -count=10（588.9s）与验收均完整跑完。
证据日志：/tmp/t32q-c10.log、/tmp/t32q-acc.log、/tmp/t32q-named.log、
/tmp/t32q-redproof.log、/tmp/t32q-p23mut.log。
