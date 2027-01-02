T-44 done

# T-44 报告 — L4 v5 测试缺口补丁：杀 m10 / m13（纯测试）

- 基线：`7d8eb85`（T-37 报告树，fetch + reset --hard 按 task.md）
- 测试 commit：**`39f9eba`**（`test: T-44 m10/m13 killer assertions — asyncSingleFlight List==1 + asyncStopIgnoringSM (stop-ignoring SM)`）
- 报告 commit：本文件（第二笔）
- 改动：`internal/group/async_harness_test.go` +13、`async_test.go` +67、`group_test.go` +1 —— **3 文件 +81 行，全部 *_test.go**；
  生产文件零改动（无 green 提交，按 task.md）。顶层 Test 数仍 **22**（新增只有子测）。

## 改动 1：asyncSingleFlight 加目录断言（杀 m10）

`waitSnap(… SnapshotsTaken >= 2)` 与 prep/rel 断言之后，照抄 asyncOffloadsLoop 尾部：
`openSnap → ss.List() → len(metas) != 1 || metas[0].Index != Status().Snap → t.Fatalf`。
断言点在计数 ≥2 之后——handleSnapDone 顺序 KeepOnly → SnapshotResult → execEffects → 计数，
计数到 2 时 KeepOnly 已完成，稳定不 flaky。

**m10 变异红**（/tmp/t44-mut，git archive 7d8eb85 + 本补丁测试覆盖；删 handleSnapDone 成功分支
KeepOnly 5 行）：

```
async_test.go:160: snapshot dir after >=2 adopts: [{Index:5 …} {Index:18 …} {Index:23 …} {Index:28 …}] (snap=28), want exactly 1 current file
--- FAIL: TestSnapshotAndCompaction/asyncSingleFlight (0.56s)
FAIL	github.com/tt67wq/skiff/internal/group	1.260s
```

（4 个文件堆积，与 T-39 探针一致；新断言直接命中。）

## 改动 2：asyncStopIgnoringSM 子测（杀 m13）

- harness：`asyncSM.ignoreStop bool`；`asyncView.write` 在 close(entered) 后若 ignoreStop →
  无 gate、无 stop select，循环 `w.Write(v.data)` 直到 Write 返回 error → `fmt.Errorf("view write: %w", err)`
  （%w 包装保 errors.Is）。其余分支原样。
- 子测挂 `TestConcurrentAPIStop`（group_test.go，asyncAbortOnStop 旁）：
  writeDoneNext 在 Start 前装好 → proposeWait 驱动到 entered → 并发 Stop →
  10s 上限等收敛（超时 Fatal "cancelWriter stop interception missing"）→
  断言 writeDone err errors.Is ErrSnapshotAborted、Release 恰 1、Failed==nil、SnapshotsFailed>=1。

**m13 变异红**（同副本，删 cancelWriter.Write 的 stop select 4 行）：

```
async_test.go:499: Stop never converged: cancelWriter stop interception missing
--- FAIL: TestConcurrentAPIStop/asyncStopIgnoringSM (10.15s)
FAIL	github.com/tt67wq/skiff/internal/group	10.667s
```

（无视 stop 的 SM 只能靠 cancelWriter 拦截收敛——第二道防线被删即挂死，10s 超时命中。）

**还原确认**：两条变异跑完均 `cp` 原文件 + `cmp` 与工作树生产文件比对——`M10_RESTORED` / `M13_RESTORED`
（cmp  exit 0）。工作树生产文件从未被动过。

## 稳定性（干净副本还原后）

- `asyncSingleFlight -count=5`：ok 4.978s，SF5_EXIT=0
- `asyncStopIgnoringSM -count=5`：ok 1.604s，IGN5_EXIT=0
- 工作树 `TestSnapshotAndCompaction|TestConcurrentAPIStop -count=3`：ok 7.208s

## 验收（task.md 全清单，exit 与关键输出）

```
gofmt -l internal/group                      → 空
go vet ./internal/group                      → VET_EXIT=0
go test -run '^TestSnapshotAndCompaction$'   → ok 2.032s
go test -run '^TestConcurrentAPIStop$'       → ok 0.622s（含 asyncStopIgnoringSM PASS 0.17s）
go test -run '^Test' -v | grep -c '^--- PASS' → 22
grep -rn 't\.Parallel' internal/group internal/raft → 空（PAR_EXIT=1，无命中）
go test ./... -race -count=1                 → 全 ok（group 117.794s / wal 17.594s），ACC_EXIT=0
```

（-race 全仓经 perl setsid 脱离会话落盘 /tmp/t44-acc.log，防环境回收。）

## 没做的 / 已知风险

- 只改测试；实现真 bug 未发现（m10/m13 均为测试缺口，与 T-39 判定一致）。
- m13 子测在变异下依赖 10s 超时 t.Fatal——预期行为（挂死型变异只能靠超时杀），干净树 0.17s 即收敛。
- ignoreStop 循环每次 Write 同一片字节：干净树下 cancelPending close(stop) 后第一次 Write 即被拦截，
  不会写爆临时文件；变异下临时文件会持续增长直到 10s 超时——/tmp 副本内，测试结束进程退出即释放。
- 未 push / 未 merge；docs/PLAN/.agents 未动。
