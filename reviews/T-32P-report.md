T-32P done
# T-32P 报告 — 钉死 m7：short-replay len 守卫（walOpener 缝 + 短读子测）

## 结论

选 **做法 A**（`recover.go` 加 `var walOpener` 缝 + 测试短读桩，走真实 `Start()` 路径）。
新子测 `TestRecoveryChecks/shortReadWithCommitWithinLast`：绿树 PASS；施加 m7（删 len 判断）后 **FAIL**；
还原后 21 个顶层用例 PASS 数不变。验收命令逐字执行 **ACC_EXIT=0**（含全仓 `-race`）。

## 为什么选 A

- B（抽纯函数直测）杀得掉 m7，但绕过 `Start()` 集成路径——守卫在 recoverState 里的**位置**（在
  commit>last 前置之后、SM.Update 重放之前）不被钉住；A 同时钉住可达性与报错文案。
- C（手工字节造盘上短读）被 wal rebuild 的连续性检查（ISSUE-24）堵死，未尝试。
- A 与既有 `logIO` 接口 + `swapStores` 白盒风格一致；缝只在串行测试 goroutine 里替换、`defer` 还原，
  loop 不读它，`-race` 干净（全仓 -race 已验证）。

## 改动（commit `3c11da9`，基线 green `5edbd7d`）

| 文件 | 改动 | 行数 |
|---|---|---|
| `internal/group/recover.go` | `var walOpener = func(dir, opts) (logIO, error) { return wal.Open(...) }`（:15-21）；`recoverState` 改经 `walOpener`（:70） | +9/-1 |
| `internal/group/recover_test.go` | 新子测 `shortReadWithCommitWithinLast`（TestRecoveryChecks 内，:127-186）+ `openWalReal`/`shortReadLog` 辅助（:212-238）；`strings` import | +77 |

生产逻辑**零变化**（缝是恒等包装）；21 个顶层用例名不变；无既有断言改弱；无 `t.Skip`。

## 可达状态构造

1. 单节点写 5 条（无快照），`hs.Commit = log.Last() = 6`（noop+5）——前置 `commit > last` 必然通过。
2. `walOpener` 换成包装真 wal 的 `shortReadLog`：`Read(from,to)` 对 ≥2 条的区间**静默少回 1 条**，
   其余方法透传。`Last()` 仍报 6，`Read(1,6)` 只回 5 条 → `len(entries) != hs.Commit - snap.Index`。
3. 断言 `Start()` 报错**且** `strings.Contains(err, "short replay")`——m7 删掉 len 判断后 Start
   会成功（短重放静默通过），子测 FAIL。

## m7 变异红证据（/tmp/t32p-mut，git archive 副本 + 工作树两文件，仅删 len 判断 3 行）

施加 m7 后：

```
--- FAIL: TestRecoveryChecks (0.65s)
    --- PASS: TestRecoveryChecks/clamp (0.25s)
    --- PASS: TestRecoveryChecks/shortReplay (0.20s)
    --- PASS: TestRecoveryChecks/emptyLogWithCommit (0.02s)
    --- FAIL: TestRecoveryChecks/shortReadWithCommitWithinLast (0.18s)
        recover_test.go:181: Start succeeded despite short replay read
FAIL
```

绿树（守卫在位）：

```
--- PASS: TestRecoveryChecks (0.64s)
    --- PASS: TestRecoveryChecks/clamp (0.25s)
    --- PASS: TestRecoveryChecks/shortReplay (0.19s)
    --- PASS: TestRecoveryChecks/emptyLogWithCommit (0.02s)
    --- PASS: TestRecoveryChecks/shortReadWithCommitWithinLast (0.19s)
```

注意 m7 下旧 `shortReplay` 子测仍 PASS——印证签核结论：它被 commit>last 前置拦住，从未到达 len 校验。
新子测是 m7 的**唯一杀手**（其它 20 个用例不触及短读路径；不需要它们意外杀）。
工作树守卫从未被改动（变异只施加在 /tmp 副本）；副本已删除。

## 验收（逐字命令，/tmp/t32p-acc.log）

```
ok  github.com/tt67wq/skiff/internal/codec      1.219s
ok  github.com/tt67wq/skiff/internal/fileutil   1.494s
ok  github.com/tt67wq/skiff/internal/group      43.491s
ok  github.com/tt67wq/skiff/internal/meta       1.320s
ok  github.com/tt67wq/skiff/internal/raft       1.175s
ok  github.com/tt67wq/skiff/internal/snapshot   1.631s
ok  github.com/tt67wq/skiff/internal/storage/memstore 1.177s
ok  github.com/tt67wq/skiff/internal/transport  1.782s
ok  github.com/tt67wq/skiff/internal/transport/fault 1.233s
ok  github.com/tt67wq/skiff/internal/transport/mem 1.338s
ok  github.com/tt67wq/skiff/internal/wal        17.210s
ok  github.com/tt67wq/skiff/internal/wire       1.426s
ACC_EXIT=0
```

命令内含 `grep -c '^--- PASS' -eq 21`（顶层 21 个全 PASS）、`gofmt -l` 空、生产时钟 grep 空、`go vet` 0。
另跑整包 `go test ./internal/group -count=1` ok（37.0s，0 FAIL）。
`TestRecoveryChecks/shortReplay` 未改名、仍 PASS（上表）。

## docs 建议（只写不改）

- §3.1 第 4 步「条数校验」可补一句：「该校验独立于 commit>last 前置——截尾会先触发前置，
  但区间内空洞/短读（存储层缺陷）只能靠条数校验兜住；测试需构造 commit<=last 的短读态」。
- T-32 报告已提的「钳位后 commit==snap.Index 时日志可滞后」措辞建议维持。

