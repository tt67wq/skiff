T-33 done

# T-33 报告 — ISSUE-52 P3-b：mergePersists「Commit 取第一个」直接单元断言（钉死 m1）

- 基线：main `8a63360`（工作树已 reset 到它）
- 测试 commit：本文件同批提交（SHA 见 git log；报告 commit 紧随）
- **P3-b done**（ISSUE-52 该行可打勾）

## 子测位置与内容

`TestEffectOrder/mergePersistsHardState`（`internal/group/group_test.go`，`t.Run` 子测；
顶层名不变，仍 **22** 个；无 `t.Parallel`、无 `t.Skip`）。

手工合成 3 个 `raft.EffectPersist`（不跑 Raft，无时序依赖）：

| ps[i] | HardState.Term | HardState.Vote | HardState.Commit | Entry (Index/Type/Data) |
|---|---|---|---|---|
| ps[0] | 3 | 1 | 9  | 10 / Normal / "a=1" |
| ps[1] | 4 | 2 | 10 | 11 / Normal / "b=2" |
| ps[2] | 5 | 7 | 11 | 12 / Normal / "c=3" |

Commit 严格递增（9<10<11）、Term/Vote 各条不同、Entries index 连续（10,11,12）。
另给 ps[0] 填 `To=42, Index=77, Term=3, Ctx=99, Meta={Index:5,Term:2}`，钉住非 HardState 字段。

断言（逐条）：
1. **核心（m1 杀手）**：`merged.HardState.Commit == ps[0].HardState.Commit`（=9）；
2. `merged.HardState.Term == ps[last].HardState.Term`（=5）；
3. `merged.HardState.Vote == ps[last].HardState.Vote`（=7）；
4. `merged.Entries` 长度 = 3，逐条 Index/Term/Type/Data 与顺序拼接一致（bytes.Equal）；
5. `merged.Kind == ps[0].Kind`；`To/Index/Term/Ctx == ps[0]` 对应值；
   `Meta/Msg` reflect.DeepEqual ps[0]、`Snapshot == ps[0].Snapshot`
   （Meta 含 []byte 不可 ==，用 DeepEqual；Msg/Snapshot 零值也如实断言）。

## m1 变异红证据（/tmp/t33-mut 干净副本）

删 `effect.go:141` 的 `merged.HardState.Commit = firstCommit`（另加 `_ = firstCommit` 保编译，
不影响语义——merged.HardState 整取自最后一个 Persist，即 m1「Commit 取最后」）：

```
=== RUN   TestEffectOrder
=== RUN   TestEffectOrder/mergePersistsHardState
    group_test.go:158: merged.HardState.Commit = 11, want first 9 (Commit-from-last outruns unsynced entries)
--- FAIL: TestEffectOrder (0.11s)
    --- FAIL: TestEffectOrder/mergePersistsHardState (0.00s)
FAIL	github.com/tt67wq/skiff/internal/group	0.487s
```

**m1 下既有 22 个顶层用例的表现（同副本全量 -v 跑）**：
`--- PASS` = **21**，`--- FAIL` = **1**，唯一 FAIL 就是挂新子测的 TestEffectOrder（子测断言）；
其余 21 个顶层用例在 m1 下**全部 PASS** —— 即既有集成断言钉不住 m1，
只有新子测在杀（与 T-32R2 「单 voter 场景 m1 语义等价」的分析一致）：

```
21   （grep -c '^--- PASS' /tmp/t33-m1full.log）
1    （grep -c '^--- FAIL'，即 TestEffectOrder）
FAIL	github.com/tt67wq/skiff/internal/group	112.360s
M1FULL_EXIT=1
```

**还原态（工作树，生产文件未动）**：

```
=== RUN   TestEffectOrder
=== RUN   TestEffectOrder/mergePersistsHardState
--- PASS: TestEffectOrder (0.11s)
ok  	github.com/tt67wq/skiff/internal/group	0.601s
```

## 验收（逐字命令，exit 0）

按 task.md 单行命令原样执行（22 名 -run 计数 + gofmt + 生产时钟 grep + vet + 全仓 -race），
落盘 /tmp/t33-acc.log：

```
ok  	github.com/tt67wq/skiff/internal/group	114.774s
ok  	github.com/tt67wq/skiff/internal/raft	1.904s
ok  	github.com/tt67wq/skiff/internal/wal	17.911s
（其余包全 ok）
ACC_EXIT=0
```

## 只动测试文件证明

```
git diff --stat
 internal/group/group_test.go | 64 ++++++++++++++++++++++++++++++++++++++++++++
 1 file changed, 64 insertions(+)
git diff --name-only
internal/group/group_test.go
```

生产文件零改动；internal/raft/wal/docs/issues/PLAN 未动；未 push/merge；
顶层 Test 数 = 22（awk 汇总）；无 t.Parallel / t.Skip。

## 环境备注

长命令沿用 T-32Q 结论：`perl -MPOSIX -e 'fork&&exit;setsid;exec@ARGV'` 脱离会话启动
（nohup/& 会被环境回收），m1 全量跑（112s）与验收（~230s）均完整落盘取 exit。
证据日志：/tmp/t33-m1sub.log、/tmp/t33-m1full.log、/tmp/t33-acc.log。
