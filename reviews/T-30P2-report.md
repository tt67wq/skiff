T-30P2 done

# T-30P2 报告 — P3-3 非 voter 不竞选（TDD）+ P3-1 混合序冲突回归钉

## 提交链（基线 dc7444a，未 reset，git status 干净后直接加提交）

- red：`ca4297a8e7fc2def23d49b65b5d5acdfda1ad278` — 只加 `TestNonVoterFollowerDoesNotCampaign`，运行 FAIL
- green：`1d5ffec541a6332e3197568bbb696e9a9f6ad97a` — P3-3 守卫 + `TestMixedOrderConflictRejected`
- `git diff --stat dc7444a..HEAD`（不含本报告）：

```
 internal/raft/raft_d_test.go | 145 +++++++++++++++++++++++++++++++++++++++++++
 internal/raft/state.go       |   7 +++
 2 files changed, 152 insertions(+)
```

只动 `internal/raft/` + 本报告；docs/issues/PLAN 未动。既有断言零改动；
既有 22 个验收用例名字/个数不动，验收正则只加合同规定的新一条。

## 任务 A — P3-3：非 voter 不竞选

- 修：`state.go:201-207`（Tick `default:` 分支、`now >= electionDeadline` 之前）——
  `!s.voters[s.id]` → return nil。一并覆盖 startPreVote 与 resendPreVote 两条路径；
  `removed` 分支在前不变；`voters[s.id]` 为真时行为完全不变。
  对照 dragonboat `raft.go:594` nonLeaderTick 的 `!selfRemoved()`。
- 测试：`raft_d_test.go:337-397` `TestNonVoterFollowerDoesNotCampaign`——
  3 节点选主 1，settle 后隔离 3，`ProposeCC(Remove 2)`（leader voters={1,3}、
  cc 不提交）。**窗口构造注意**：Remove 在 append 时删掉 leader 的 `progress[2]`，
  leader 从此不再向 2 发条目——cc 以「在途消息」形式直投节点 2（正是真实窗口的形状），
  节点 2 append 后 `voters` 不含自己、`removed==false`、role Follower（setup 断言）。
  再停 2 的 transport、单独 tick 40 拍：无任何 RequestPreVote/RequestVote 发出、
  role/term 不变。
- 红证据（red commit 上跑）：

```
go test ./internal/raft -run 'TestNonVoterFollowerDoesNotCampaign' -count=1 -v
    raft_d_test.go:385: non-voter follower campaigned: type=1 at tick 13
--- FAIL: TestNonVoterFollowerDoesNotCampaign (0.00s)
```

（type=1 = RequestPreVote；现行代码在计时到期后真的发起了竞选。）

## 任务 B — P3-1：混合序冲突回归钉（测试-only，实现零改动）

- 测试：`raft_d_test.go:400-472` `TestMixedOrderConflictRejected`——
  follower 先有已提交前缀 + 未提交尾部（直投 Commit=0 的 AppendEntries 造尾），
  单条攻击消息 Entries 顺序 = [未提交尾部冲突（置 truncIdx）, 已提交边界冲突（守卫）]。
- 断言：Effects **恰 1 条 Send**（AppendEntriesResp，Reject=true，Term 回显 msg.Term，
  Hint==commitIndex）；无 TruncateAfter/Persist/Commit/Apply/Reset（其它 kind 也 Fatal）；
  边界 term / commitIndex / LastIndex 不变；**`s.stats.Rejected` 恰 +1**
  （字段实名 `stats Stats`，`Stats.Rejected uint64`，包内直读，state.go:67/110）。
- 当前实现下直接绿（回归钉）。

## 三个变异自证（/tmp/t30p2-mut，git archive 干净副本，逐个改、逐个还原）

- **m2**（守卫 `Hint: s.commitIndex` → `s.log.LastIndex()`）：
```
--- FAIL: TestCommittedPrefixNotTruncated — raft_d_test.go:164: guard Hint=3, want commitIndex=1 (LastIndex=3)
--- FAIL: TestMixedOrderConflictRejected — raft_d_test.go:464: reject Hint=3, want commitIndex=2
```
- **m1'**（守卫条件加 `&& !haveTrunc`）：
```
--- FAIL: TestMixedOrderConflictRejected — raft_d_test.go:446: mixed-order attack produced side effect: kind=2
```
（kind=2 = TruncateAfter：守卫被前置冲突短路后整条消息走了截断/追加路径。）
- **m6**（还原 P3-3 守卫）：
```
--- FAIL: TestNonVoterFollowerDoesNotCampaign — raft_d_test.go:385: non-voter follower campaigned: type=1 at tick 13
```
- 全部还原后整包 `ok`（0.360s）。

## 验收（逐字照跑，/tmp/t30p2-acc git archive 干净副本）

19/19 + 3/3 + 2/2 全 PASS；gofmt 空；go vet exit 0；全仓 -race 全 ok：

```
ok  	github.com/tt67wq/skiff/internal/codec	1.358s
ok  	github.com/tt67wq/skiff/internal/fileutil	1.468s
ok  	github.com/tt67wq/skiff/internal/meta	1.447s
ok  	github.com/tt67wq/skiff/internal/raft	1.398s
ok  	github.com/tt67wq/skiff/internal/snapshot	1.571s
?   	github.com/tt67wq/skiff/internal/storage	[no test files]
ok  	github.com/tt67wq/skiff/internal/storage/memstore	1.372s
ok  	github.com/tt67wq/skiff/internal/transport	2.395s
ok  	github.com/tt67wq/skiff/internal/transport/fault	1.896s
ok  	github.com/tt67wq/skiff/internal/transport/mem	1.522s
ok  	github.com/tt67wq/skiff/internal/wal	16.900s
ok  	github.com/tt67wq/skiff/internal/wire	2.052s
ACC_EXIT=0
```

稳定性：raft 全包 `-count=5` ok、`-race -count=3` ok（工作树）。

## 对 docs 的文字建议（不改 docs，conductor 落笔）

- §3.3 守卫段补半句（P3-2）：「`Hint=commitIndex` 的回路语义：leader 收到该 Reject 后
  按 §3.3 回退公式 `want=max(Hint+1, match+1)` 从 **commitIndex+1** 起重探——已提交前缀
  天然被 match+1 下界保住，回路不会试图重写已提交区。」
- §3.7 补一句（P3-3）：「**非 voter 不竞选**：Tick 的选举分支在 `!voters[s.id]` 时直接返回
  （不 startPreVote、不重发、不改 role/term、不发消息）。覆盖 Remove-self/Remove 他节点
  append 未提交的窗口（removed 尚未置位）；对照 dragonboat nonLeaderTick 的
  !selfRemoved()（raft.go:594）。」

## 没做/没验证的

- P3-2 文档本体由 conductor 写（上面只是建议文字）。
- 混合序的另一种排列（已提交冲突在前 + 未提交冲突在后）由既有
  TestCommittedPrefixNotTruncated 的路径覆盖（守卫先命中即整条拒），未另加用例。
- m3/m4/m5 未重跑（T-30T 已判杀，本轮合同只要求 m2/m1'/m6）。

