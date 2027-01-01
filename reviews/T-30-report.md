T-30 done

# T-30 报告 — ISSUE-46 已提交前缀 Reject 守卫 + ISSUE-47/A-3 self 票证实并修复

## 提交链（基线 b5df7fd，reset 后直接加提交）

- red：`afb75118f8fd6ae2cfba621f687c38fb2dc4e7d4` — 只加 `internal/raft/raft_d_test.go`（3 个新用例），实现未动
- green：`d9faf3cdcb41c1863a962e9c8946da72f12bb42f` — 实现修复 + 既有用例场景适配（见下）
- `git diff --stat b5df7fd..HEAD`（不含本报告）：

```
 internal/raft/commit.go      |  14 ++-
 internal/raft/raft_c_test.go |  34 +++---
 internal/raft/raft_d_test.go | 257 +++++++++++++++++++++++++++++++++++++++++++
 internal/raft/readindex.go   |   8 +-
 internal/raft/replication.go |  12 ++
 5 files changed, 309 insertions(+), 16 deletions(-)
```

只动 `internal/raft/` + 本报告；docs/issues/PLAN/其它包未动。

## 任务 1 — ISSUE-46（A-1/A-2）：Reject 形态守卫

- 改：`replication.go:170-181`（stepAppendEntries 条目分类循环内）——
  `e.Index <= last` 且非幂等匹配（term 不同或 Term 报错）时，若 `e.Index <= s.commitIndex`
  → 整条拒绝：`AppendEntriesResp{Term: respTerm（沿用日志不匹配类回显 msg.Term 约定）,
  Reject: true, Hint: s.commitIndex}`，`stats.Rejected++`，零副作用
  （无 TruncateAfter/Persist/Commit/Apply/Reset，不调 applyMembershipOnAppend）。
  `e.Index > commitIndex` 的冲突截断路径原样保留。
- 对照 dragonboat `logentry.go:293-295`（conflictIndex<=committed panic）与 `:307-309`
  （append 越 committed panic）：同一防线，skiff 按 §2.1 用拒绝替代 panic。
- A-2 自动关闭：已提交 ConfigChange 的覆盖同样落入该守卫（TestCommittedConfigNotRolledBack
  用 committed Remove 3 验证——截断会复活节点 3 / 丢 everRemoved，守卫挡住）。

## 任务 2 — ISSUE-47 / A-3：**证实**

红证据（red commit `afb7511` 上跑）：

```
go test ./internal/raft -run '^(TestCommittedPrefixNotTruncated|TestCommittedConfigNotRolledBack|TestRemoveSelfSelfVoteExcluded)$' -count=1 -v
    raft_d_test.go:53: committed-prefix attack produced side effect: kind=2
--- FAIL: TestCommittedPrefixNotTruncated (0.00s)
    raft_d_test.go:131: committed-config attack produced side effect: kind=2
--- FAIL: TestCommittedConfigNotRolledBack (0.00s)
    raft_d_test.go:206: A-3 confirmed (commit): cc 3 committed with self vote + 1 ack (commit=3)
--- FAIL: TestRemoveSelfSelfVoteExcluded (0.00s)
```

A-3 实锤：Remove-self append 后（voters={2,3}、quorum=2、role 仍 Leader），隔离节点 3，
仅凭 leader 自票 + 节点 2 的 ack，cc 条目就提交了（commit=3=ccIdx）。
green 后终版测试对 red 实现复跑仍全 FAIL（终版测试在 green 中有场景微调，见下；
red 实现 + 终版测试的复核输出与上面同形，行号 53/141/225）。

修复两处（`voters[s.id]` 为真时行为完全不变）：
- `commit.go:20-33`：`maybeCommitLeader` 的 self=lastIndex 项只在 `s.voters[s.id]` 时计入；
  并加 `len(matches) < quorum` 保护（voters={2,3} 时 progress 2 项、quorum=2，索引合法）。
- `readindex.go:55-60`：`recordRead` 的 self-ack 预置只在 `s.voters[s.id]` 时写入。

窗口内断言（TestRemoveSelfSelfVoteExcluded，raft_d_test.go:184-249）：
(a) cc 不得提交（30 tick 后 commit < ccIdx）；
(b) ready 读（ctx 7001）与排队读（白盒置 readOnlyCommitted=false，ctx 7002）都不得
    产出 ReadyToRead，两读保持 pending。

## 测试

新增（raft_d_test.go，名字精确）：
- `TestCommittedPrefixNotTruncated`（:13）：3 节点提交 noop+2 条 → 伪造 Term+5、prev 匹配的
  覆盖消息 → Reject/回显 Term/Hint=commitIndex、零副作用、term/commit/长度不变、
  重选后正常复制仍工作。
- `TestCommittedConfigNotRolledBack`（:104）：committed Remove 3 → 同法覆盖 → Reject、
  voter 3 不复活、everRemoved{3} 保留、cc 条目 term 未变、重选后复制正常。
- `TestRemoveSelfSelfVoteExcluded`（:184）：上节。

既有用例适配（不弱化断言，报告披露）：
- `raft_c_test.go` TestMembershipChange 的 T-28F P1-2 (a)/(b) 两段：原场景是
  「**已提交** Add/Remove 被截断后回滚」——T-30 守卫使该输入被整条拒绝（这正是 ISSUE-46
  的要求），原断言与新守卫语义直接冲突。改为「**未提交**（隔离 follower 后 append）的
  Add/Remove 被截断后回滚」，回滚断言原样保留（voters 不含 4 / voter 2 恢复 / 数=3）；
  已提交场景的覆盖由新用例 TestCommittedConfigNotRolledBack 承接。
  setup 断言从「已提交」改为「append 生效且未提交」，检查强度不降。
- 其余 19 个既有用例零改动、全绿。

## 验收（逐字照跑，/tmp/t30-acc 干净副本）

19/19 旧用例 PASS + 3/3 新用例 PASS + gofmt 空 + go vet exit 0 + 全仓 -race：

```
ok  	github.com/tt67wq/skiff/internal/codec	1.358s
ok  	github.com/tt67wq/skiff/internal/fileutil	1.481s
ok  	github.com/tt67wq/skiff/internal/meta	1.482s
ok  	github.com/tt67wq/skiff/internal/raft	1.381s
ok  	github.com/tt67wq/skiff/internal/snapshot	1.513s
?   	github.com/tt67wq/skiff/internal/storage	[no test files]
ok  	github.com/tt67wq/skiff/internal/storage/memstore	1.393s
ok  	github.com/tt67wq/skiff/internal/transport	1.930s
ok  	github.com/tt67wq/skiff/internal/transport/fault	1.428s
ok  	github.com/tt67wq/skiff/internal/transport/mem	1.562s
ok  	github.com/tt67wq/skiff/internal/wal	16.836s
ok  	github.com/tt67wq/skiff/internal/wire	1.629s
ACC_EXIT=0
```

稳定性：raft 全包 `-count=5` ok、`-race -count=3` ok（工作树）。

## 对 docs/L3.md 的文字建议（不改 docs）

- §3.3 追加：「**已提交前缀不可截断**：分类循环中 `e.Index <= commitIndex` 且非幂等匹配
  → 整条 AppendEntries 拒绝（Reject=true，Hint=commitIndex，Term 按日志不匹配类回显约定），
  零副作用。对正常 leader 不可达（选举限制），是非法输入防线；dragonboat 对应双 panic
  （logentry.go:293-295/:307-309），skiff 按 §2.1 拒绝替代。」
- §3.7 dying 段追加：「Remove-self append 即把自己移出 voters，但 removed 等提交才置位。
  窗口内 leader **self 不计票**：maybeCommitLeader 的 self 项与 recordRead 的 self-ack
  预置都先查 `voters[s.id]`（A-3 已证实并修复，T-30）。已提交配置条目不可被截断回滚
  （由 §3.3 守卫自动挡掉）。」

## 没做/没验证的

- ISSUE-48（A-4 KE 计时器）本轮不动，按用户指示先记账。
- P3-1（testutil 挪子包）仍为跟进 ISSUE，未动。
- `Propose` 在 dying 窗口仍被接受（只查 removed）——ISSUE-47 (a) 提到的现象本轮未改
  （合同只要求修 self 计票两处；提议入口收紧留 conductor 裁定）。

