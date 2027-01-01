pass sha=8309e5ff6aa8343d183e849f0c13144b2f995881 exit=0

# T-28F 报告 — 修 T-28R 评审 2 P1 + 3 P2 + 3 P3

## 提交

- 基线：`a99a8ade4efc1582f6a93dbef347cee9f6c1536e`（未 reset，直接加提交）
- 新提交：`8309e5ff6aa8343d183e849f0c13144b2f995881`（T-28F）
- `git diff --stat a99a8ad..HEAD`：

```
 internal/raft/election.go    |  14 +++-
 internal/raft/membership.go  |  15 ++---
 internal/raft/raft_a_test.go | 108 ++++++++++++++++++++++++++++++
 internal/raft/raft_b_test.go |   3 +-
 internal/raft/raft_c_test.go | 155 +++++++++++++++++++++++++++++++++++++++++++
 internal/raft/readindex.go   |   7 ++
 internal/raft/replication.go |  25 +------
 internal/raft/state.go       |  11 +++
 8 files changed, 304 insertions(+), 34 deletions(-)
```

只含 `internal/raft/` + 本报告；docs 未动（conductor 已改 main `c3d17e9`）。
19 个测试名字不变；生产行数 1855（state 356 / replication 298 / election 267 /
testutil 255 / membership 243 / readindex 168 / commit 95 / snapshot 79 / effect 52 /
logview 42）≤ 2200。

## 逐条修复

### P1-1 ackRead voter 校验
- 改：`readindex.go:112-118` — `reads[ctx]` 命中后加 `if !s.voters[from] { Ignored++; return nil }`。
  `recordRead` 预置的 self-ack 未动。
- 测试（折进 TestReadIndex）：
  (a) `raft_c_test.go:292-298` — 双 follower 停机、读 999 pending 时喂 `From:99` 的
      HeartbeatResp → pending 仍 1、ready 不增；
  (b) `raft_c_test.go:358-391` — 新集群 Remove 3 提交后停余下 follower，读 444 pending
      时喂 `From:3` → 不算 ack（:389）。
- 回退变异（删 voter 校验）：`--- FAIL: TestReadIndex — raft_c_test.go:297: non-voter ack released the read: pending=0 ready=2`

### P1-2 无快照截断回滚用初始 peers
- 改：`state.go:94-95` 新增 `initVoters/initAddrs` 字段；`state.go:150-155` NewState 记录
  peers 副本；`membership.go:91-100` 无快照分支基底 = 初始集合、everRemoved 基底 ∅。
  有快照分支未动。
- 测试（折进 TestMembershipChange，`raft_c_test.go:60-152`）：
  (a) Add 4 提交 → 高 term 冲突条目截掉 → Voters() 不含 4 且数=3（:87,:90）；
  (b) Remove 2 提交 → 截掉 → voter 2 恢复且数=3（:115,:118）；
  (c) 快照基底路径：snap.Config={1,2}+everRemoved{3}，append Add 4 再截掉 → 4 消失、
      基底 {1,2} 保留、3 不复活（:148,:151）。
- 回退变异（基底改回当前成员表）：`--- FAIL: TestMembershipChange — raft_c_test.go:87: truncated Add not rolled back: voters=map[1:true 2:true 3:true 4:true]`

### P2-1 PreVote Term = 当前 term（conductor 裁定按文档）
- 改：`election.go:30`（startPreVote）与 `election.go:253`（resendPreVote）两处
  `s.term + 1` → `s.term`。`stepPreVote` 的 `msg.Term >= s.term` 与 resp 路径核对自洽
  （PreCandidate 期间 s.term 不变；全部既有选举测试仍绿）。
- 测试（折进 TestPreVoteRejectsStaleNode）：
  (a) 字段钉住：resend 路径 `raft_a_test.go:230`、首发路径 :258 都断言
      `Msg.Term == s.term`；
  (b) 接收方 term 领先候选人 1 → Reject（:277）；
  (c) 同 term + 计时过期 + 日志不旧 → 同意（T-28P 已有对照组，保留）。
- 回退变异（两处改回 +1）：`--- FAIL: TestPreVoteRejectsStaleNode — raft_a_test.go:230: PreVote Term=2, want current term 1`

### P2-2 计票 voter 校验
- 改：`election.go:60-64`（stepPreVoteResp）、`election.go:138-142`（stepVoteResp）
  计票前 `!s.voters[msg.From]` → Ignored。
- 测试：(a) `raft_a_test.go:279-287` PreCandidate 喂 From:9 grant → 角色/term 不变；
  (b) `raft_a_test.go:428-469`（折进 TestVotePersistBeforeSend）真 voter PreVote grant
      推到 Candidate 后喂 From:9 的 RequestVoteResp grant → 不得成 Leader（:465）。
- 回退变异（删两处校验）：
  `--- FAIL: TestPreVoteRejectsStaleNode — raft_a_test.go:286: non-voter PreVote grant advanced state: role=2 term=2`
  `--- FAIL: TestVotePersistBeforeSend — raft_a_test.go:465: non-voter RequestVote grant elected the candidate`

### P2-3 Skipf → Fatalf
- 改：`raft_b_test.go:210-213` — setup 失败即 Fatal；注释写明「3 节点 quorum=2：
  leader 自己 + 1 follower match 即多数」。

### P3-2 死代码清理
- `replication.go` 删除零调用者的 `sendProbe`（原 :301-317）；分片循环里无用的
  `to`/`_ = to` 一并删除（原 :93）。

### P3-3 Type 上界注释
- `state.go:214-216` — 注明依赖枚举连续且 ReadIndexResp 最大，wire 加类型需同步改。

### P3-4 分片估算 +32 → +50
- `replication.go:84-86` — `len(Data)+50`，注释「软上限：5 个满宽 uvarint 最坏 50 字节」。

P3-1（testutil 挪子包）按合同不做，testutil.go 包位置未动。

## 验收（逐字照跑，/tmp/t28f-mut 干净副本，全部变异已还原、cmp 与工作树一致）

19/19 `--- PASS`；`gofmt -l internal/raft` 空；`go vet ./internal/raft` exit 0；
`go test ./... -race -count=1` 全 ok：

```
ok  	github.com/tt67wq/skiff/internal/codec	1.421s
ok  	github.com/tt67wq/skiff/internal/fileutil	1.505s
ok  	github.com/tt67wq/skiff/internal/meta	1.477s
ok  	github.com/tt67wq/skiff/internal/raft	1.398s
ok  	github.com/tt67wq/skiff/internal/snapshot	1.593s
?   	github.com/tt67wq/skiff/internal/storage	[no test files]
ok  	github.com/tt67wq/skiff/internal/storage/memstore	1.398s
ok  	github.com/tt67wq/skiff/internal/transport	2.004s
ok  	github.com/tt67wq/skiff/internal/transport/fault	1.492s
ok  	github.com/tt67wq/skiff/internal/transport/mem	2.054s
ok  	github.com/tt67wq/skiff/internal/wal	17.009s
ok  	github.com/tt67wq/skiff/internal/wire	1.645s
ACC_EXIT=0
```

稳定性：raft 全包 `-count=5` ok、`-race -count=3` ok（工作树）。
既有断言未弱化（P2-3 是把 Skip 收紧为 Fatal）。

