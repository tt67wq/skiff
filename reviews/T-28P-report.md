pass sha=c45a277dc42b6402e3693b04a1919af6b5c3ed01 exit=0

# T-28P 报告 — 补 T-28 三个断言缺口（只补测试）

## 提交

- 基线：`0b3b3884ad8582d871478f76db92b8b14dbc7129`（skiff-fx2，未 reset）
- 新提交：`c45a277dc42b6402e3693b04a1919af6b5c3ed01`（T-28P，测试 +133 行）
- 生产代码零改动。`git diff --stat 6df4ef5..HEAD`（绿以来全部改动）：

```
 internal/raft/raft_a_test.go |  54 +++++++++++++++++++
 internal/raft/raft_b_test.go |  40 ++++++++++++++
 internal/raft/raft_c_test.go |  39 ++++++++++++++
 reviews/T-28-impl-report.md  | 123 +++++++++++++++++++++++++++++++++++++++++++
 4 files changed, 256 insertions(+)
```

（T-28P 本身只动三个 `_test.go`；impl-report 是基线里 T-28 的报告提交。）

## 缺口 1（变异 b）— TestHintBackoff

补断言（raft_b_test.go:131-171）：原场景结束后另起干净集群，真实复制确认
`match=m`（≥2，两条 propose + 20 tick），再喂**同 term** 的
`AppendEntriesResp{Reject:true, Hint:m-2}`：
- `pvC.Match == m`（match 不回退，:166）
- `pvC.Next == m+1`（**精确等值**，真触发 clamp 分支，:169）

kill 证据（/tmp/t28p-mut，删 `if p.match+1 > want { want = p.match + 1 }` 三行）：
```
go test ./internal/raft -run '^(19 名)$' -count=1 -v
--- FAIL: TestHintBackoff (0.00s)
    raft_b_test.go:169: Hint<match not clamped to match+1: next=2 want=4 (hint=1 match=3)
```

## 缺口 2（变异 e）— TestPreVoteRejectsStaleNode

补断言（raft_a_test.go:168-222）：隔离一个 follower（`tr.Stop()` 断心跳来源），
`Tick(now+1000)` 让选举计时器**真正过期**（角色到 PreCandidate，判活短路失效），再喂 PreVote：
- 同 LogTerm、LogIndex=m-1（旧日志）→ `Reject == true`（:205）
- LogTerm-1、LogIndex 更大（低 term 旧日志）→ `Reject == true`（:211）
- **对照组**：同 LogTerm、LogIndex=m（不旧）→ `Reject == false`（:217，证明 agree 路是通的）
- 接收方 term 不被 PreVote 改变（I8 顺带断言）

kill 证据（删 `&& s.logUpToDate(msg.LogTerm, msg.LogIndex)`）：
```
--- FAIL: TestPreVoteRejectsStaleNode (0.00s)
    raft_a_test.go:205: expired-timer receiver granted stale-log PreVote: &{... Reject:false ...} (fLast=2)
```

## 缺口 3（变异 h）— TestReadIndexCancel

补白盒断言（同包直接访问 `s.readQueue`/`s.reads`，raft_c_test.go:262-320）：
- cancel 前 `len(readQueue) == len(reads)`（:266，确认读确实在队列里）
- cancel 111（排队中读）后 `q == m == 1`（:270，**精确计数**，残留立刻可见）
- 幂等二次 cancel 后 `q == m`（:274）
- cancel 222 全清后 `q == 0 && m == 0`（:296）
- cancel 未知 ctx 999 后 `q == m`（:300）
- cancel 后新读 333：入队时 `q == m == 1`（:307），白盒喂一条 quorum ack 放行后
  `PendingReads()==0 && q==0`（:312），且 ready 里有 ctx=333（残留不会复活/漏放）

kill 证据（`CancelReadIndex` 改成只 `delete(s.reads, ctx)`）：
```
--- FAIL: TestReadIndexCancel (0.00s)
    raft_c_test.go:270: cancel left queue residue: q=2 m=1
```

## 验收（逐字照跑，/tmp/t28p-mut 干净副本，三个变异均已还原）

19/19 `--- PASS`；`gofmt -l internal/raft` 空；`go vet ./internal/raft` exit 0；
`go test ./... -race -count=1` 全 ok：

```
ok  	github.com/tt67wq/skiff/internal/codec	1.421s
ok  	github.com/tt67wq/skiff/internal/fileutil	1.528s
ok  	github.com/tt67wq/skiff/internal/meta	1.494s
ok  	github.com/tt67wq/skiff/internal/raft	1.399s
ok  	github.com/tt67wq/skiff/internal/snapshot	1.569s
?   	github.com/tt67wq/skiff/internal/storage	[no test files]
ok  	github.com/tt67wq/skiff/internal/storage/memstore	1.846s
ok  	github.com/tt67wq/skiff/internal/transport	1.978s
ok  	github.com/tt67wq/skiff/internal/transport/fault	1.902s
ok  	github.com/tt67wq/skiff/internal/transport/mem	2.024s
ok  	github.com/tt67wq/skiff/internal/wal	17.220s
ok  	github.com/tt67wq/skiff/internal/wire	2.089s
ACC_EXIT=0
```

稳定性：三个补强测试 `-count=3` 全 PASS；raft 全包 `-count=5` ok（真实工作树）。
19 个测试名字未变；既有断言未弱化（只增不删）。

