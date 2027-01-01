T-30P done

# T-30P 报告 — 补「已提交前缀 + 未提交尾部」场景，杀存活变异 m2

## 提交

- 基线：`e717e7a9deac696b2ff8b89774f1478765138beb`（未 reset，`git status` 干净后直接加提交）
- 新提交：`36f29c8c6bd4d59baff5f73e34427789d549c2a2`（T-30P）
- `git diff --stat e717e7a..HEAD`（不含本报告）：

```
 internal/raft/raft_d_test.go | 73 ++++++++++++++++++++++++++++++++++++++++++++
 1 file changed, 73 insertions(+)
```

只加测试；生产代码零改动；3 个验收用例名字与个数不动，验收正则原样。

## 改动

`internal/raft/raft_d_test.go:96-168` — `TestCommittedPrefixNotTruncated` 第三段：

- **构造未提交尾部**：4 voter 集群（quorum=3），选主后 Stop 两个 follower，leader 提议
  `u1`/`u2` → 剩余 follower 收到条目但永远凑不齐多数 ⇒ `LastIndex=3 > commitIndex=1`
  （setup 断言 `tc>0 && tl>tc`，:127）。
- **边界攻击**：prev=`tc-1` 匹配、冲突条目恰在 `e.Index == tc`（已提交边界）、Term+5，
  与既有两个攻击用例同形。
- **断言**：
  - `Reject == true`、`Term` 回显 `msg.Term`（:151,:154）；
  - **`resp.Hint == commitIndex` 且 setup 已钉 `commitIndex < LastIndex()`**（:158-160，
    杀 m2 的关键——两值在该场景下必然不同）；
  - 零副作用：无 TruncateAfter/Persist/Commit/Apply/Reset（:141）、边界条目 term 未变
    （:162）、commitIndex 与 LastIndex 均未变（:165）。

## m2 变异自证（/tmp/t30p-mut，git archive 干净副本 + 新测试）

改 `replication.go` 守卫 `Hint: s.commitIndex` → `Hint: s.log.LastIndex()`（1 行）：

```
go test ./internal/raft -count=1
--- FAIL: TestCommittedPrefixNotTruncated (0.00s)
    raft_d_test.go:163: guard Hint=3, want commitIndex=1 (LastIndex=3)
```

Hint=3（LastIndex）≠ 1（commitIndex），数值分离清晰。还原后整包 `ok`（0.376s）。

## 验收（逐字照跑，/tmp/t30p-acc git archive 干净副本）

19/19 旧用例 + 3/3 新用例 PASS；gofmt 空；go vet exit 0；全仓 -race 全 ok：

```
ok  	github.com/tt67wq/skiff/internal/codec	1.428s
ok  	github.com/tt67wq/skiff/internal/fileutil	1.551s
ok  	github.com/tt67wq/skiff/internal/meta	1.501s
ok  	github.com/tt67wq/skiff/internal/raft	1.410s
ok  	github.com/tt67wq/skiff/internal/snapshot	1.599s
?   	github.com/tt67wq/skiff/internal/storage	[no test files]
ok  	github.com/tt67wq/skiff/internal/storage/memstore	1.402s
ok  	github.com/tt67wq/skiff/internal/transport	2.051s
ok  	github.com/tt67wq/skiff/internal/transport/fault	1.537s
ok  	github.com/tt67wq/skiff/internal/transport/mem	1.581s
ok  	github.com/tt67wq/skiff/internal/wal	17.312s
ok  	github.com/tt67wq/skiff/internal/wire	1.687s
ACC_EXIT=0
```

稳定性：raft 全包 `-count=5` ok（工作树）。既有断言零改动。

## 没做/没验证的

- m1/m3/m4/m5 本轮未重跑（T-30T 已判全杀，本轮只针对 m2）。
- 生产代码未动，无实现侧验证需求。

