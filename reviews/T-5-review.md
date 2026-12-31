pass sha=6c7c1fa

# T-5R — 评审 T-5（memstore 对齐）

- 评审人：skiff-fx1
- 被审：`skiff-fx2` tip `6c7c1fa`（红 `cae41f3` → 绿 `ab86ab1` → 后续 `6c7c1fa`），base main `e2fec4a`；wal 准绳 `6f76032`（已并入 base）
- diff 与契约一致：`memstore.go` +38/-3、`t5_red_test.go` +241（新增）、`t5_coverage_test.go` +186（新增）；`memstore_test.go` 零改动
- 结论：**pass**。无 P0/P1。1 个 P3 备注（存量注释问题，非本次引入）。

## 必须核对项逐条结论

### 1. ISSUE-1 关闭 ✓（差分实证）

同一序列同时跑真 wal（`wal.Open`，SegmentSize 默认与 200 两种）与 memstore，逐步对比 `Last`/`FirstIndex`/`Term(0..last+2)`/`Read`（`/tmp/t5-review` 探针 `TestProbeContractSequences` + `TestProbeDiffWalMem`）：

| 契约序列 | wal 与 memstore 一致的结果 |
|---|---|
| Reset(5,2)→Append(6,7)→Term(5) | (2,nil) 两边一致 |
| …→Read(5,7) / Read(6,7) | ErrCompacted / 2 条，两边一致 |
| …→TruncateAfter(5) | nil；Last=(5,2,true) First=6，两边一致（memstore 走 `Reset(last,term)` 快路径，与 wal resetTo 语义相同） |
| …→Append(6,4)→CompactBefore(7)→Term(5)/Term(6) | (2,nil)/(4,nil)，marker 在 compact 后仍可答，两边一致 |
| Reset(0,0)（hasPosMarker=false）| Last=(0,0,true) First=1；Term(0)=(0,nil)（index==lastIndex 分支）；Append(1) 后 Term(0)=ErrCompacted，两边一致 |
| TruncateAfter(0)（清 marker）| Last=(0,0,true) First=1；Term(0)=(0,nil)；旧 pos Term(5)=ErrNotFound；Append(1,9) 正常，两边一致 |
| marker-only + CompactBefore(100)（钳制）| First=5；Read(5,5)=(0,nil)；Term(5)=(2,nil)，两边一致（含 T-4b 时代 Read 分歧点，现已对齐） |
| Term 越界/hasPosition | fresh log Term(0)/Term(1)=ErrNotFound；>last=ErrNotFound；<first=ErrCompacted，无回归 |

随机差分 fuzz：30 种子 × 120 步（Append/Truncate/Compact/Reset 含 (0,0)/Sync 混合），每步全量对比 Last/FirstIndex/Term(0..last+2)/3 组随机 Read——**零分歧**（9.7s）。

### 2. ISSUE-6 关闭 ✓（输出侧 + 输入侧都查了）

- `Read` Data 深拷贝（memstore.go:119）、`Snapshot.Open` Config+data 深拷贝（:272-275）、`List` Config 深拷贝（:292）——红测试 `TestMemStoreNoSharedBacking` 三个子用例钉住，绿全 PASS。
- **输入侧**（契约要求检查的潜在漏点）：`Save` 克隆调用方 Config（:260 `m.Config = append([]byte(nil),...)`，base 已有）且 fn 写进独立 buffer；`Append` 克隆 Data（base 已有）。探针 `TestProbeSaveInputClone`：Save/Append 后改调用方缓冲，存储内容不变——**无漏点**。

### 3. ISSUE-15 关闭 ✓

`go tool cover -func`：`CompactBefore` 100.0%、`FirstIndex` 100.0%（原 0%），包总覆盖 92.6%。`FailTruncN`（TestMemLogFailTruncHook）、`Snapshot.FailSaveN`、`Meta.FailSaveN` 各有用例，且都断言注入失败不改状态。

### 4. ISSUE-30（契约外新行为）判定：正确 ✓

- (a) 与 wal 真一致：wal.Read 逐记录解码后按 index 过滤，从不返回 ErrNotFound；memstore 改为跳过缺 index 后，差分 fuzz 30×120 步零分歧（见上）。`Reset(0,0)+CompactBefore(b)` 的 firstIndex=0 边界由 `TestMemLogReadSkipsAbsentIndex` 钉住。
- (b) 无依赖旧语义者：全仓 grep，memstore 包外零调用（L2+ 尚未落地）；所有 `ErrNotFound` 测试断言都在 `Term` 上，无 Read 依赖。
- (c) 文档：`types.go` 的 Read 注释只承诺 ErrCompacted 与 clamp，从未承诺 ErrNotFound；docs/L1.md §2 同样。**无需改注释**，不构成 issue。行为本身正确，不判 fail。

### 5. 红签 ✓

- `cae41f3` 上 `go test -run 'TestMemLogResetPositionSemantics|TestMemStoreNoSharedBacking'` exit 1，5 个子用例 FAIL（marker-survives-append / truncate-to-pos / compact-clamp-and-marker / log-read-data / snapshot-config），失败原因与 ISSUE-1/6 记载吻合。
- 绿 `6c7c1fa` 上两测试全部子用例 PASS（7+3）；新增 7 个测试函数全 PASS。
- `git diff e2fec4a..6c7c1fa -- memstore_test.go` 为空；`git diff cae41f3..6c7c1fa -- t5_red_test.go` 为空——既有断言与红测试均未被动过。

### 6. 回归 ✓（在 skiff-fx2 worktree 自跑）

- `gofmt -l .` 无输出；`go vet ./...` exit 0；`go test ./... -race -count=1` 全 ok（wal 23.3s）。

## 发现（非阻塞）

### P3-1 `Snapshot.FailSaveN` 注释与行为不符（存量，非 T-5 引入）

- 位置：`internal/storage/memstore/memstore.go:232`「fail after writing part of the data」vs :248-251（在 fn 执行前就返回 ErrInjected）。
- 实证：`TestProbeFailSaveComment`：FailSaveN=1 时 fn 未被调用。T-1 P3-4 已记录同问题；T-5 未修也未使其变差，不属本次范围。建议随后续 memstore 任务把注释改准确（或让钩子在 fn 写入部分后失败，以支持「写一半」测试）。
- 另注：`TruncateAfter` 内 `l.Reset(last, term)` 忽略返回值（memstore.Reset 恒 nil，当前无害）；若将来 Reset 加故障钩子需回查此处。一并记为 P3 建议。

## 我跑了什么命令、结果如何

1. `git fetch origin && git reset --hard origin/main` → `4521196`（e2fec4a + ISSUE-30 docs，符合预期 base）。
2. `git worktree add --detach /tmp/t5-review skiff-fx2`（6c7c1fa）、`git worktree add --detach /tmp/t5-red cae41f3`。
3. `git diff e2fec4a..6c7c1fa --stat` → 3 文件 +462/-3，与契约一致；`memstore_test.go`、`t5_red_test.go` 红后零改动。
4. 红：`/tmp/t5-red` 上两测试 exit 1（5 子用例 FAIL，输出见 §5）。
5. 绿：`/tmp/t5-review` 上 `gofmt -l .` 干净、`go vet ./...` 通过、`go test ./... -race -count=1` 全 ok、7 个新测试 `-v` 全 PASS。
6. 覆盖率：`go test -coverprofile` + `go tool cover -func` → CompactBefore/FirstIndex 100%、包 92.6%。
7. 探针（写在 /tmp/t5-review worktree，被审仓库本体零改动）：`TestProbeContractSequences`（4 组契约序列差分）、`TestProbeDiffWalMem`（30 种子×120 步随机差分）、`TestProbeSaveInputClone`、`TestProbeFailSaveComment` 全 PASS。
8. 清理：探针文件删除、`git worktree remove --force /tmp/t5-review /tmp/t5-red`。
9. 机械预检：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-5R` → 结果一行附回报。

