pass sha=6c7c1fa5735546436b81423c9a58adf49a78f30e exit=0

# T-5T — T-5 测试签核报告（memstore 对齐）

被测分支：`skiff-fx2`，被测 SHA：`6c7c1fa5735546436b81423c9a58adf49a78f30e`（绿，"fix: memstore Read skips absent indexes like wal (found by differential fuzz); pin with test"）。
红提交：`cae41f3c319fe74f087d6c306b6f4752a926cba7`。
执行方式：本分支按契约 `git fetch origin && git reset --hard origin/main` 对齐到 `3df5ad3`（符合「预期 3df5ad3 或更新」）；被测代码在临时分离 worktree `/tmp/t5t-test`（skiff-fx2）与 `/tmp/t5t-red`（cae41f3）运行，未 checkout 他人分支，未改任何代码/测试/验收命令。

分支安全说明：reset 前检测到本人 T-6 交付（`feb99a8` test + `19a7316` docs，precheck 已 OK、已回报 conductor）尚未合入 main。已先建本地分支 `t6-delivery` 指向 `19a7316` 保留交付，再执行契约要求的 reset，无工作丢失。

## 1. 核对 SHA

```
$ git rev-parse skiff-fx2
6c7c1fa5735546436b81423c9a58adf49a78f30e
```

与预期 `6c7c1fa…` 一致；`/tmp/t5t-test` 内 `git rev-parse HEAD` 同为该完整 SHA。exit 0。

## 2. 红签复核（/tmp/t5t-red @ cae41f3）

```
$ git worktree add --detach /tmp/t5t-red cae41f3
$ go test ./internal/storage/memstore -run '^TestMemLogResetPositionSemantics$|^TestMemStoreNoSharedBacking$' -count=1 -v
```

exit code = **1**，两个顶层测试 FAIL，**恰 5 个子用例 FAIL**（marker-survives-append / truncate-to-pos / compact-clamp-and-marker / log-read-data / snapshot-config），与契约预期一致。输出末 15 行：

```
    --- PASS: TestMemLogResetPositionSemantics/truncate-below-first-not-pos (0.00s)
    --- PASS: TestMemLogResetPositionSemantics/fresh-log (0.00s)
=== RUN   TestMemStoreNoSharedBacking
=== RUN   TestMemStoreNoSharedBacking/log-read-data
    t5_red_test.go:186: stored Data mutated via Read result: got 42, want 9
=== RUN   TestMemStoreNoSharedBacking/snapshot-config
    t5_red_test.go:206: stored Config mutated via Open result: got 99, want 7
=== RUN   TestMemStoreNoSharedBacking/snapshot-open-data
--- FAIL: TestMemStoreNoSharedBacking (0.00s)
    --- FAIL: TestMemStoreNoSharedBacking/log-read-data (0.00s)
    --- FAIL: TestMemStoreNoSharedBacking/snapshot-config (0.00s)
    --- PASS: TestMemStoreNoSharedBacking/snapshot-open-data (0.00s)
FAIL
FAIL	github.com/tt67wq/skiff/internal/storage/memstore	0.375s
FAIL
```

（末 15 行只含 NoSharedBacking 的 2 个 FAIL；ResetPositionSemantics 的 3 个 FAIL 在更早的输出段：
`--- FAIL: .../marker-survives-append`、`--- FAIL: .../truncate-to-pos`、`--- FAIL: .../compact-clamp-and-marker`，
合计 5 个，已完整核对全量输出。）

## 3. 验收命令（逐字照跑，/tmp/t5t-test，两遍）

```bash
test $(go test ./internal/storage/memstore -run '^TestMemLogResetPositionSemantics$|^TestMemStoreNoSharedBacking$' -count=1 -v | grep -c '^--- PASS') -eq 2 && go test ./... -race -count=1
```

- 第一遍 exit code = **0**：`go test ./... -race -count=1` 全 ok（codec 1.398s / fileutil 1.529s / meta 1.489s / snapshot 1.601s / memstore 1.394s / wal 12.709s；storage 无测试文件）。
- 第二遍 exit code = **0**：全 ok（wal 13.469s，其余 1.2–1.4s）。两遍均绿，无 flaky。
- 两个目标测试单独 -v 复核（exit 0）：

```
--- PASS: TestMemLogResetPositionSemantics (0.00s)
--- PASS: TestMemStoreNoSharedBacking (0.00s)
ok  	github.com/tt67wq/skiff/internal/storage/memstore	0.148s
```

## 4. 规范检查（/tmp/t5t-test）

| 命令 | 结果 | exit code |
|---|---|---|
| `gofmt -l .` | 无输出（干净） | 0 |
| `go vet ./...` | 无输出（通过） | 0 |
| `go test ./... -count=1`（不带 race） | 全部 ok（wal 11.904s，其余 <0.6s） | 0 |

## 5. 覆盖率（ISSUE-15 的两个 0% 函数）

```
$ go test ./internal/storage/memstore -coverprofile=/tmp/t5t.cover -covermode=atomic -count=1
ok  	github.com/tt67wq/skiff/internal/storage/memstore	0.385s	coverage: 92.6% of statements
$ go tool cover -func=/tmp/t5t.cover | grep -E 'CompactBefore|FirstIndex|total'
memstore.go:189:	CompactBefore	100.0%
memstore.go:217:	FirstIndex	100.0%
total:	(statements)	92.6%
```

exit 0。T-3 时 `CompactBefore` / `FirstIndex` 均为 0.0%（ISSUE-15），现均 100%；包覆盖率 77.9% → **92.6%**。

## 6. env 指纹

```
$ go version
go version go1.27.0 darwin/arm64
$ go env GOOS GOARCH
darwin
arm64
$ sysctl -n machdep.cpu.brand_string
Apple M4 Pro
```

## 结论

红签成立（cae41f3 上恰 5 个子用例 FAIL）→ 绿签成立（6c7c1fa 全 PASS），验收命令两遍 exit 0，规范检查全过，ISSUE-15 覆盖点闭合。**签核通过**。

临时 worktree `/tmp/t5t-test`、`/tmp/t5t-red` 已在完成检查后移除；本分支相对 base `3df5ad3` 的 diff 仅 `reviews/T-5-test-report.md`。

