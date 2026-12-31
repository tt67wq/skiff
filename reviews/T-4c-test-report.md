pass sha=6f76032791bcca40e60b16f0e726bcf6e25e058e exit=0

# T-4cT — T-4c 测试签核报告

被测分支：`skiff-fx1`，被测 SHA：`6f76032791bcca40e60b16f0e726bcf6e25e058e`（绿，"fix: cross-segment marker supersede in recovery; idempotent reset cleanup with broken-state policy"）。
红提交：`eaaf8ad2dbd0e5580f2d9cc93431fb4def165d2d`。
执行方式：本分支按契约 `git fetch origin && git reset --hard origin/main` 对齐到 `bf66e09`（此前交付均已在 main，reset 无损失）；被测代码在临时分离 worktree `/tmp/t4c-test`（skiff-fx1）与 `/tmp/t4c-red`（eaaf8ad）运行，未 checkout 他人分支，未改任何代码/测试/验收命令。

## 1. 核对 SHA

```
$ git rev-parse skiff-fx1
6f76032791bcca40e60b16f0e726bcf6e25e058e
```

与预期 `6f76032` 一致；`/tmp/t4c-test` 内 `git rev-parse HEAD` 同为该完整 SHA。exit 0。

## 2. 红签复核（/tmp/t4c-red @ eaaf8ad）

```
$ git worktree add --detach /tmp/t4c-red eaaf8ad
$ go test ./internal/wal -run '^TestResetToMidStateOverlapResolvedAcrossSegments$|^TestResetToDeleteFailureIsConsistentAfterReopen$' -count=1 -v
```

exit code = **1**，两个测试含全部 4 个子测试**全 FAIL**，与契约预期一致。输出末 15 行：

```
    t4c_red_test.go:137: Term(11) = 1, <nil>; want 6, nil
--- FAIL: TestResetToMidStateOverlapResolvedAcrossSegments (0.10s)
    --- FAIL: TestResetToMidStateOverlapResolvedAcrossSegments/trunc-to-pos (0.06s)
    --- FAIL: TestResetToMidStateOverlapResolvedAcrossSegments/reset-low-index (0.04s)
=== RUN   TestResetToDeleteFailureIsConsistentAfterReopen
=== RUN   TestResetToDeleteFailureIsConsistentAfterReopen/missing-segment-idempotent
    t4c_red_test.go:187: Reset with an already-deleted segment: remove .../000001.seg: no such file or directory; want idempotent success
=== RUN   TestResetToDeleteFailureIsConsistentAfterReopen/delete-error-broken-then-reopen
    t4c_red_test.go:230: Sync succeeded on a broken Log
--- FAIL: TestResetToDeleteFailureIsConsistentAfterReopen (0.07s)
    --- FAIL: TestResetToDeleteFailureIsConsistentAfterReopen/missing-segment-idempotent (0.03s)
    --- FAIL: TestResetToDeleteFailureIsConsistentAfterReopen/delete-error-broken-then-reopen (0.04s)
FAIL
FAIL	github.com/tt67wq/skiff/internal/wal	0.329s
FAIL
```

（第 7 行的临时目录路径为节省篇幅略写为 `...`，其余原样。）

## 3. 验收命令（逐字照跑，/tmp/t4c-test，两遍）

```bash
test $(go test ./internal/wal -run '^TestResetToMidStateOverlapResolvedAcrossSegments$|^TestResetToDeleteFailureIsConsistentAfterReopen$' -count=1 -v | grep -c '^--- PASS') -eq 2 && go test ./... -race -count=1
```

- 第一遍 exit code = **0**：`go test ./... -race -count=1` 全 ok（codec 1.407s / fileutil 1.535s / meta 1.447s / snapshot 1.602s / memstore 1.412s / wal 22.681s；storage 无测试文件）。
- 第二遍 exit code = **0**：全 ok（wal 12.133s，其余 1.2–1.4s）。两遍均绿，无 flaky。
- 两个目标测试单独 -v 复核（exit 0），顶层与子测试全 PASS：

```
--- PASS: TestResetToMidStateOverlapResolvedAcrossSegments (0.11s)
    --- PASS: TestResetToMidStateOverlapResolvedAcrossSegments/trunc-to-pos (0.05s)
    --- PASS: TestResetToMidStateOverlapResolvedAcrossSegments/reset-low-index (0.05s)
--- PASS: TestResetToDeleteFailureIsConsistentAfterReopen (0.09s)
    --- PASS: TestResetToDeleteFailureIsConsistentAfterReopen/missing-segment-idempotent (0.04s)
    --- PASS: TestResetToDeleteFailureIsConsistentAfterReopen/delete-error-broken-then-reopen (0.05s)
ok  	github.com/tt67wq/skiff/internal/wal	0.376s
```

## 4. 规范检查（/tmp/t4c-test）

| 命令 | 结果 | exit code |
|---|---|---|
| `gofmt -l .` | 无输出（干净） | 0 |
| `go vet ./...` | 无输出（通过） | 0 |
| `go test ./... -count=1`（不带 race） | 全部 ok（wal 11.560s，其余 <0.7s） | 0 |

## 5. env 指纹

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

红签成立（eaaf8ad 上两个测试含 4 个子测试全 FAIL）→ 绿签成立（6f76032 全 PASS），验收命令两遍 exit 0，规范检查全过。**签核通过**。

临时 worktree `/tmp/t4c-test`、`/tmp/t4c-red` 已在完成检查后移除；本分支相对 base `bf66e09` 的 diff 仅 `reviews/T-4c-test-report.md`。

