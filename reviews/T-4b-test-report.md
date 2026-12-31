pass sha=2c7bb848f47d55dbd63a8140819e6c21425f7ef5 exit=0

# T-4bT — T-4b 测试签核报告

被测分支：`skiff-fx1`，被测 SHA：`2c7bb848f47d55dbd63a8140819e6c21425f7ef5`（绿，"fix: write-before-delete for marker migration and resetTo; document truncate crash window"）。
红提交：`acb95868c89d7d4a1af64ad576efa510b4576678`。
执行方式：本分支按契约 `git fetch origin && git reset --hard origin/main` 对齐到 `b43ce90`（此前交付均已在 main，reset 无损失）；被测代码在临时分离 worktree `/tmp/t4b-test`（skiff-fx1）与 `/tmp/t4b-red`（acb9586）运行，未 checkout 他人分支，未改任何代码/测试/验收命令。

## 1. 核对 SHA

```
$ git rev-parse skiff-fx1
2c7bb848f47d55dbd63a8140819e6c21425f7ef5
```

与预期 `2c7bb84` 一致；`/tmp/t4b-test` 内 `git rev-parse HEAD` 同为该完整 SHA。exit 0。

## 2. 红签复核（/tmp/t4b-red @ acb9586）

```
$ git worktree add --detach /tmp/t4b-red acb9586
$ go test ./internal/wal -run '^TestCompactBeforeMarkerMigrationCrashKeepsMarker$|^TestResetToCrashKeepsMarker$|^TestTruncateAfterPartialDeleteCrashKeepsConsistentState$' -count=1 -v
```

exit code = **1**。结果与契约预期**完全一致**：

```
--- FAIL: TestCompactBeforeMarkerMigrationCrashKeepsMarker (0.14s)
    t4b_red_test.go:175: blocked-migration: Term(100) = 0, storage: entry compacted; want 5, nil (marker must survive)
--- FAIL: TestResetToCrashKeepsMarker (0.07s)
    t4b_red_test.go:314: reset: operation succeeded despite the blocked marker segment
--- PASS: TestTruncateAfterPartialDeleteCrashKeepsConsistentState (0.06s)
FAIL	github.com/tt67wq/skiff/internal/wal	0.406s
```

两个崩溃窗口测试在 red 上 FAIL（红签成立）；`TestTruncateAfterPartialDeleteCrashKeepsConsistentState` 为行为钉住型，在 red 上即 PASS，按契约如实记录，**不视为红签失败**。

## 3. 验收命令（逐字照跑，/tmp/t4b-test，两遍）

```bash
test $(go test ./internal/wal -run '^TestCompactBeforeMarkerMigrationCrashKeepsMarker$|^TestResetToCrashKeepsMarker$|^TestTruncateAfterPartialDeleteCrashKeepsConsistentState$' -count=1 -v | grep -c '^--- PASS') -eq 3 && go test ./... -race -count=1
```

- 第一遍 exit code = **0**：`go test ./... -race -count=1` 全 ok（codec 1.376s / fileutil 1.550s / meta 1.495s / snapshot 1.573s / memstore 1.389s / wal 11.750s；storage 无测试文件）。
- 第二遍 exit code = **0**：全 ok（wal 11.560s，其余 1.2–1.4s）。两遍均绿，无 flaky。
- 三个目标测试单独 -v 复核（exit 0）：

```
--- PASS: TestCompactBeforeMarkerMigrationCrashKeepsMarker (0.26s)
--- PASS: TestResetToCrashKeepsMarker (0.15s)
--- PASS: TestTruncateAfterPartialDeleteCrashKeepsConsistentState (0.06s)
ok  	github.com/tt67wq/skiff/internal/wal	0.601s
```

## 4. 规范检查（/tmp/t4b-test）

| 命令 | 结果 | exit code |
|---|---|---|
| `gofmt -l .` | 无输出（干净） | 0 |
| `go vet ./...` | 无输出（通过） | 0 |
| `go test ./... -count=1`（不带 race） | 全部 ok（wal 10.702s，其余 <0.6s） | 0 |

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

红签成立（acb9586 上两个崩溃窗口测试 FAIL、钉住型测试按预期 PASS）→ 绿签成立（2c7bb84 三测试全 PASS），验收命令两遍 exit 0，规范检查全过。**签核通过**。

临时 worktree `/tmp/t4b-test`、`/tmp/t4b-red` 已在完成检查后移除；本分支相对 base `b43ce90` 的 diff 仅 `reviews/T-4b-test-report.md`。

