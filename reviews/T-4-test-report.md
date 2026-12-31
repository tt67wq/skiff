pass sha=61f3400a7a2215cd90db0878635b0e0597c945b6 exit=0

# T-4T — T-4 测试签核报告

被测分支：`skiff-fx1`，被测 SHA：`61f3400a7a2215cd90db0878635b0e0597c945b6`（绿），红提交 `3bdeee62c833d7e2890cb5eb8410c56529b2ef94`。
执行方式：本分支已按契约 `git fetch origin && git reset --hard origin/main` 对齐到 `17b8e5c`（本人 T-3 交付已合入 main，reset 无损失）；被测代码在临时分离 worktree `/tmp/t4-test`（skiff-fx1）与 `/tmp/t4-red`（3bdeee6）中运行，未 checkout 他人分支，未改任何代码/测试/验收命令。

## 1. 核对 SHA

```
$ git rev-parse skiff-fx1
61f3400a7a2215cd90db0878635b0e0597c945b6
```

与预期 `61f3400` 一致。`/tmp/t4-test` 内 `git rev-parse HEAD` 同为该完整 SHA。exit 0。

## 2. 红签复核（/tmp/t4-red @ 3bdeee6）

```
$ git worktree add --detach /tmp/t4-red 3bdeee6
$ go test ./internal/wal -run '^TestTruncateRewriteTornPayloadKeepsPrefix$|^TestTruncateAfterPosMarkerCompacted$|^TestCompactBeforeKeepsPosMarkerAcrossRestart$' -count=1 -v
```

exit code = **1**，三个测试全部 FAIL（红签成立）。输出末几行：

```
=== RUN   TestTruncateRewriteTornPayloadKeepsPrefix
    t4_red_test.go:129: cut=15/oldlen: Last=(0,_,false); the synced prefix 1..5 was lost
--- FAIL: TestTruncateRewriteTornPayloadKeepsPrefix (0.02s)
=== RUN   TestCompactBeforeKeepsPosMarkerAcrossRestart
    t4_red_test.go:197: Term(100) after restart = 0, storage: entry compacted; want 5, nil
--- FAIL: TestCompactBeforeKeepsPosMarkerAcrossRestart (0.04s)
=== RUN   TestTruncateAfterPosMarkerCompacted
    t4_red_test.go:236: FirstIndex = 18, want 6
--- FAIL: TestTruncateAfterPosMarkerCompacted (0.02s)
FAIL	github.com/tt67wq/skiff/internal/wal	0.578s
```

## 3. 验收命令（逐字照跑，/tmp/t4-test，跑两遍）

```bash
test $(go test ./internal/wal -run '^TestTruncateRewriteTornPayloadKeepsPrefix$|^TestTruncateAfterPosMarkerCompacted$|^TestCompactBeforeKeepsPosMarkerAcrossRestart$' -count=1 -v | grep -c '^--- PASS') -eq 3 && go test ./... -race -count=1
```

- 第一遍 exit code = **0**：`go test ./... -race -count=1` 全 ok（codec 1.427s / fileutil 1.563s / meta 1.520s / snapshot 1.665s / memstore 1.436s / wal 24.161s；storage 无测试文件）。
- 第二遍 exit code = **0**：全 ok（wal 11.923s，其余 1.2–1.4s）。两遍均绿，无 flaky。
- 三个目标测试单独 -v 复核（exit 0）：

```
--- PASS: TestTruncateRewriteTornPayloadKeepsPrefix (0.98s)
--- PASS: TestCompactBeforeKeepsPosMarkerAcrossRestart (0.04s)
--- PASS: TestTruncateAfterPosMarkerCompacted (0.02s)
ok  	github.com/tt67wq/skiff/internal/wal	1.215s
```

## 4. 规范检查（/tmp/t4-test）

| 命令 | 结果 | exit code |
|---|---|---|
| `gofmt -l .` | 无输出（干净） | 0 |
| `go vet ./...` | 无输出（通过） | 0 |
| `go test ./... -count=1`（不带 race） | 全部 ok（wal 10.750s，其余 <0.7s） | 0 |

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

红签成立（3bdeee6 三测试全 FAIL）→ 绿签成立（61f3400 三测试全 PASS），验收命令两遍 exit 0，规范检查全过。**签核通过**。

备注：task.md 第 45 行的回报命令是未替换的模板占位符 `@@REPORT@@`，无法照抄执行；已按 T-3 契约中同一 conductor 会话/块地址发送 `skiff-fx3: T-4T done precheck=OK` 回报，并在此如实记录该偏差。

