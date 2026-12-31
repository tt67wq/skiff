pass sha=f1423d97237e13ffb15150c7badac0e8d12182f8 exit=0

# T-18T2 — 复签报告：T-18 transport/TCP + T-21 阈值修复（ISSUE-43）

- 被测：`origin/t18-delivery` @ `f1423d97237e13ffb15150c7badac0e8d12182f8`（T-18 `ef9bfc1` + T-21 阈值 cherry-pick + ISSUE-43 closed 文档；不含 T-19）
- 原签核：T-18T fail-flaky（`reviews/T-18-test-report.md` @ `def62e6`）——`fastSend` 1ms 阈值 load 30+ 下 3.97ms 误伤
- worktree：`/tmp/t18t2`（f1423d9）、`/tmp/t18t2-red`（7899047），detached，收尾 `git status --short` 均 0 改动
- **判定：pass**。稳定性 `-race -count=5` 三遍 60/60 全 PASS（原判 fail 的唯一不合格项已消除）；
  验收两遍整体 exit 0；泄漏 10/10；红签语义保持；规范干净。

## 1. SHA / diff 核对 ✓

```
git -C /tmp/t18t2     rev-parse HEAD → f1423d97237e13ffb15150c7badac0e8d12182f8
git -C /tmp/t18t2-red rev-parse HEAD → 7899047ca3955000870c70988c43f9b38418a45d
git diff fcc7183..f1423d9 --stat
 internal/transport/tcp.go       |  14 ++
 internal/transport/tcp_test.go  | 477 ++++++++++++++++++++++++++++++++++++++
 internal/transport/transport.go | 424 +++++++++++++++++++++++++++++++++++
 issues/ISSUE-43.md              |  28 +++
 4 files changed, 943 insertions(+)
```

（契约预计「5 文件」按 3 transport 文件 + ISSUE-43 列举，实际 4 文件——3+1，无额外文件，符合意图。）

**增量纯度**（`git diff ef9bfc1..f1423d9`）：

```
 internal/transport/tcp_test.go | 12 ++++++++----
 issues/ISSUE-43.md             | 28 ++++++++++++++++++++++++++++
 2 files changed, 36 insertions(+), 4 deletions(-)
```

逐 hunk 核对 tcp_test.go 全 diff（仅 2 hunk）：
1. `fastSend`（:80-89）：注释 1ms→20ms + 2 行新注释（阈值抓真阻塞、ISSUE-43 误伤记录）；
   `d > time.Millisecond` → `d > 20*time.Millisecond`；Fatalf 文案 `(>1ms)` → `(>20ms)`。
2. `TestTCPQueueFull`（:402-407）：同样 `d > 20*time.Millisecond` + 2 行注释。

**除这两处阈值与注释外 tcp_test.go 零 diff**——所有断言（条数、顺序、内容、ErrQueueFull、
泄漏计数、重连时序）原样未动 ✓。`grep -c '20\*time.Millisecond'` = 2，恰两处。
ISSUE-43.md 新增、状态 closed、来源引用本 worker 的原 T-18T 报告，事实与原判一致 ✓。

## 2. 验收命令逐字两遍（均整体 exit 0）

```bash
test $(go test ./internal/transport -run '^(TestTCPLoopbackBothDirections|TestTCPReconnect|TestTCPSendAfterStop|TestTCPStopNoGoroutineLeak)$' -count=1 -v | grep -c '^--- PASS') -eq 4 && go test ./... -race -count=1
```

`/tmp/t18t2` 执行；工具前台上限约 30s，命令经 setsid 脱离前台整段落盘（命令一字未改、未拆分）。

第 1 遍 `ACCEPT_EXIT=0`，总耗时 21.904s：

```
ok  internal/codec            1.434s
ok  internal/fileutil         1.566s
ok  internal/meta             1.566s
ok  internal/snapshot         1.677s
?   internal/storage          [no test files]
ok  internal/storage/memstore 1.479s
ok  internal/transport        1.502s
ok  internal/wal             20.535s
ok  internal/wire             1.457s
```

第 2 遍 `ACCEPT_EXIT=0`，总耗时 22.197s：transport 1.279s、wal 21.366s，其余各包 1.2–1.5s 全 ok。
（wal -race 约 20–21s，低于契约预估 40–50s：本机负载已回落 + 构建缓存热，如实记录。）

## 3. 重点稳定性：-race -count=5 × 3 遍 —— **3 遍全过（判 pass 的门槛）**

命令：`go test ./internal/transport -race -run '^(TestTCPLoopbackBothDirections|TestTCPReconnect|TestTCPSendAfterStop|TestTCPStopNoGoroutineLeak)$' -count=5 -v`

| 遍 | exit | PASS | FAIL | 当时 load（1min） |
|---|---|---|---|---|
| 1 | 0 | 20 | 0 | 6.41 |
| 2 | 0 | 20 | 0 | 6.06 |
| 3 | 0 | 20 | 0 | 5.65 |

60/60 子用例 PASS，无 FAIL。对比原 T-18T：同命令在 load 30.59 下 1/60 FAIL（3.97ms>1ms）。
本次负载 5–6（低于原失败场景），但 20ms 阈值对原实测最大值 3.97ms 有 5× 余量，
且注释已把阈值语义定为「抓真阻塞实现」（阻塞入队会无限等/等到 Stop，20ms 与 1ms 同样能抓），
修复方向正确。原失败日志在 ISSUE-43 有据可查。

## 4. goroutine 泄漏 ✓

`go test ./internal/transport -run '^TestTCPStopNoGoroutineLeak$' -count=10`
→ exit 0，`ok internal/transport 0.379s`（10/10）。另 -race 3×5=15 轮 Leak 全 PASS。

## 5. 红签复核 ✓（照 T-18T 简述）

`/tmp/t18t2-red`（7899047）：4 个测试全部 `--- FAIL`，原因均为
`New: transport: not implemented`（tcp_test.go:103/203/287/350），编译通过、无 panic；
整包 FAIL（0.404s）。红签纯度已在 T-18T 核过：stub 无 net import、无 goroutine、tcp.go 不存在。

## 6. 规范 / env ✓（exit 0）

```
gofmt -l .   → 无输出
go vet ./... → 无输出
go version go1.27.0 darwin/arm64
GOOS=darwin GOARCH=arm64
CPU: Apple M4 Pro
uptime: 14:40 up 34 days, 25 users, load averages: 6.00 12.96 13.31
```

## 7. 结论

原 fail 的唯一根因（1ms wall-clock 硬阈值过敏）已由 T-21 以最小 diff 修复且未弱化任何断言；
全部检查绿。**pass**，建议 conductor 将 `origin/t18-delivery`（f1423d9）作为 T-18+T-21 合入 main 的目标。
