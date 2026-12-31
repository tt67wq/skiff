# ISSUE-43 — L2 TCP 测试的 1ms 硬阈值在高负载 / `-race` 下过敏（flaky）

- **状态**: closed
- **发现于**: T-18T（`reviews/T-18-test-report.md` @ `skiff-fx4` `def62e6`），被测 `ef9bfc1`（T-18）
- **发现时间**: 2026-12-31
- **来源**: 测试签核
- **关联 worker / 任务**: skiff-fx4 / T-18T
- **严重程度**: low
- **blocker_kind**: test_flaky
- **判据来源**: 实测复现（load average 30.59，`-race -count=5` 第 1 遍第 4 轮）

## 现象

`internal/transport/tcp_test.go:85`（`fastSend` 助手）与 `:403`（`TestTCPQueueFull`）用
wall clock 卡 **1ms 硬上限**断言 `Send`/`enqueue` 不阻塞：

- `fastSend`：`Send blocked for 3.966583ms (>1ms)` —— 1/60 子用例 FAIL，其余 60 样本 0 FAIL；
- 实现 `Send` 无阻塞 IO（短临界区 mutex + `resolve` + `select/default` 入队），超时属负载下
  goroutine 调度/mutex 唤醒延迟被阈值误伤，不是语义阻塞。

## 处置

- T-21 调阈值（`internal/transport/tcp_test.go` 仅此一处文件）：`fastSend` 与 `TestTCPQueueFull` 的 1ms → 20ms，
  且加注释说明「阈值用于抓真正的阻塞实现（阻塞入队会无限等/直到 Stop），不是测调度延迟」；
  `fastSend` 注释同步改。阈值放宽后仍能杀「阻塞入队」类变异（阻塞 Send 会等满队列槽位，远超 20ms）。
- 修完重跑 T-18T（新 SHA）。

_closed by T-21（阈值 1ms→20ms，commit a9f69ce；T-18T 重签由 fx4 复核）_
