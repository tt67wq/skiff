# ISSUE-28 — resetTo 删旧段中途失败：内存/磁盘分裂、重试同一 Reset 死锁

- **状态**: closed
- **发现于**: T-4bR（N2），被审 `skiff-fx1` @ `2c7bb84`（`wal.go:905-912`）
- **发现时间**: 2026-12-31T13:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-4bR
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: 探针 H2/L

## 现象

`resetTo` 的 Remove 循环出错即 return：`l.segments` 未更新、未置 `broken`。之后 `Append` 在内存成功并 Sync（写进 marker 段），重开后 `Last=63` 但 `FirstIndex=22`、`Term(100)=ErrNotFound`、`Read(1,100)=ErrCompacted`——两本账。
故障清除后**重试 `Reset(100,5)` 也失败**：`remove 000001.seg: no such file or directory`（第一次已删的段还在 `l.segments`），只能 Close+重开。

## 处置

- [x] Remove 循环忽略 `not exist`（幂等）
- [x] 出错后置 `broken`（与 `prependPosition` 的 rebind 失败处置一致）
- [x] 红测试 `TestResetToDeleteFailureIsConsistentAfterReopen`


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
