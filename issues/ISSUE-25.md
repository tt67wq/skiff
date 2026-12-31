# ISSUE-25 — CompactBefore 的 position 标记迁移先删后写，崩溃窗口丢快照点

- **状态**: closed
- **发现于**: T-4R（`reviews/T-4-review.md` @ `4dd7d88`），被审 `skiff-fx1` @ `61f3400`
- **发现时间**: 2026-12-31T12:55:00Z
- **来源**: 评审（T-4 修复的评审 F1）
- **关联 worker / 任务**: skiff-fx2 / T-4R
- **严重程度**: high
- **blocker_kind**: real_defect
- **判据来源**: T-4R 探针复现（W1/Y1/Y3）

## 现象

`internal/wal/wal.go:743-763`：CompactBefore 先 `os.Remove` 删掉含 position 标记的段，再 `fileutil.SyncDir`，**之后**才调 `prependPosition` 写 tmp。
删段已持久化、tmp 尚未写（或 tmp 未 rename，Open 清掉 tmp）时崩溃 → 重开：

- `Term(100) = (0, ErrCompacted)`（W1）
- `TruncateAfter(100) = ErrCompacted`（W1）
- 之后继续 Append / CompactBefore 也永远无法恢复标记（Y1）

即 ISSUE-18 的原症状在「CompactBefore 执行中崩溃 + 重启」下复发。T-4 的红测试
`TestCompactBeforeKeepsPosMarkerAcrossRestart` 只测正常 Close→Open 路径，测不到该窗口。

## 处置（修法方向，与 ISSUE-20 同构）

- [x] 先写迁移后的新首段（tmp + fsync + rename + SyncDir）确认标记持久化，再删旧段
- [x] 或把标记写进独立 marker 文件/新段，而不是改写现有首段
- [x] 红测试：`TestCompactBeforeMarkerMigrationCrashKeepsMarker`
- [x] docs/L1.md §3.4 的崩溃一致性表述随修复改写（当前把话说得比实现强，见 ISSUE-26）
- T-4bR（`reviews/T-4b-review.md` @ `6c3abb5`）复核：F1 **关闭**，先迁移后删段 + 迁移持久零删除镜像续写/再压缩全部正常。
