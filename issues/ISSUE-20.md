# ISSUE-20 — Reset 的崩溃窗口：先删旧段再写 position 记录

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`wal.go:663-702`：删除全部旧段 + SyncDir 之后、新段 position 记录 Sync 之前崩溃 → 重开是全新空日志 `Last=(0,0,false)`，
快照点丢失（T-1 探针 `TestProbeResetCrashState`）。

## 影响范围

Reset 用于 InstallSnapshot 之后；上层若信任 `Last()` 会从 index 1 重新 Append 造成 index 复用。
顺序应反过来：先写含标记的新段并 fsync，再删旧段。

## 处置

- [x] 调整 Reset 的写入/删除顺序（先写新段 fsync，再删旧段）
- T-4R（`reviews/T-4-review.md` @ `4dd7d88`，F2）指出：T-4 的 `TruncateAfter(posIndex)` 新路径走 `resetTo`，把同一「先删后写」窗口带到了更常走的 follower 回退路径；修 ISSUE-20 时一并覆盖 `resetTo`。
- T-4b 修了「不回到 fresh-empty」（红测试 + 探针 C/D 通过），但先写后删引入的中间态有跨段重叠问题 → 拆出 ISSUE-27（P1，open）。


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
