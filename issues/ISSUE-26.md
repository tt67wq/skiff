# ISSUE-26 — 文档缺口：TruncateAfter 段删除崩溃窗口未写明；§3.3 仍写 fileutil.Truncate

- **状态**: closed
- **发现于**: T-4R（`reviews/T-4-review.md` @ `4dd7d88`，F3 与 F5）
- **发现时间**: 2026-12-31T12:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-4R
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: T-4R 探针（TruncateAfter 删后段后、切本段前崩溃 → 重开 `Last=16`，13..16 复活）

## 现象

1. **F3**：`wal.go:653-660` 先删 si 之后所有段，再切/重写本段。两段之间崩溃后重开，日志 `Last` 可能落在 `(last, 原 Last]` 之间（如 TruncateAfter(12) 崩后 Last=16）。
   操作未确认本身合法，但文档应写明：「TruncateAfter 失败/未返回时，重启后日志可能处于 `(last, 原Last]` 之间的任意位置」。
   docs/L1.md §3.4 新文本只描述了记录内撕裂窗口，没提段删除窗口。
2. **F5**：`docs/L1.md:203` 仍写「截断（`fileutil.Truncate`）」，实现用 `f.Truncate`；`fileutil.Truncate`/`TempFile` 零调用（与 ISSUE-8 同源）。

## 处置

- [x] docs/L1.md §3.4 补 TruncateAfter 段删除窗口语义
- [x] docs/L1.md §3.3 措辞与实现对齐


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
