# ISSUE-29 — broken 时 FirstIndex/Last 返回不可信内存值；§3.4 文档未说 resetTo 中间态限制

- **状态**: closed
- **发现于**: T-4bR（N3、N4）
- **发现时间**: 2026-12-31T13:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-4bR
- **严重程度**: low
- **blocker_kind**: real_defect

## 现象

1. N3：`broken` 七处方法都检查了，但 `FirstIndex()`/`Last()` 直接返回内存值；`wal.go:939-950` 注释说 "All public operations then fail" 与实现不符。上层「失败→查 Last 决定回退」会拿到误导答案。`Close()` 不查属合理。
2. N4：`docs/L1.md` §3.4 Reset 段说「任何崩溃点 Last 要么 pre-op 要么 target」为真，但没说中间态重开**能否安全续写**（N1 表明不能）；修复 N1 后需把该限制删掉/改写为「可安全续写」。

## 处置

- [x] N3：注释/文档写明 broken 时 accessor 不可信（或返回零值）
- [x] N4：随 ISSUE-27 修复改写 §3.4


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
