# ISSUE-11 — TestModel 操作分布漏关键边界，DoD 写 1000 轮实为 20×300

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

- DoD §8 写「1000 轮随机种子」，实现是 20 种子 × 300 步（§10 已披露缩水，DoD 未改口）
- `TruncateAfter` 取样跳过 `last < m.first`，`ErrCompacted` 拒绝分支（`wal.go:561-564`）与 `last == posIndex` 特判分支永远走不到
- `CompactBefore` 取样 `rng.Uint64() % (m.last+1)`，`boundary > lastIndex` 的钳制分支（`wal.go:637-639`）永远走不到；`CompactBefore(lastIndex)` 极端几乎采不到
- `Reset`、`Sync` 错误注入、`Term()` 不在随机操作集里；非空日志的 `Read(from>to)` 无用例
- DoD §8「写 10 万条重开」无对应用例（最大 200 条）

## 影响范围

冲突截断的拒绝/特判逻辑是 Raft 正确性敏感区，目前只靠 walkthrough 而非测试保障（ISSUE-2 正是这类漏网）。

## 处置

- [x] 操作集加入 Reset、越界 TruncateAfter/CompactBefore（期望错误进模型）、Term 比对
- [x] Read 取样允许 from > to
- [x] DoD 与实现对齐（改 DoD 或补量）


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
