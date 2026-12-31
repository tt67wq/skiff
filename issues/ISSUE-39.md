# ISSUE-39 — chunkSize 预算从 O(n) 变 O(n²)：大批量 Append 延迟平方增长

- **状态**: open
- **发现于**: T-7R 评审 P2-2（`reviews/T-7-review.md` @ `skiff-fx1` `d026650`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-7R
- **严重程度**: medium
- **blocker_kind**: perf_regression

## 现象

`internal/wal/wal.go:419-431`（T-7 为 ISSUE-22 改预算时）每个候选切点 i 重新累加 0..i 全部条目的 uvarint 长度 → **O(n²)**。
探针 `TestProbeChunkSizeScaling`（默认 64MiB 段、单次 Append）：5000 条 23ms → 10000 条 56ms → 20000 条 **217ms**（条数 ×4 耗时 ×9.3）；旧实现线性。外推 10 万条单批 ≈ 5s+ 纯 CPU。

## 影响

无正确性影响，现有测试规模（≤1000 条/批）不触发。L4 leader 攒批 + InstallSnapshot 后追日志都可能大批 Append → 可感知停顿。

## 处置

- [ ] 增量累加 `used`（O(n)），仅在 count uvarint 长度跨 128/16384 边界时 +1 修正，保持预算精确
- [ ] 加一条规模测试/基准钉住线性（如 5k/10k/20k 耗时比）
