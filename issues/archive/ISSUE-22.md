# ISSUE-22 — chunkSize 低估 count 的 uvarint 长度，段可超上限若干字节

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`wal.go:330` `used := int64(2)` 假设 count 占 1 字节；count ≥ 128 时占 2+ 字节。
SegmentSize=1000、一批 400 条 → `000001.seg` 实际 1001 字节（T-1 探针 `TestProbeSegOvershoot`）。
另：5KB 单条进 100B 段 → 段 5027B（单条不跨段，属可接受，但文档称「上限」）。

## 处置

- [x] 预算计入 uvarint 实际长度；文档把「上限」改成「目标大小」


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
