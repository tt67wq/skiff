# ISSUE-24 — rebuild 不校验记录间/段间 index 单调连续

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`wal.go:247-275`：crc 保证单帧完好，但「帧都合法、序列不合法」（如 ISSUE-19 造成的 1 号段 index 31 接 2 号段 index 10）
会被照单全收，得出 `firstIndex > lastIndex` 的病态状态。

## 处置

- [x] rebuild 校验 `next.firstIndex == prev.lastIndex+1`（position 标记处按语义豁免），把损坏显式化


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
