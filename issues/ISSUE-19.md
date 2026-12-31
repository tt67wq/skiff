# ISSUE-19 — Close 之后调用 Append 不报错，O_TRUNC 静默摧毁已有段

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`wal.go:714-723` Close 只置 `segments=nil`，不清 hasPosition/lastIndex。Close 后 Append 照常过 index 校验，
newSegment 以 `O_TRUNC` 重建 `000001.seg`：单段场景把已同步的 1..5 清空（重开 `FirstIndex=6`）；
多段场景 1 号段被截成新条目、2 号段还是旧条目，rebuild 得 `firstIndex=31 > lastIndex=30`，Read 全部 ErrCompacted。
全程无错误返回。`Reset` 中途失败（删完段、newSegment 失败）留下同样的 `segments=nil` 状态。

T-1 探针 `TestProbeUseAfterClose` / `TestProbeUseAfterCloseMultiSeg` / `TestProbeResetFailThenAppend`。

## 处置

- [x] 加 closed 标志，Close 后所有方法返回错误
- [x] 单测：Close 后 Append/Sync/Read 报错


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
