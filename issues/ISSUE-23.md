# ISSUE-23 — snapshot 文件名 index 与内嵌 meta.Index 不一致时无校验

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`snapshot.go:88-112` List 信内嵌 meta、`61-84` Open 按 meta.Index 拼路径、`115-134` KeepOnly 按文件名删。
文件名 300、内嵌 meta=999 时：List 报 999，Open 找 999.snap → ENOENT，`KeepOnly(999)` 反而把这个该保留的文件删光
（T-1 探针 `TestProbeMetaFilenameMismatch`）。

## 处置

- [x] List 校验文件名 == meta.Index，不一致按坏文件处理


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
