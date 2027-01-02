# ISSUE-15 — memstore 两个方法覆盖率 0%：CompactBefore、FirstIndex；部分故障钩子未测

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

`go tool cover -func` 实测：`memstore.go:164`（CompactBefore）0%、`memstore.go:189`（FirstIndex）0%。
`FailTruncN`/`FailSaveN`（Snapshot/Meta）钩子无用例（只测了 Log 的两个钩子）。
memstore 是给上层测试用的替身，未测代码会在 L3/L4 第一次使用时才暴露。

## 处置

- [x] 补 memstore 单测：CompactBefore、FirstIndex、四个钩子


_closed by T-5（评审 T-5R pass + 测试签核 T-5T pass @ 6c7c1fa）_
