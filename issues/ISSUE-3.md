# ISSUE-3 — Append 批内失败留下部分写入，失败语义未定义

- **状态**: open
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

一批条目按段预算切块跨段写入，中途 roll/newSegment 失败（目录只读）时返回错误，
但已写入的记录保留、`lastIndex` 已前移。探针：Append 2..10 失败后 `Last()` 变成 5。

memstore 的 Append 是先全量校验再整体落 map（失败即全无）—— 两者失败语义不同。

## 复现

`/tmp/t2repo/probe`（探针 H）：目录 chmod 555 + 小段强制滚段。

## 影响范围

上层按「失败 = 没写入」重试会撞连续性检查 `append starts at 6, want …`；
`storage.LogStore.Append` 注释（`internal/storage/types.go:59-61`）没写失败语义。

## 处置

- [ ] 在接口注释写明失败语义（部分前缀 / 全无），并让 memstore 与之一致
- [ ] 或实现整批回滚
- T-1 P3-2 独立复现同一现象（`TestProbeAppendPartial`）。
