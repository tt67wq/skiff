# ISSUE-7 — snapshot Save(index=0) 前置条件不一致

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

真实现 `snapshot.Save(Index=0)` 报 `snapshot: invalid index 0`；memstore 静默接受且 `Open` ok=true。
`docs/L2.md` 已规定 `Snapshot.Meta.Index > 0`，但 L1 接口注释没写。

## 处置

- [x] 把 `index > 0` 写进 `SnapshotStore.Save` 注释，memstore 同样校验
- T-1 P3-4 复现 `FailSaveN` 钩子在执行前就返回（注释称「写一半失败」），并确认 `Save(Index:0)` 双实现不一致。


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
