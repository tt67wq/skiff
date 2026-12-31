# ISSUE-9 — L1 接口对 L3/L4 的表达力缺口

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

- `Hint` 快速回退需要「冲突 term 的第一个 index」，L1 只有 `Term(index)` 点查，没有 `FindConflictByTerm` 类原语
- `Read(from,to)` 无长度上限，`to=MaxUint64` 可能一次读回整段日志（L4 需自己控批）
- `MetaStore` 无 `Close`，接口不对称（无资源可释放，文档可注明）

## 处置

- [x] 在 LogStore 注释写明「快速回退由上层用 Term+Read 组合实现」「调用方负责限制区间大小」


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
