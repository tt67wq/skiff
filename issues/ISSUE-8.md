# ISSUE-8 — docs/L1.md 与实现的若干偏差

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

- `docs/L1.md:265`「缺 meta 帧 / 帧坏 → Open 跳过它，**List 报错**」vs 实现 List **跳过**（`snapshot.go:86-107`）
- `docs/L1.md:130`「List 返回所有快照」vs `types.go:89`「all valid snapshots」
- `docs/L1.md:202`「用 `fileutil.Truncate`」vs 实际 `f.Truncate`
- `docs/L1.md:358`「TestModel 20 种子 × 300 步」vs DoD `:302`「1000 轮随机种子」
- `types.go:76-77` 没写「重启后 FirstIndex 可能回退」

## 处置

- [x] 统一文档与实现措辞（以实现为准）


## 备注

- T-3 独立指出同一点（P2-6，P3-5 记 `os` 直调），建议以实现为准改文档。
- T-1 P2-5 独立复现 `List` 跳过坏文件；T-1 P3-5 指出恢复截断未走 `fileutil.Truncate`。
- T-4R（F5）再次指出 `docs/L1.md:203` 仍写 `fileutil.Truncate` 而实现用 `f.Truncate`（见 ISSUE-26）。


## 进度（2026-12-31）

- docs/L1.md 文档部分：T-6 交付 `19a7316` 已合入 main `3288955`。
- `internal/storage/types.go` 注释部分：T-7 交付 `6fb236a`（`reviews/T-7-review.md` @ `skiff-fx1` `d026650` pass），待 T-7T 签核后合入再关。


_closed by T-7（评审 T-7R pass @ skiff-fx1 `d026650`、测试签核 T-7T pass @ skiff-fx2 `0c5067e`，交付 `6fb236a` 合入 main `08effa9`）；T-7R 两个 P2 已转 ISSUE-39/40，P3 见 `reviews/T-7-review.md`_
