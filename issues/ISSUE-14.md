# ISSUE-14 — 模型错误比对只查有无不查种类；meta.Load 断言宽松 + 尾垃圾分支未测

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

- `wal_test.go:647-651`：`if (err != nil) != (werr != nil)` 后继续，实现若错返回 `ErrNotFound` 而模型是 `ErrCompacted` 也会放行
- `meta_test.go:96` 只查 `err != nil`，不查是否 `storage.ErrCorrupt`；`meta.go:59-61` 的 `n != len(buf)` 分支零覆盖（追加 2 字节垃圾后 Load 返回 corrupt，行为正确但无测试）

## 处置

- [x] 模型错误比对改 `!errors.Is(err, werr)`
- [x] meta 测试补尾垃圾用例与 `errors.Is` 断言


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
