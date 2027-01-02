# ISSUE-16 — 基准方法学瑕疵：Batch100 混入 fmt.Sprintf 开销、缺 no-sync 对照

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

- `internal/wal/bench_test.go:42` 计时循环内 `fmt.Sprintf` 构造 100 条 payload（Single 用常量串）
- 两个基准都没有「只 Append 不 Sync」对照项，「不是编码瓶颈」是推断而非直接测量
- 绝对值随机器波动明显（T-3 复跑 Single 3.68ms / Batch100 3.99ms，文档记 4.9 / 4.2）

## 处置

- [x] 预生成 payload；加 `BenchmarkAppendNoSync`；文档基准表注明测量条件


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
