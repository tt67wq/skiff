# ISSUE-13 — 单条超段大小、fd 泄漏两条边界无用例

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

- `SegmentSize=200` 时 Append 一条 5000 字节 Data：成功写入（段 5027 字节，超限不滚段），重开完整读回。
  行为合理，但「段大小上限」契约（§3.1）实际是软的，无测试记录豁免。
- 对损坏目录连续 300 次失败 Open：`/dev/fd` 计数 6 → 6，无泄漏（`closeFiles` 生效），但零测试保障。

## 处置

- [x] 加用例钉住当前行为：超大条目可读回 + 重开；失败 Open 循环后 fd 数不涨


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
