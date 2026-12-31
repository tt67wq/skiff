# ISSUE-38 — TestFdNoLeakOnFailedOpen 没压到 closeFiles 多 fd 路径（坏的是首段）

- **状态**: closed
- **发现于**: T-6R 评审（`reviews/T-6-review.md` P3-1 @ `bf89a2c`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-6R
- **严重程度**: low
- **blocker_kind**: test_gap

## 现象

`internal/wal/t6_boundaries_test.go:229-237` 损坏的是 **首段** `000001.seg`：Open 在第一个 openSegment 就失败，`l.segments` 为空 → `Open` 里的 `l.closeFiles()`（`wal.go:131`）遍历空表，真正需要防泄漏的「已开 N 个段后第 N+1 个失败」路径没被执行。
测试本身不假绿（灵敏度过：故意泄漏 50 fd 能被计数抓到），但 closeFiles 被改坏它不报警。

## 处置

- [x] 改损坏一个**中间非尾段**（≥3 段时坏第 2 段），Open 失败前已持有 ≥1 个句柄


_closed by T-11（评审 T-11R pass @ skiff-fx1 `d289921`、测试签核 T-11T pass @ skiff-fx1 `7437ce5`，交付 `120d37b` 合入 main_
