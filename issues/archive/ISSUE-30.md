# ISSUE-30 — memstore Read 遇到缺 index 返回 ErrNotFound，wal 从不返回（差分 fuzz 发现）

- **状态**: closed
- **发现于**: T-5 实现过程中的差分 fuzz（`skiff-fx2` @ `6c7c1fa`）
- **发现时间**: 2026-12-31T14:50:00Z
- **来源**: 实现
- **关联 worker / 任务**: skiff-fx2 / T-5
- **严重程度**: medium
- **blocker_kind**: real_defect

## 现象

`memstore.Read(from, to)` 遇到 map 里没有的 index 直接 `return nil, storage.ErrNotFound`；
`wal.Read` 从不返回 ErrNotFound（无记录就 `nil, nil`，位置标记 index 被 skip 后只是不出现）。
两实现的分叉意味着上层 `Read(snapshot点, …)` 用 memstore 测会得到错误，用真 wal 得到空。

## 处置

- [x] memstore Read 缺 index 跳过（与 wal 一致），在 `t5_coverage_test.go` 钉住
- 修复提交：`6c7c1fa`


_closed by T-5（评审 T-5R pass + 测试签核 T-5T pass @ 6c7c1fa）_
