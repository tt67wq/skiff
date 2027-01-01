# ISSUE-44 — `internal/raft` 测试 harness 留在生产文件，生产包传递依赖 L2 transport / memstore

- **状态**: open
- **发现于**: T-28R 评审（T-28R P3-1）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-28R
- **严重程度**: low
- **blocker_kind**: dependency_hygiene

## 明细

`internal/raft/testutil.go`（255 行，`package raft`，**非 `_test.go`**）import 了
`internal/transport` 与 `internal/transport/mem`；`logview.go` 的 `MemLog` 又 import 了
`internal/storage/memstore`。结果生产包 `internal/raft` 传递依赖 L2 传输层与 L1 内存存储。

按 docs/L3.md §0 文件表这是文档口径问题（原稿把 testutil.go 列在生产文件），评审裁定：
**当前可接受，但不可作为最终形态**。建议把 harness + `MemLog` 挪到 `internal/raft/rafttest`
子包（保留 L4/L7 复用性；仅改名 `*_test.go` 会失去复用）。

## 为什么当时没做

现有测试在同包（`package raft`）里大量白盒访问 `State` 内部状态（`s.readQueue`、`s.reads` 等）。
Go 规则：同包测试文件 import 一个反过来 import 本包的子包 → import cycle。挪子包需把白盒测试
改到外部测试包并给 `State` 加只读探针（如 `QueueLen()`），或拆分白盒/黑盒两套测试，
工作量与风险不适合塞进 T-28F 的修复轮。

## 处置

- 建议在 L4（`internal/group`）接入 harness 之前的单独小任务做；届时先决定白盒探针形态。
- 在此之前保持现状（不阻塞 L3 合入）。
