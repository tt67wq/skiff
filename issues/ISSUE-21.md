# ISSUE-21 — CompactBefore 把 boundary 钳到 lastIndex，偏离文档语义

- **状态**: open
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`wal.go:637-639`、`memstore.go:168-170`：last=10 时 `CompactBefore(1000)` → `FirstIndex=10`，entry 10 仍可读
（文档 §3.4 应为 `firstIndex = max(firstIndex, boundary)` = 1000，全部 ErrCompacted）。
附带：仅有 position 标记（pos=100）时 `CompactBefore(105)` 把 `FirstIndex` 从 101 回退到 100；
此时 `Read(100,100)` wal 返回空 nil、memstore 返回 ErrNotFound（双实现分歧）。

## 处置

- [ ] 契约二选一并写进文档：钳制 or 不钳制；同步两实现，消除 Read 分歧
