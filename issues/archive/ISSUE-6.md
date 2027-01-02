# ISSUE-6 — memstore 返回共享底层数组，调用方可改坏存储内容

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: low
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

`memstore.Read` 返回的 `Entry.Data` 与内部 map 共享；`Snapshot.Open`/`List` 返回的 `Config` 同理。
调用方改写后再次 Read 读到被改的数据。wal 每次 Read 都从磁盘解码新缓冲，无此问题。

## 影响范围

测试替身比真实现更容易被改坏，可能制造或掩盖假 bug。

## 处置

- [x] Read/Open/List 返回深拷贝
- T-1 P2-6 独立复现（`TestProbeMemReadAliasing` / `TestProbeMemSnapshotAliasing`）。


_closed by T-5（评审 T-5R pass + 测试签核 T-5T pass @ 6c7c1fa）_
