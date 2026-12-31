# ISSUE-5 — storage.ErrCorrupt 从未被返回，错误词汇不统一

- **状态**: open
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

`docs/L1.md` 把 `ErrCompacted` / `ErrNotFound` / `ErrCorrupt` 定为 storage 层错误词汇。
实际 wal/snapshot 的坏数据错误返回 `codec.ErrCorrupt` / `codec.ErrShort` / `codec.ErrTooLarge`，
`errors.Is(err, storage.ErrCorrupt)` 为 false；只有 meta 返回 `storage.ErrCorrupt`。

## 复现

```go
codec.ErrCorrupt == storage.ErrCorrupt // false
```

## 影响范围

L3/L4 统一识别「存储坏了要走快照恢复」时要同时认识两套 sentinel；接口注释没提 codec 错误会穿透。

## 处置

- [ ] wal/snapshot 把 codec 错误包成 `storage.ErrCorrupt`；或接口注释列出完整错误集合
