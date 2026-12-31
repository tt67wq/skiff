# ISSUE-2 — wal.TruncateAfter 在 CompactBefore 之后越界 panic

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: critical
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

`Reset(5,2)` → Append 6..20 → `Sync` → `CompactBefore(18)` → `TruncateAfter(5)`：

```
panic: runtime error: slice bounds out of range [:18446744073709551607] with capacity 6
  internal/wal/wal.go:603
```

`TruncateAfter` 入口特判放行（`hasPosMarker && last == posIndex`），`Term(5)` 也从内存 `posTerm` 命中，
但 `findRecord(5)` 落到现存第一条 entries 记录（firstIndex ≥ 18），`last - ref.firstIndex + 1` 无符号下溢。

## 复现

```go
l, _ := wal.Open(dir, wal.Options{SegmentSize: 1 << 12})
l.Reset(5, 2)
for i := uint64(6); i <= 20; i++ { l.Append([]storage.Entry{{Index: i, Term: 2}}) }
l.Sync()
l.CompactBefore(18)
l.TruncateAfter(5) // panic
```

## 根因

`internal/wal/wal.go:561-565` 的放行条件与 `:603` 的切片边界检查不一致：允许回到 posIndex，
但 posIndex 所在的段已被 CompactBefore 删除，`findRecord` 找不到包含它的记录。

## 影响范围

follower 冲突回退到快照点是合法调用序列 → 进程崩溃。次生问题：CompactBefore 删掉 position 段后重启，
`posIndex/posTerm` 丢失，`Term(5)` 变 `ErrCompacted`（重启前后行为不一致）。

## 处置

- [x] 修 `TruncateAfter`：position 段已被压缩时返回 `ErrCompacted`（或重建位置标记），不 panic
- [x] 补测试：上述序列 + 重启后复验
- T-1 P1-2（ISSUE-18）指出同源的「position 段被压缩」问题：不 panic 的合法路径也会在重启后丢 `Term(快照点)`。


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
