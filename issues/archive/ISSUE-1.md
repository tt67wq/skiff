# ISSUE-1 — memstore 丢失 Reset 位置语义，与 wal 不一致

- **状态**: closed
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: high
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

wal 的 `Reset(index, term)` 写 position 记录，之后 `Term(index)` 仍返回 `term`、`TruncateAfter(index)` 也被放行；
memstore 的 `Reset` 只改计数，没有等价语义：

- `Reset(5,2)` + `Append(6)` 后 `Term(5)`：wal → `(2, nil)`，memstore → `ErrCompacted`
- `Reset(5,2)` + `Append(6)` 后 `TruncateAfter(5)`：wal 成功，memstore → `ErrCompacted`

## 复现

```go
m := memstore.NewLog()
m.Reset(5, 2)
m.Append([]storage.Entry{{Index: 6, Term: 2}})
_, err := m.Term(5) // storage.ErrCompacted，但 wal 返回 (2,nil)
_ = m.TruncateAfter(5) // storage.ErrCompacted，但 wal 成功
```

## 根因

`internal/storage/memstore/memstore.go:114-128`（Term）、`:140-142`（TruncateAfter 边界）没有 `posIndex/posTerm` 的对应实现。

## 影响范围

L3/L4 用 memstore 写的测试与真实 wal 行为分叉（日志匹配 `prevLogIndex=快照点` 是真实调用路径）。

## 处置

- [x] 修 memstore：Reset 后保留位置标记语义（Term / TruncateAfter 与 wal 一致）
- [x] 补测试：Reset + Append + Term(posIndex) / TruncateAfter(posIndex)


## 备注

- T-3（`reviews/T-3-tests.md` @ `734e8ad`）独立复现同一问题（P2-2），并指出文档 §10 调整 1 未同步 memstore。
- T-1（`reviews/T-1-correctness.md` @ `5965996`）P1-1 独立复现同一分歧。
- T-4R（F4）记录：T-4 把 wal 的 `hasPosMarker` 改成 `lastIndex > 0`，`Reset(0,0)` 后 `Term(0)` 变 `(0, ErrNotFound)`，memstore 仍返回 `(0,nil)` —— 分叉面又添一例，随 memstore 对齐任务一并处理。


_closed by T-5（评审 T-5R pass + 测试签核 T-5T pass @ 6c7c1fa）_
