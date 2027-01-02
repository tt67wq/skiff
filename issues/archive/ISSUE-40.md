# ISSUE-40 — memstore 无 closed 语义 + closed 契约未写进接口正文

- **状态**: closed
- **发现于**: T-7R 评审 P3-1/P3-2（`reviews/T-7-review.md` @ `skiff-fx1` `d026650`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-7R
- **严重程度**: low
- **blocker_kind**: api_contract / test_double_drift

## 现象

1. `internal/storage/memstore/memstore.go:197`：Close 恒 nil、不置标志；wal（T-7，ISSUE-19）现在 Close 后 Append 返回 `errClosed`、FirstIndex 返 0、Last 返 `(0,0,false)`、Close 幂等。memstore 探针：Close 后 Append 成功、Last ok=true → **替身与真实 WAL 语义分叉**（T-5 刚对齐过，又开新分叉面）。
2. `docs/L1.md` §2/§3.4、`internal/storage/types.go:89`：closed 语义只写在 §15 修复记录，接口正文（`LogStore.Close` 注释）没写「Close 后所有操作失败/零值、幂等」；上层实现者读接口不读修复记录会漏。

## 处置

- [x] memstore 补齐 closed 语义（与 wal 对齐）：Close 置标志、Close 后 Append/Sync/Read/Term/TruncateAfter/CompactBefore/Reset 报错（与 wal 同类错误语义）、FirstIndex/Last 零值、Close 幂等
- [x] `types.go` 的 `LogStore.Close` 注释写明 closed 契约；`docs/L1.md` §2/§3.4 正文补一句
- [x] 红测试：memstore Close 后各方法与 wal 对齐


_closed by T-13（评审 T-13R pass @ skiff-fx1 `592fac3`、测试签核 T-13T pass @ skiff-fx2 `55c2f51`，交付 `76cc447` 合入 main `5021479`）_
