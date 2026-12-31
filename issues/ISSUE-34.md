# ISSUE-34 — L0 fileutil 若干 P3（panic tmp 残留 / MkdirAll 视普通文件为成功 / 错误未 %w 包装 / 已存在目录不补 fsync / Truncate 零调用）

- **状态**: closed
- **发现于**: T-8 L0 正确性评审
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-8
- **严重程度**: low
- **blocker_kind**: minor

## 明细

1. **fn panic → tmp 残留**：`atomic.go:32-39` defer 只认 `err != nil`；探针 `TestProbeFnPanicResidue` 留 `state.tmp-1964616768`。snapshot List 不受影响（不以 `.snap` 结尾）。建议 defer 无条件清理或文档注明。
2. **MkdirAll 把「路径是普通文件」当成功**：`fs.go:45-51` `Exists` 对 regular file 返回 true→MkdirAll nil；`os.MkdirAll` 会 ENOTDIR。建议 Exists 判 `IsDir`（或 MkdirAll 单独判）。
3. **错误未 `%w` 包装**：`docs/L0.md` §2.1 承诺「返回用 %w 包装」；实现裸 `return err`（`*os.PathError` 自带路径，`errors.Is` 全可用）。改文档或统一包装，二选一。
4. **MkdirAll「已存在→直接 return」不补 SyncDir**：`fs.go:49-51`；崩溃前刚建、父目录项未落盘的情形不补 fsync。单 goroutine 约定下影响极小。
5. **fileutil.Truncate 全仓零调用 + TOCTOU**：`fs.go:66-81`；wal 恢复用自己 `f.Truncate`（T-1 P3-5）。建议接线或删除。


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
