# ISSUE-37 — L0 API 表达力缺口（ReadFrame 不返回消耗字节数、Truncate 形状是路径版、Encoder 无上限）

- **状态**: open
- **发现于**: T-9 L0 契约/测试评审（D 节，API 表达力）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-9
- **严重程度**: low
- **blocker_kind**: design_gap

## 明细

1. **`ReadFrame` 不返回消耗字节数**：`snapshot.readMeta`（`snapshot.go:136-157`）为了拿 metaLen 手工重写了帧头解析 + crc 校验，L0 已有全部逻辑却复用不上。建议 `ReadFrameN`（返回 n）或让 `ScanFrame` 支持 io.Reader。
2. **`fileutil.Truncate` 形状不匹配**：按路径重开 vs wal 需要句柄版；仓库内零调用（ISSUE-34-5）。
3. **`Encoder` 无上限检查**：`PutBytes` 超 64MiB 编码成功、`WriteFrame` 才拒（写端晚失败）；L2 的 entryCount/data 上限靠上层自查。可在 Encoder 注释写明「上限由帧层/调用方负责」。
4. **fileutil 缺读/删原语**（ReadDir/Open/Remove/ReadFile）→ 上层 18 处直接 os 调用 → 见 ISSUE-4（D12）的处置选项。
