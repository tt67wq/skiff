# ISSUE-17 — TruncateAfter 段内原位重写不具崩溃一致性，可丢已同步前缀

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: critical
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`last` 落在记录中间时，`wal.go:598-617` 把缩短后的新帧 `WriteAt` 到**旧帧原偏移**再 `Truncate`。
若崩溃发生在两者之间且撕裂写（新 payload 覆盖旧 payload、旧帧头 8 字节仍在），重开时该帧 crc 失败，
恢复逻辑把段截断到该记录起点 → 整条记录（含 `<= last`、早已 Sync 的保留前缀）全部消失。

T-1 探针 `TestProbeTornRewritePayloadOnly`：Append 1..10 + Sync，模拟重写 1..5 时只有 payload 区落盘，
重开后 `Last=(0,0,false)` —— 已同步的 1..5 全丢。对照组（新帧头也落盘 / 未 Truncate）都正确恢复到 1..5。

## 影响范围

P0：丢已 fsync 数据。`TruncateAfter` 语义是只删 `index > last` 的尾部，前缀可能已对客户端应答。

## 处置（修复方向）

- [x] 重写记录先追加到段尾再截断旧区间，或滚新段写入后再删旧段；不要原位覆盖唯一一份已同步数据
- [x] 补测试：撕裂写模型下的崩溃恢复（保留前缀不丢）


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
