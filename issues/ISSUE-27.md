# ISSUE-27 — resetTo 崩溃中间态的跨段重叠未消解：旧段 stale 条目遮蔽新 Sync 写入（Term 答错）

- **状态**: closed
- **发现于**: T-4bR（`reviews/T-4b-review.md` @ `6c3abb5`）N1，被审 `skiff-fx1` @ `2c7bb84`
- **发现时间**: 2026-12-31T13:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-4bR
- **严重程度**: high
- **blocker_kind**: real_defect
- **判据来源**: T-4bR 探针 G2 实证

## 现象（探针 G2）

1. `Reset(100,5)` + Append 101..130（term 5）+ Sync。
2. `TruncateAfter(100)` → `resetTo`：新 marker 段写入并 fsync 后崩溃，旧段一个未删（`k=0`，先写后删的合法崩溃点）。
3. 重开：`Last=(100,5,true)`、`Term(100)=(5,nil)` ✓。
4. 续写 `Append(101..103, term 6)` + Sync 成功。
5. **`Term(101)=(5,nil)`**（应为 6）；再重开 `Read(101,103)` 返回 3 条 **term=5 的旧条目**；刚 Sync 的 term-6 条目物理存在但永远读不到。

## 根因

- `wal.go:260-262` 重叠消解只在**段内**（`seg.records`）生效。
- `wal.go:285-309` `rebuild` 里 marker 重置了 `lastIndex`，但**前段 records 仍留在索引**。
- `wal.go:492-510` `findRecord` 段级二分 `segments[i].lastIndex >= index` 先命中**旧段**，段内二分命中 stale 记录。

## 处置

- [x] 恢复侧做**跨段**消解：遇到 position 记录时，把之前所有段中 `lastIndex >= posIndex` 的记录弹出/整段丢弃（物理删除可延后）；段级查找跳过被 marker 覆盖的段
- [x] 红测试 `TestResetToMidStateOverlapResolvedAcrossSegments`（必须在崩溃镜像上「续写再读」断言，T-4b 的 `TestResetToCrashKeepsMarker` 只查 Last 抓不到）
- [x] Reset 低 index 变体（T-4bR probe2 F：`Read(11,13) n=0`）一并覆盖


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
