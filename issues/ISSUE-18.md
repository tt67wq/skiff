# ISSUE-18 — CompactBefore 删掉含 position 标记的段后，重启永久丢失 Term(快照点)

- **状态**: closed
- **发现于**: T-1（`reviews/T-1-correctness.md` @ `5965996`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:55:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-1
- **严重程度**: high
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复跑 T-1 探针确认）

## 现象

`Reset(100,5)` + Append 101..120（小段多段）后 `CompactBefore(118)`：position 标记所在段 `lastIndex < 118` 被整段删掉
（`wal.go:641-657`）。进程内 `Term(100)` 仍返回 `(5,nil)`；**重启后** `Term(100)=ErrCompacted`（`wal.go:247-275` 只能从现存记录恢复 posIndex/posTerm）。

T-1 探针 `TestProbePosMarkerCompactRestart`：重启前 `Term(100)=5 err=<nil>` → 重启后 `err=storage: entry compacted`。

## 影响范围

与 `docs/L1.md` §10 调整 1 的承诺直接矛盾（position 记录就是为了重启后能回答 `Term(快照 index)`）；同一进程重启前后行为不一致。
与 ISSUE-2 同源（position 段被压缩），但这条是「无法 panic 的合法路径」——只用了 CompactBefore + 重启。

## 处置（修复方向）

- [x] CompactBefore 保留/迁移 position 标记（删段前把标记重写进新首段），或 rebuild 从快照元数据兜底
- [x] 补测试：上述序列 + 重启后 Term(posIndex) 仍可答
- T-4R（F1）复核 T-4 修复：正常路径通过，但崩溃窗口复发（见 ISSUE-25）；T-4 期间 ISSUE-18 不关。
- T-4bR：ISSUE-18 的语义由 ISSUE-25 关闭确认。


_closed by T-4 / T-4b / T-4c（评审 T-4cR pass @ 6f76032）_
