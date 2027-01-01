# ISSUE-49 — L4 文档 P3 备忘 ×6（T-31 评审）：已落 `docs/L4.md` v3，留作实现期核对（low）

- **状态**: closed
- **发现于**: T-31 文档评审（skiff-fx1，报告 `955e330`，`reviews/T-31-review.md`；被审 `docs/L4.md` v2 @ `4d08b25`）
- **来源**: 评审 P3
- **关联 worker / 任务**: skiff-fx1 / T-31
- **严重程度**: low
- **blocker_kind**: doc_checkpoint

## 处置

6 条 P3 已在 `docs/L4.md` v3（`ee79bbd`）逐条写进文档；**本 issue 只作实现期（T-32）与评审/签核（T-32R/T-32T）的核对清单**：
确认代码真的做到了，并确认有对应用例钉住。全部确认后可关闭。

| # | 内容 | 核对点（实现/测试） | 状态 |
|---|---|---|---|
| P3-1 | 安全论证 Kind 表补全：proposal 轮只出 `Persist/Send(含 InstallSnapshot)/Commit/Apply/TakeSnapshot/CompactBefore/ReadyToRead`，不出 `TruncateAfter/Reset` | `runProposalRound` 的断言存在（出现 Truncate/Reset → fail-stop）；有测试或白盒断言 | done |
| P3-2 | `pendingReq` 的「优先」需两级 select（单级 select 随机） | 主循环代码有两级 select；`TestProposalRoundNoMixedInput` 断言被插队请求的先后顺序 | done |
| P3-3 | `SnapshotStore.Open()` 的 `io.ReadCloser` 必须在装完/出错路径都 `Close` | `recover.go` 与 `Reset` 路径各有一处 defer/显式 Close；评审逐行核 | done |
| P3-4 | 运行中装快照导致的「self 已非 voter」要补移除观测（没有 `EntryConfigChange` apply 事件） | `TestRemoveSelfViaSnapshot`：装快照后 group 停、`Status().Failed == ErrRemoved` | done |
| P3-5 | `Stop` 与执行中 Effect 的串行语义：loop 跑完当前一轮才退，`wal.Close`/`SM.Close` 在 loop 退出之后 | 代码顺序 + `TestConcurrentAPIStop`（Stop 幂等、无 `-race` 报错且无竞态） | done |
| P3-6 | G3 的 fsync 计数措辞（`LogStore.Sync` 恰 1 次、`MetaStore.Save` ≤ 2 次）与 G13 起点不写死（连续且末值 == 最后一次返回的 index） | `TestProposalRoundBatching` 的计数断言按此写 | done |


_closed by T-32R（skiff-fx1，`89dc408` verdict 11：6/6 done，逐条给了代码位置+用例）与 T-32T（skiff-fx3，`ccbb908` §6：6/6 打勾 + 文件行号）。P3-1 备忘：errProposalKind 路径无专项注入用例；P3-6 备忘：Sync 断言写成 ≤ rounds（单轮 burst 实测恰 1 次）。_
