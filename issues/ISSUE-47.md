# ISSUE-47 — Remove-self 窗口期 leader 的 self 票：提交/读确认可能被多算一票

- **状态**: open
- **发现于**: T-29 审计（skiff-fx1，报告 `99622e4`，`reviews/T-29-audit.md` A-3）
- **来源**: 审计
- **关联 worker / 任务**: skiff-fx1 / T-29
- **严重程度**: medium
- **blocker_kind**: unverified_semantic_difference

## 现象

- dragonboat：Remove 配置在 apply 时生效，leader 移除自己后**立即** becomeFollower（`raft.go:1255-1257`），无窗口。
- skiff（append 即生效）：`membership.go:72-77` 的 Remove-self 在 append 时就把自己从 `voters` 删掉，
  但 `removed` 要等**提交**才置位（`commit.go:53-55`），期间 `role` 仍是 Leader。窗口内：
  - (a) `Propose` 仍接受（只查 `removed`）；
  - (b) `recordRead` 预置 self-ack（`readindex.go:54`）而 self 已非 voter——acks 多一张不该算的票；
  - (c) `maybeCommitLeader` 把 self=`lastIndex` 放进 matches（`commit.go:20`），同样多算一票；
  - 而 `quorum()` 已按新 `voters` 算（`state.go:179`）⇒ 自票虚增等效放宽一票。
- 例子：3→2（Remove leader 自己）后 quorum = 2（{2,3}），窗口内 leader 自票 + 1 个剩余 follower
  即凑满 —— 正确语义应是两个剩余节点都确认。**提交与读确认都可能提前**。

## 待验证

构造用例：3 节点 Remove leader 自己，append 后 commit 前隔离一个剩余 follower，观察
commit / ReadIndex 是否仅凭 leader 自票 + 另一 follower 推进。若推进 → 判 P1 修复
（self 计票前查 `voters[s.id]`，或 Remove-self append 即停读/停提议）；不推进 → 文档 §3.7 dying 段
补窗口语义即可。

## 处置

- 建议与 ISSUE-46 同轮：先补用例（TDD 红）证实，再按结论决定修或补文档。
