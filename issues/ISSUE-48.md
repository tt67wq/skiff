# ISSUE-48 — 高 term RequestVote 重置选举计时（无 KE 变体）：可被反复压制某节点竞选（low）

- **状态**: open
- **发现于**: T-29 审计（skiff-fx1，报告 `99622e4`，`reviews/T-29-audit.md` A-4）
- **来源**: 审计
- **关联 worker / 任务**: skiff-fx1 / T-29
- **严重程度**: low
- **blocker_kind**: unverified_semantic_difference

## 现象

- dragonboat：高 term RequestVote 走 `becomeFollowerKE`（`raft.go:1521-1529`），**不重置** electionTick
  （注释明示防「慢 tick 节点永远选不上」）。
- skiff：`state.go:230-234` 高 term 一律 `resetElectionDeadline`。
- 失效场景：故障/恶意节点每 E-1 tick 发 term+1 的 RequestVote（日志落后会被拒但 term 已抬），
  目标计时反复清零永远到不了选举超时；若目标恰是唯一日志最新节点则活性受损。
  PreVote 恒开不挡直接发的正式 RequestVote（接收端无预投票检查）。

## 处置

活性非安全问题，低优先级：可选「高 term 退位不重设计时」或 §3.1 文档说明接受该活性风险。
不阻塞后续层；等 L4/L7 再议。
