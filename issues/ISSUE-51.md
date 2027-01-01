# ISSUE-51 — L3 无 inflight 重发定时器 + `stepPreVote` 接收方 lease 检查在等步驱动下活锁

- **状态**: open
- **发现于**: T-32 实现（skiff-fx2 报告 `9fcd9ad` §偏差⑤ / 上游缝隙汇总；T-32R 评审 `89dc408` verdict 9/10 采信；T-32T 签核 `ccbb908` §5 偏差⑤）
- **来源**: 实现期发现的 L3 行为缝隙（L4 测试 harness 规避，未改 L3）
- **关联 worker / 任务**: skiff-fx2 / T-32
- **严重程度**: medium
- **blocker_kind**: real_defect

## 现象（两条，同属 L3 时间/重发模型）

1. **无 inflight 重发定时器**：L3 是 stop-and-wait 复制，一旦 follower 的 AppendEntries/InstallSnapshot 在途
   消息丢失（真实 TCP 断连/分区），leader 的 progress 停在 inflight，**没有心跳超时重探**（etcd/raft 的
   `tickHeartbeat` 会重置 inflight）。
2. **`stepPreVote` 接收方 lease 活锁**：L3 要求接收方自己的选举计时器已过期才回 PreVote 赞成票；等步驱动
   （每轮一起 tick 所有节点）会让所有节点**同时**互相拒绝，2 节点下活锁（真实时钟下随机抖动会自然错开）。

## 危害

- (1) 真实丢包/分区恢复后 follower 可能**永久**追不上（要等下一次 leader 变更）；TCP 用例里靠「重选后新 leader
  全新 progress」绕过 → L6 上线的真实网络里有可用性风险。
- (2) 只影响测试驱动形状（生产 tick 来自真 ticker，相位错开），但会让测试必须写 `primeElection` 之类的
  确定性破对称手法，脆弱且掩盖「谁是发起者」的语义。

## 复现

- (1) T-32 `TestInstallSnapshotReset`：必须用「暂停投递 relay（缓冲不丢）」代替分区才能通过；
  `TestKillOneNodeStillWorks` 把重启节点的追平断言放到「重选之后」才能通过（T-32 报告 §偏差⑤）。
- (2) 2 节点同时喂 tick：PreVote 双向被拒，选不出主；`primeElection`（先单独 tick 一个节点过 deadline）才通过。

## 处置

- [ ] L3：`tickHeartbeat` 时若某 follower progress 处于 inflight（超过 `HeartbeatTick` 或 1 个选举窗口未 ack）
      → 清 inflight 重发（AppendEntries 或 InstallSnapshot）。
- [ ] L3：评估 `stepPreVote` 的接收方 lease 检查（或至少允许同 term 的 PreVote 免 lease）；并在 `docs/L3.md`
      写明该检查的可测后果。
- [ ] 补 L3 单测：丢 1 条 AppendEntries → 若干 tick 后重发并追平；2 节点同 tick PreVote 能选出一个 leader。
- [ ] 修好后：T-32 的 `primeElection` / 暂停 relay / 追平时机三处 harness 规避可撤销（留给 L4 后续任务）。

## 相关

- `docs/L4.md` §7 测试清单（v4 未改这些用例的规避形状）。
