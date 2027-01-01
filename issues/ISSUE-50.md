# ISSUE-50 — L3 `advanceCommit` 空读仍推进 `appliedIndex`：follower 提交出「appliedIndex 前进但 `EffectApply.Entries` 为空」缝隙

- **状态**: open
- **发现于**: T-32 实现（skiff-fx2 报告 `9fcd9ad` §偏差③ / 附录；T-32R 评审 `89dc408` verdict 3/10 与 T-32T 签核 `ccbb908` §5 偏差③ 复判）
- **来源**: 实现期发现的 L3 契约缝隙（不改 L3，L4 兜底）
- **关联 worker / 任务**: skiff-fx2 / T-32、T-32R、T-32T
- **严重程度**: medium
- **blocker_kind**: real_defect

## 现象

L3 的 follower 在**单次 `Step`** 里收到 AppendEntries 后 `advanceCommit` 推进 `s.appliedIndex`，但那一轮 L3
读 `LogView`（L4 的 `baseView`/`overlayLog`）时**本轮 `Persist` 尚未执行**，新条目还不在日志里 →
`EffectApply.Entries` 为空（或只含本轮之前已落盘的部分）。净效果：**`State.AppliedIndex()` 跑在 L4 已执行的
apply 水位之前**，「AppliedIndex 前进 = 对应条目已通过 `EffectApply` 交付」这条不变量不成立。

L4 侧症状：每个 follower 每轮的正常路径都要靠 T-32 偏差③ 的 `afterRound` 追赶（检测 `st.AppliedIndex() > g.applied`，
从 wal 读缺口补 apply）才能把水位对齐——兜底变成了正常路径。

## 危害

- 依赖「`EffectApply` 覆盖全部 applied 推进」的任何上层（L5 `LookupAfter` 的 applied 判断、快照点计算）都可能看到
  水位与 SM 内容不一致的窗口（L4 在轮末已补平，窗口限于一轮之内，且 loop 串行不让出 → 目前不可观测）。
- 一旦有人去掉/写错 L4 的追赶兜底，SM 会静默漏 apply（G5「SM 状态 == 快照 + 已提交日志」破坏）。
- 兜底路径每轮都在走：`Read` 开销 `O(applied 缺口)` + `doApply` 断言多一道，语义噪声。

## 复现

`internal/group` 的 3 节点用例（如 `TestInstallSnapshotReset` 的尾部追平）：允许 `EffectApply.Entries` 为空后
靠 `afterRound` 追平；若把 `afterRound` 的追赶块注释掉，`TestInstallSnapshotReset` FAIL（T-32T 变异 m10 实证：
`snapshot_test.go:62 victim never caught up 12 vs 13`）。

## 处置

- [ ] L3：`advanceCommit` 在 `len(entries)==0`（本轮 L3 读到的日志不含新提交条目）时**不推进** `appliedIndex`
      （或把新提交的 `[]storage.Entry` 直接塞进 `EffectApply`，不依赖 `LogView` 再读）。
- [ ] L3 修好后：`docs/L3.md` §2.3/§2.1 写明「`AppliedIndex()` 前进必有对应 `EffectApply` 覆盖」，
      评估 L4 `afterRound` 追赶块能否降级为防御性断言（保留亦可，但文档要说清它是兜底）。
- [ ] 补 L3 单测：follower 单次 Step 收到 3 条并提交 → 该轮 `EffectApply.Entries` 非空且覆盖全部新 applied。

## 相关

- L4 侧兜底：`docs/L4.md` §3.4 第 6 条（v4，T-32 偏差③）。
- 相关但独立：ISSUE-51（L3 重发定时器 / PreVote lease）。
