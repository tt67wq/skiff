# ISSUE-35 — docs/L0.md 与实现/现实偏差（PutBytes 重名注记失效、NewDecoderWithMax 未入文档、maxLen==0、快照数据不是帧、%w、Truncate 早退）

- **状态**: closed
- **发现于**: T-9 L0 契约/测试评审
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-9
- **严重程度**: low
- **blocker_kind**: doc_drift

## 明细

| 项 | 文档 | 现实 |
|---|---|---|
| F1 | §1.2「PutBytes 重名，写端用 PutBytes」 | 已无重名（Encoder 只有 PutBytes）；注记是历史残留 |
| F1 | §1.3 未列 `NewDecoderWithMax` | 存在（`decoder.go:24-29`，非正 max 回退默认），测试也只有 66.7% |
| F2 | §1.5 没说 `ReadFrame` 的 `maxLen == 0` 语义 | 代码注释写清：0 = 只受 MaxFrameSize 约束 |
| F3 | §1.6「快照：第一个帧是 meta，后面是状态机数据**帧**」 | 实际 meta 帧 + **裸字节流**（L1 §4 与实现一致） |
| F4 | §2.1「返回用 %w 包装」 | 裸 `return err`（见 ISSUE-34-3） |
| F4 | §2.4 未提 `size == 当前大小` 早退、负数拒绝 | 实现如此（测试已钉） |


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
