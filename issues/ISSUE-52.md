# ISSUE-52 — L4 遗留 P3 ×4（T-32R2 / T-32T2 / T-32R）：m1 钉住不稳、docs 措辞、errProposalKind 注入用例、walOpener 形状

- **状态**: open
- **发现于**: T-32R2（fx1 `60ccede` §四 P3-a/P3-b + 修复清单）、T-32T2（fx3 `0d98068` §5 可选探针）、T-32R（fx1 `89dc408` verdict 11 P3-1）
- **来源**: 评审/签核遗留 P3（不阻塞合入）
- **关联 worker / 任务**: skiff-fx1 / T-32R2、skiff-fx3 / T-32T2
- **严重程度**: low
- **blocker_kind**: test_gap / doc_checkpoint

## 条目

| # | 内容 | 现状 | 处置 |
|---|---|---|---|
| P3-a | `docs/L4.md` §2.1 等待者表半句措辞（「已 apply 的查本轮结果表，再查等待者表」易读成串行双查；实现是二选一） | **已修**（`docs/L4.md` 改为「同轮内已 apply 的查表；未 apply 的注册等待者表，由后续 doApply 交付」，标 T-32R2 P3-a） | done |
| P3-b | **m1（mergePersists 的 Commit 取最后）钉住不稳**：T-32R2 复跑 m1 未杀成——单 voter 合并批里最后一个 Persist 的 commit == 批前已提交水位（L3 乐观推进发生在 appendEntries 的 maybeCommitLeader，晚于 persist 捕获），单节点场景 m1 语义等价；上轮击杀靠多节点用例时序碰巧 | **已修**（T-33 `3ceffb6`：`TestEffectOrder/mergePersistsHardState` 合成 3 个 Persist，断言 `Commit==ps[0]`、Term/Vote==最后、Entries 拼接、其余字段取 ps[0]；m1 变异红：新子测 FAIL 且旧 22 名 21 PASS/1 FAIL，还原后 PASS） | done |
| P3-c | `errProposalKind`（proposal 轮出现 `TruncateAfter`/`Reset` → fail-stop）路径无专项注入用例（T-32R verdict 11 P3-1；T-32Q 报告列为可选未做） | 缺口 | 白盒注入：让 proposal 轮产生 Truncate/Reset Effect → 断言 fail-stop（`Status().Failed != nil`） |
| P3-d | `walOpener` 是包级 `var` 缝（`recover.go:19`），约束已入 `docs/L4.md` §7（禁 `t.Parallel`、defer 还原），grep 为空、`-count=2` 干净 | 可接受（T-32R2 §二判 P3 形状备注） | 暂不动；若 L6 需要多处注入 wal 选项，届时改 `Config` 字段注入 |

## 备注

- T-32T2 的可选探针（删 `effect.go` 每轮清空 `roundValues`）判**近似等价变异**：`roundValues` 以 index 为键、index 全局单调，跨轮残留不会被新轮命中；清空只是内存卫生 → 不列缺口（fx3 §5 已论证）。
- 以上均为 P3，不阻塞 L4 合入（`eafc312`）；按 backlog 排到 L5/L6 之前或顺手修。
