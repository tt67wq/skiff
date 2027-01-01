# ISSUE-46 — `stepAppendEntries` 缺「已提交前缀不可截断」守卫：异常高 term 消息可静默覆盖已提交条目并回滚已提交成员变更

- **状态**: closed
- **发现于**: T-29 审计（skiff-fx1，报告 `99622e4`，`reviews/T-29-audit.md` A-1 / A-2）
- **来源**: 审计
- **关联 worker / 任务**: skiff-fx1 / T-29
- **严重程度**: high
- **blocker_kind**: real_defect

## 现象

- dragonboat 有**双 panic 防线**把「覆盖已提交前缀」当作不变量违反：`internal/raft/logentry.go:293-295`
  （`conflictIndex <= committed` → panic）与 `:307-309`（追加首条 `<= committed` → panic）。
- skiff `internal/raft/replication.go:162-183` 的条目分类只看 index/term，**不看 `s.commitIndex`**；
  `docs/L3.md` §3.3 也没有对应句子。
- T-29 用**行为探针实证**（`/tmp/t29probe` 副本，已清理）：3 节点提交 idx=2 后，伪造
  `AppendEntries{Term: +5, LogIndex: 1, Entries: [{Index:2, Term:+5, Data:"EVIL"}]}` →
  已提交条目被覆盖为 term 6，`commitIndex` 保持 2 不回退，无 panic、无拒绝。
- 同根连带（A-2）：`membership.go:102-125` 的截断回滚重放**不区分已提交**。已提交的 Remove 配置被截
  → 被移除节点复活进 voters、`everRemoved` 同步回滚（C2「移除不可加回」被绕过）；已提交的 Add 被截
  → 本节点按旧配置算 quorum、其它节点按新配置，口径分裂。

## 会不会出事

- **正常协议运行不可达**：当选限制保证新 leader 含全部已提交条目（I2/I3 归纳成立）。
- 可达路径是 bug / 伪造 / 存储损坏 → skiff 会**静默接受已提交数据被篡改**；I2/I3 只存在于
  harness 断言，生产无检测。skiff 的 fail-stop 契约（§2.3）只覆盖 Effect 执行失败，
  不覆盖「协议不变量被违反的输入」。

## 建议修复（TDD）

- `stepAppendEntries` 分类循环加守卫：`e.Index <= s.commitIndex` 且 term 不匹配 → 不截断
  （整条消息拒绝或忽略，**拒绝形态待 conductor 决定**：Reject with Hint=commitIndex vs 忽略整条）。
- `docs/L3.md` §3.3 补一句「已提交前缀不可截断（论文 §5.4.2 推论）；冲突命中已提交区 = 非法输入」；
  §3.7 补「已提交配置条目不可被截断（由 §3.3 守卫保证）」。
- 测试两条：伪造高 term 覆盖已提交普通条目被拒；伪造高 term 覆盖已提交 ConfigChange 被拒且
  voters/everRemoved 不变。
- A-1 落地后 A-2 自动关闭。

## 处置（T-30，2026-01-01）

- 采用 **Reject 形态**（用户拍板）：`replication.go` 条目分类循环里 `e.Index <= s.commitIndex` 且非幂等匹配
  （term 不同或 `Term(e.Index)` 报错）→ 整条 AppendEntries 拒绝：`Reject=true`、`Term` 回显 `msg.Term`、
  `Hint = s.commitIndex`、`stats.Rejected++`，零副作用（不截断/不持久化/不提交/不应用成员变更）。
- A-2 随之关闭：已提交配置条目被覆盖同样落入守卫（`TestCommittedConfigNotRolledBack` 用 committed Remove 3 验证，
  voters/everRemoved 不变）。
- 用例：`TestCommittedPrefixNotTruncated`（含「未提交尾部」边界段，杀 Hint 变异）、
  `TestCommittedConfigNotRolledBack`、`TestMixedOrderConflictRejected`（混合序回归钉，杀 `&& !haveTrunc` 变异）。
- 文档：`docs/L3.md` §3.3 已补守卫句 + Hint 回路半句；§3.7 已补「已提交配置条目不可截断」。
- 链条：T-30 红 `afb7511` → 绿 `d9faf3c`；T-30P `36f29c8`；T-30P2 `1d5ffec`；评审 T-30R/T-30R2 pass、
  签核 T-30T2 pass @ `1d5ffec`（7/7 变异杀）。

_closed by T-30（评审 T-30R2 pass + 测试签核 T-30T2 pass @ 1d5ffec）_
