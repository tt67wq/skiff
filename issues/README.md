# issues — 未关闭问题单

> 关闭的 issue 已归档到 [`issues/archive/`](archive/README.md)（40 条）。本目录只留 open 的。
> 编号不复用：新 issue 取现有最大编号 +1。

| # | 严重程度 | 标题 |
|---|---|---|
| [3](ISSUE-3.md) | medium | Append 批内失败留下部分写入，失败语义未定义 |
| [4](ISSUE-4.md) | medium | D12「os 只允许在 fileutil」与实现不符 |
| [5](ISSUE-5.md) | medium | storage.ErrCorrupt 从未被返回，错误词汇不统一 |
| [21](ISSUE-21.md) | medium | CompactBefore 把 boundary 钳到 lastIndex，偏离文档语义 |
| [37](ISSUE-37.md) | low | L0 API 表达力缺口（ReadFrame 不返回消耗字节数、Truncate 形状是路径版、Encoder 无上限） |
| [39](ISSUE-39.md) | medium | chunkSize 预算从 O(n) 变 O(n²)：大批量 Append 延迟平方增长 |
| [44](ISSUE-44.md) | low | `internal/raft` 测试 harness 留在生产文件，生产包传递依赖 L2 transport / memstore |
| [45](ISSUE-45.md) | low | ReadIndex 放行粒度与 dragonboat 不同：skiff 只放当前 ctx，dragonboat 前缀批量放行 |
| [48](ISSUE-48.md) | low | 高 term RequestVote 重置选举计时（无 KE 变体）：可被反复压制某节点竞选（low） |
| [50](ISSUE-50.md) | medium | L3 `advanceCommit` 空读仍推进 `appliedIndex`：follower 提交出「appliedIndex 前进但 `EffectApply.Entries` 为空」缝隙 |
| [51](ISSUE-51.md) | medium | L3 无 inflight 重发定时器 + `stepPreVote` 接收方 lease 检查在等步驱动下活锁 |
| [52](ISSUE-52.md) | low | L4 遗留 P3 ×4（T-32R2 / T-32T2 / T-32R）：m1 钉住不稳、docs 措辞、errProposalKind 注入用例、walOpener 形状 |
| [53](ISSUE-53.md) | low | Host.Join 首启等待态（L6）：新节点以目标成员表首启 + PreVote 常开的局限与上游等待态 |
| [54](ISSUE-54.md) | medium | L4 `RequestReadIndex` 用 `context.Background()` 提交：忙 loop 下调用方 ctx 无法中断（L5 绕行） |
