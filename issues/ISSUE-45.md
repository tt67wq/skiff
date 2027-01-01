# ISSUE-45 — ReadIndex 放行粒度与 dragonboat 不同：skiff 只放当前 ctx，dragonboat 前缀批量放行

- **状态**: open
- **发现于**: 2027-01-01 与 dragonboat `internal/raft` 源码对照（conductor 手工对比，非评审产出）
- **来源**: 源码对照
- **关联 worker / 任务**: 无（待派）
- **严重程度**: low
- **blocker_kind**: unverified_semantic_difference

## 现象

两边 ReadIndex 状态结构几乎同构（dragonboat `internal/raft/readindex.go:27-33` 的
`pending map[SystemCtx]*readStatus` + `queue`；skiff `internal/raft/state.go` 的
`reads map[uint64]*readStatus` + `readQueue`），但**凑够多数后的放行粒度不同**：

- **dragonboat**：`readIndex.confirm`（`readindex.go:77-115`）在确认某个 ctx 后，把 `queue`
  里**到该 ctx 为止的所有更早条目**一并返回放行（`cs` 累积到 `pctx == ctx` 后整段切掉），
  并把这一批的 `index` 统一改写成被确认那条的 `index`。
- **skiff**：`ackRead` → `releaseRead(ctx)`（`readindex.go:103-138`）**只放行命中的那个 ctx**，
  从 `reads` 和 `readQueue` 双删；其他队列里的读不动。

## skiff 为什么可能没问题（读代码推断，未验证）

- 每个 ctx 有**自己的一轮**带 ctx 的心跳：`recordRead` → `broadcastReadRound(ctx)`
  （`readindex.go:46-81`）；`readOnlyCommitted == false` 时先排队，当前 term 条目提交后
  `promoteReadyReads`（`readindex.go:83-101`）给队列里每个未 ready 的读各发一轮心跳。
- ack 按 `Hint == ctx` 精确匹配（`ackRead` 查 `s.reads[ctx]`，`!ok || !rs.ready` 直接丢弃），
  所以早到的读**不会**被后来的 ack 误放，也不会被吞；它们只等自己那轮的多数回显。

## 仍未验证 / 潜在风险

1. **没有任何用例钉住"队列里排前面的读不会被后面的读卡死/吞掉"**：现有 `TestReadIndex` /
   `TestReadIndexCancel` 没有构造「两个读排队（`readOnlyCommitted == false` 期间入队）→
   提交后分别放行」的场景，也没有差分测试对比两边行为。
2. **没有重发机制**：`rs.ready == true` 之后那一轮心跳若 `HeartbeatResp` 丢失（分区、丢包），
   skiff 不会自动重发该 ctx 的轮次（周期心跳 `Hint = 0`），该读会一直挂着——必须由 L5 的
   deadline / `CancelReadIndex(ctx)` 兜底。L5 契约需要明确写这一条（dragonboat 同样没有
   重试，靠上层 ctx 超时；但 skiff L5 文档尚未定稿，别漏）。
3. **性能差**：N 个排队读 ⇒ `promoteReadyReads` 发 N 轮全员心跳（dragonboat 一次确认顺带
   放行前缀）。首版可接受，记录在案。

## 处置建议

- L5 文档起草时补一条契约：**读请求超时由 L5 负责取消（`CancelReadIndex`），L3/L4 不重发**。
- 补一个 `internal/raft` 用例或 L5 用例：两个读在 `readOnlyCommitted == false` 期间排队 →
  noop 提交后各自被自己的轮次放行，且先入队的那个不会被后入队的 ack 提前放行或饿死。
- 若要严格对齐 dragonboat 的前缀批量放行，属于可选优化，不阻塞后续层。

## 回填（T-29 审计 `reviews/T-29-audit.md` §6）

- dragonboat 前缀批量放行的安全性依赖两条专用防线：`readindex.go:50-58` 的 addRequest index 单调 panic，
  与 `:101-104` 的 confirm index 统一改写；skiff 每读独立轮 + 独立 index，两条都不需要。
- 审计仍记为未验证：排队两读不饿死用例 + L5 读超时契约（原处置不变）。
