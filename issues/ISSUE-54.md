# ISSUE-54 — L4 `Group.RequestReadIndex` 用 `context.Background()` 提交：忙 loop 下调用方 ctx 无法中断

- **状态**：open
- **发现**：T-43（L5 `internal/session` 实现，fx1 @ `c95c76d`）「发现 #1」
- **位置**：`internal/group/request.go:152`（`RequestReadIndex` 传 `context.Background()` 进 `submit`）+ `internal/group/group.go:406-431`（`submit` 的 `ctx.Done()` 只在**提交/等待 reply** 两个 select 里生效）

## 现象

`RequestReadIndex(ctx uint64) error` 用 `context.Background()` 提交：当 loop 忙（如 `SM.Lookup` 阻塞、大 `SaveSnapshot` 同步路径、长 `Update`）时，
`g.reqCh <- req` 这一路 select 会一直阻塞到 loop 取走请求为止，**调用方的 deadline 无法中断**。
`docs/L5.md` §3.4 伪码（`SyncRead` 直接顺序调 `RequestReadIndex`）照抄会让不变量 **S5**（ctx 到期必返 `ctx.Err()`）在忙 loop 场景失效。

## 现行处置（L5 侧绕行，未改 L4）

`internal/session/read.go` 把 `RequestReadIndex` 放到一个短命 goroutine 里提交，`SyncRead` 用 `select` 与调用方 `ctx` 赛跑：
超时即返回 `ctx.Err()` 并 `CancelReadIndex(id)`。代价：每次读起一个短命 goroutine（T-43 报告「已知风险」第 1 条）。

## 建议修法（L4，待拍板）

`RequestReadIndex(ctx uint64)` 签名不带调用方 ctx（D8/PLAN §2 的 L4 API 表）→ 两个选项：
1. 改签名 `RequestReadIndex(ctx context.Context, id uint64) error`（PLAN §2 / docs/L4.md §2.1 / docs/L5.md §3.4 同步改）——最干净，L5 可去掉赛跑 goroutine；
2. 保持签名，内部给提交路径加短超时（不好：超时值拍脑袋）。
倾向 1，但会动已定稿的 L4/L5 文档与 API 表 → 等 L5 三签完成后统一处理（别在评审中顺手改）。

## 相关

- `docs/L5.md` §3.4（伪码）/ §4 S5；`docs/L4.md` §2.1（`RequestReadIndex(ctx uint64)` 行）；ISSUE-45（ReadIndex 粒度，同域但不同问题）。
