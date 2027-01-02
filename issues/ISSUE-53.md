# ISSUE-53 — L4 无「join 等待态」：新节点空目录首启必须借道「目标成员表含自己」

- **状态**: open
- **发现于**: T-41 评审（fx2 `6c98fb7` P1-2）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-41；`docs/L6.md` v2 §3.3（Join 口径，D-L6-11）
- **严重程度**: medium
- **blocker_kind**: doc_checkpoint

## 现象

`internal/group` 的恢复路径要求「无快照时 `Peers` 非空」（`recover.go:111`），`raft.NewState` 也用本次 `Peers`
建 `initVoters`（`state.go:142-146`）。因此第 4 个节点（空目录）要加入既有 3 节点集群时没有「等待 leader 带配置来」
的启动态：传 `Members=[1,2,3]` 被 `StartCluster` 校验拒（不含 nid），传 `[4]` 会自选 leader 干扰集群。

## 现行处置（L6 v2 已拍板，不需要改 L4）

新节点以 **变更完成后应有的成员表（含自己）** + 全量 `Nodes` 首启（例 `Members=[1,2,3,4]`）。安全性：
PreVote 常开 → 空日志新节点拿不到预投票、不涨 term；日志落后 → 不会被投票也不会当选；单步变更只差一个节点，
提交前原集群 quorum 仍按 `{1,2,3}` 算。`AddNode` 与起新节点顺序不敏感。
局限：调用方必须知道目标成员表，且必须与 `AddNode` 的最终成员表一致（不一致无检测手段）。

## 将来（L4 v6 可选，非必须）

允许「空 `Peers` + 空快照 = join 等待态」：节点以空 voters 启动、只被动接受更高 term 的 AppendEntries /
InstallSnapshot，待日志里出现配置条目后才参与投票。届时 L6 Join 可退化为 `Members` 空。
