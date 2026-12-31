# ISSUE-32 — 原子替换后文件权限从 0644 静默变 0600（CreateTemp 默认 mode）

- **状态**: closed
- **发现于**: T-8 L0 正确性评审
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-8
- **严重程度**: medium
- **blocker_kind**: real_defect

## 现象

`internal/fileutil/atomic.go:26` `os.CreateTemp` 固定 0600 → rename 覆盖后目标文件权限变 0600。
T-8 探针：0644 的 `state` 被 `AtomicWrite` 覆盖后变 `-rw-------`；`snapshot/*.snap`、`meta/state` 全走此路径，**wal 段不走**（仍 0644）→ 同一节点目录权限不一致。

## 影响

单用户部署无碍；换 uid 的运维/备份进程、多进程读快照会突然 EACCES。行为未写进任何文档。

## 处置

- [x] 二选一：rename 前 `tmp.Chmod(0o644)`（或继承旧目标 mode）；或文档写明「原子写产物为 0600」


## T-10R 评审补记（`skiff-fx1` @ `fa63947`，pass）

- 实现照 conductor 取舍：rename 前 `tmp.Chmod(0o644)`，新文件与覆盖统一 0644；T-10R 证实 meta/state 与 snapshot 从 0600 变 0644，与 wal 段一致，T-8 指出的不一致消除。
- P3 保留意见：**已有 0600 文件被 AtomicWrite 覆盖后会被静默拓宽成 0644**（探针 `TestProbe0600Widened`）。若将来上层把敏感数据落盘并刻意收紧权限，会被拓宽；建议 docs §2.1 加一句说明（随 T-10 合入后再处理或留待 ISSUE-4）。


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
