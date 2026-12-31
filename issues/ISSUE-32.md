# ISSUE-32 — 原子替换后文件权限从 0644 静默变 0600（CreateTemp 默认 mode）

- **状态**: open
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

- [ ] 二选一：rename 前 `tmp.Chmod(0o644)`（或继承旧目标 mode）；或文档写明「原子写产物为 0600」
