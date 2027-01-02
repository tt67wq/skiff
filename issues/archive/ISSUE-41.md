# ISSUE-41 — docs/L0.md 缺一句「统一 0644 会拓宽既有 0600 文件」

- **状态**: closed
- **发现于**: T-10R 评审 P3-2（`reviews/T-10-review.md` @ `skiff-fx1` `fa63947`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-10R
- **严重程度**: low
- **blocker_kind**: docs_only

## 现象

`AtomicWrite`/`AtomicWriteStream` 在 rename 前无条件 `tmp.Chmod(0o644)`（ISSUE-32 取舍）。探针 `TestProbe0600Widened` 实证：**已有 0600 文件被覆盖后变 0644**。当前调用方（meta/state、snapshot）无保密需求且与 wal 段 0644 一致化是净改善；但将来上层若把敏感数据走 AtomicWrite 落盘并刻意收紧权限，会被静默拓宽。

## 处置

- [x] `docs/L0.md` §2.1 加一句：「原子写统一落 0644，**会覆盖既有文件更严的权限**（如 0600）；需要保密的调用方不要走这条路径」（措辞以实现为准，别改实现）


_closed by T-14（文档注记，交付 `6a7b1ad`；conductor 自查合入）_
