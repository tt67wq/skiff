# ISSUE-42 — `MkdirAll(普通文件下的子路径)` 错误文案与原样透传方针的注记

- **状态**: closed
- **发现于**: T-10R 评审 P3-3（`reviews/T-10-review.md` @ `skiff-fx1` `fa63947`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-10R
- **严重程度**: low
- **blocker_kind**: docs_only

## 现象

`fs.go:47` `MkdirAll(file)` → `fileutil: … exists and is not a directory`（带包名前缀，好）；
`MkdirAll(file/child)` → 裸 `stat …: not a directory`（`os.Stat` 的 ENOTDIR 原样透传）。
行为都正确（都报错），只是两条路径文案风格不一致。与「OS 错误原样返回」既定方针相容。

## 处置

- [x] conductor 判断：**不改实现**，在 `docs/L0.md` §2.1 或 §2.2 加一句注记「子路径位于普通文件下时返回 os 的 ENOTDIR 原样错误」；若判定要统一文案则再开任务（会动实现，需改测试）


_closed by T-14（文档注记，交付 `6a7b1ad`；conductor 自查合入）_
