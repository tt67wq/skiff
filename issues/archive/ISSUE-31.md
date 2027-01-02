# ISSUE-31 — AtomicWriteStream：Rename 成功但 SyncDir 失败时返回错误、目标却已是新内容（注释/doc 承诺「失败=旧内容保留」）

- **状态**: closed
- **发现于**: T-8 L0 正确性评审（`reviews/T-8-correctness.md` @ `5bfb2c8`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx1 / T-8
- **严重程度**: medium
- **blocker_kind**: doc_or_semantics

## 现象

`internal/fileutil/atomic.go:50-55`：`os.Rename` 成功后 `SyncDir(dir)` 失败 → 返回错误，但目标文件已被替换成新内容；defer 的 `os.Remove(tmpName)` 删的是不存在路径（无害）。
注释 `:22-23` 与 `docs/L0.md` §2.1 承诺「任何一步失败……目标文件保持旧内容」——**不成立**。

实证（T-8 探针，chmod 目录 0o333 强制 SyncDir 失败，rename 只需 w+x 仍成功）：
`err=open …: permission denied target="new" files=[state]`。

## 影响

调用方（`meta.Store.Save`、`snapshot.Store.Save`）若按「失败=旧内容保留」回滚内存状态或重试旧值，会与磁盘新值不一致。
更深处：rename 已生效但目录 fsync 未完成时断电，重启后 rename 可能丢失（回到旧内容）——该错误路径下新旧两种结局都可能。

## 处置

- [x] 注释 + `docs/L0.md` §2.1 写清阶段语义（Rename 之前失败 → 旧内容保留；Rename 之后 SyncDir 失败 → 目标可能已是新内容，且断电后可能回退旧内容）
- [x] 或返回值区分阶段（如 `ErrDurable` 包装），由调用方判断

级别 P2（无已确认数据损坏，错在把话说满）。


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
