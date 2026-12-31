# ISSUE-4 — D12「os 只允许在 fileutil」与实现不符

- **状态**: open
- **发现于**: T-2（`reviews/T-2-contract.md` @ `33065a3`），被审 main @ `7c403c66`（L1 实现 `beb29b1`）
- **发现时间**: 2026-12-31T10:30:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-2
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（已本地复现）

## 现象

PLAN.md D12 写「`os` 调用只允许出现在 `internal/fileutil`」。实际 `internal/wal`、`internal/snapshot`、
`internal/meta` 都直接 import `os` 并调 ReadDir/OpenFile/Open/Remove/ReadFile（写路径收口、读与删不收口）。

## 复现

```bash
grep -rn '"os"' --include='*.go' internal/ | grep -v _test
```

## 影响范围

文档与实现偏差；`fileutil.Truncate` / `TempFile` 在仓库内零调用（死代码）。

## 处置

- [ ] 二选一：把读/删原语补进 fileutil；或修订 D12 措辞为「文件系统写原语只在 fileutil」


## 备注

- T-3（P3-5）记录同一 `os` 直调问题，并指出其影响：无法用内存盘注入 IO 错误。
- T-1 P2-3 记录同一 `os` 直调越界。


## T-9 评审补充（L0 视角，`reviews/T-9-contract.md`）

- `git grep '"os"' -- '*.go' | grep -v _test`：wal/snapshot/meta 三包 **18 处**直接 os 调用（ReadDir/OpenFile/Open/Remove/ReadFile）。
- 根因（L0 视角）：fileutil 的 API 面只收敛了**写/持久化**路径，读目录/开文件/删文件没有封装 → 上层必然绕过；且 `fileutil.Truncate`/`TempFile` 全仓**零调用**。
- 二选一：
  1. fileutil 补 `ReadDir/Open/OpenFile/Remove/ReadFile` 薄封装 + 把 Truncate 改成句柄版 → D12 字面成立；
  2. 修订 D12 措辞为「文件系统**写/持久化**原语只在 fileutil；只读与删除可直接 os」，并删掉零调用的 Truncate/TempFile 或给它们找到真实用途。
- 评审倾向方案 2（成本低、诚实）；方案 1 收益是未来 VFS 替换面完整。**待用户拍板。**
