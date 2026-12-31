# ISSUE-33 — L0「原子写崩溃点」测试同义反复（不调用被测代码）；SyncDir 变异存活；AtomicWriteStream 失败路径零覆盖

- **状态**: closed
- **发现于**: T-9 L0 契约/测试评审（`reviews/T-9-contract.md` @ `d8dd290`）
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-9
- **严重程度**: medium
- **blocker_kind**: test_gap

## 现象

`docs/L0.md` §2.6 清单「崩溃点模拟：只建 tmp 不 rename → 目标文件不存在（旧内容不变）」对应的测试 `TestAtomicWriteCrashPoint` 是手工写 tmp + stat，**没有执行 AtomicWriteStream 的任何代码**（删掉实现该测试照样过）。
变异测试（10 个变异，8 杀 2 存活）：**`AtomicWriteStream` 去掉 SyncDir 存活**；`Decoder.Bytes` `n > max`→`n >= max` 存活（归 ISSUE-36）。
覆盖率：`AtomicWriteStream` 78.3%，Sync/Close/Rename/SyncDir 失败路径**全没测**；`AtomicWrite` 短写分支、`SyncDir` open 失败、`MkdirAll` 失败分支亦无。

## 影响

L1 崩溃一致性依赖的持久化链条（fsync 数据 → rename → fsync 目录）在测试里**没有真正被钉住**。

## 处置

- [x] 用故障注入补失败路径测试：路径占位目录让 Rename 失败、只读目录让 SyncDir 失败（断言旧内容/无残留/返回错）、fn 内 panic 的 tmp 清理（见 ISSUE-34）
- [x] 崩溃点测试改成调用 `AtomicWriteStream` 并在 fn 内注入失败/panic，或加分步 hook（与 ISSUE-31 语义一起定）
- [x] 加一个 `SyncDir` 被调用的可观测断言（如 dir 只读必然报错）让「去掉 SyncDir」变异被杀


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
