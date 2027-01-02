# issues/archive — 已关闭 issue 归档

> 归档策略：`**状态**: closed` 的问题单移到本目录，文件内容原样保留（路径：`issues/ISSUE-N.md` → `issues/archive/ISSUE-N.md`）。
> 新建 / 未关闭的 issue 仍在 `issues/` 顶层。代码与文档里的 `ISSUE-N` 只是历史编号引用。

| # | 标题 |
|---|---|
| [1](ISSUE-1.md) | memstore 丢失 Reset 位置语义，与 wal 不一致 |
| [2](ISSUE-2.md) | wal.TruncateAfter 在 CompactBefore 之后越界 panic |
| [6](ISSUE-6.md) | memstore 返回共享底层数组，调用方可改坏存储内容 |
| [7](ISSUE-7.md) | snapshot Save(index=0) 前置条件不一致 |
| [8](ISSUE-8.md) | docs/L1.md 与实现的若干偏差 |
| [9](ISSUE-9.md) | L1 接口对 L3/L4 的表达力缺口 |
| [10](ISSUE-10.md) | TestModel 不比对 Data 和 Type，变异测试证实整包漏检 |
| [11](ISSUE-11.md) | TestModel 操作分布漏关键边界，DoD 写 1000 轮实为 20×300 |
| [12](ISSUE-12.md) | 崩溃恢复测试只覆盖尾部撕裂，头/尾损坏矩阵有空格 |
| [13](ISSUE-13.md) | 单条超段大小、fd 泄漏两条边界无用例 |
| [14](ISSUE-14.md) | 模型错误比对只查有无不查种类；meta.Load 断言宽松 + 尾垃圾分支未测 |
| [15](ISSUE-15.md) | memstore 两个方法覆盖率 0%：CompactBefore、FirstIndex；部分故障钩子未测 |
| [16](ISSUE-16.md) | 基准方法学瑕疵：Batch100 混入 fmt.Sprintf 开销、缺 no-sync 对照 |
| [17](ISSUE-17.md) | TruncateAfter 段内原位重写不具崩溃一致性，可丢已同步前缀 |
| [18](ISSUE-18.md) | CompactBefore 删掉含 position 标记的段后，重启永久丢失 Term(快照点) |
| [19](ISSUE-19.md) | Close 之后调用 Append 不报错，O_TRUNC 静默摧毁已有段 |
| [20](ISSUE-20.md) | Reset 的崩溃窗口：先删旧段再写 position 记录 |
| [22](ISSUE-22.md) | chunkSize 低估 count 的 uvarint 长度，段可超上限若干字节 |
| [23](ISSUE-23.md) | snapshot 文件名 index 与内嵌 meta.Index 不一致时无校验 |
| [24](ISSUE-24.md) | rebuild 不校验记录间/段间 index 单调连续 |
| [25](ISSUE-25.md) | CompactBefore 的 position 标记迁移先删后写，崩溃窗口丢快照点 |
| [26](ISSUE-26.md) | 文档缺口：TruncateAfter 段删除崩溃窗口未写明；§3.3 仍写 fileutil.Truncate |
| [27](ISSUE-27.md) | resetTo 崩溃中间态的跨段重叠未消解：旧段 stale 条目遮蔽新 Sync 写入（Term 答错） |
| [28](ISSUE-28.md) | resetTo 删旧段中途失败：内存/磁盘分裂、重试同一 Reset 死锁 |
| [29](ISSUE-29.md) | broken 时 FirstIndex/Last 返回不可信内存值；§3.4 文档未说 resetTo 中间态限制 |
| [30](ISSUE-30.md) | memstore Read 遇到缺 index 返回 ErrNotFound，wal 从不返回（差分 fuzz 发现） |
| [31](ISSUE-31.md) | AtomicWriteStream：Rename 成功但 SyncDir 失败时返回错误、目标却已是新内容（注释/doc 承诺「失败=旧内容保留」） |
| [32](ISSUE-32.md) | 原子替换后文件权限从 0644 静默变 0600（CreateTemp 默认 mode） |
| [33](ISSUE-33.md) | L0「原子写崩溃点」测试同义反复（不调用被测代码）；SyncDir 变异存活；AtomicWriteStream 失败路径零覆盖 |
| [34](ISSUE-34.md) | L0 fileutil 若干 P3（panic tmp 残留 / MkdirAll 视普通文件为成功 / 错误未 %w 包装 / 已存在目录不补 fsync / Truncate 零调用） |
| [35](ISSUE-35.md) | docs/L0.md 与实现/现实偏差（PutBytes 重名注记失效、NewDecoderWithMax 未入文档、maxLen==0、快照数据不是帧、%w、Truncate 早退） |
| [36](ISSUE-36.md) | L0 codec 测试缺口（1<<63 边界缺测、Bytes n==max 边界缺测且变异存活、位翻转未分错误类型、无分配断言、Exists 权限错误） |
| [38](ISSUE-38.md) | TestFdNoLeakOnFailedOpen 没压到 closeFiles 多 fd 路径（坏的是首段） |
| [40](ISSUE-40.md) | memstore 无 closed 语义 + closed 契约未写进接口正文 |
| [41](ISSUE-41.md) | docs/L0.md 缺一句「统一 0644 会拓宽既有 0600 文件」 |
| [42](ISSUE-42.md) | `MkdirAll(普通文件下的子路径)` 错误文案与原样透传方针的注记 |
| [43](ISSUE-43.md) | L2 TCP 测试的 1ms 硬阈值在高负载 / `-race` 下过敏（flaky） |
| [46](ISSUE-46.md) | `stepAppendEntries` 缺「已提交前缀不可截断」守卫：异常高 term 消息可静默覆盖已提交条目并回滚已提交成员变更 |
| [47](ISSUE-47.md) | Remove-self 窗口期 leader 的 self 票：提交/读确认可能被多算一票 |
| [49](ISSUE-49.md) | L4 文档 P3 备忘 ×6（T-31 评审）：已落 `docs/L4.md` v3，留作实现期核对（low） |
