pass sha=7c403c66

# T-3 — L1 存储层测试有效性评审

评审对象：main @ `7c403c66`（L1 实现提交 `beb29b1`）。所有 Entry blob SHA 已用 `git hash-object` 逐一核对，与 task.md 完全一致（docs/L1.md `4f9a38a5`、wal.go `ff7edd34`、snapshot.go `9afb9062`、meta.go `487b7158`、memstore.go `73cc89f6`、types.go `8911bc92`）。

结论：**无 P0/P1**。测试骨架是扎实的（错误种类断言普遍到位、崩溃截断/坏 crc/坏 magic 都有真实文件级用例、无 t.Skip、无时间相关断言），但模型测试存在已被变异测试证实的盲区，memstore 与 wal 存在已复现的语义分歧，列为 P2。以下按严重级别列出全部发现。

---

## 发现

### P2-1 TestModel 不比对 Data 和 Type —— 变异测试证实整包漏检 Type 损坏

- 位置：`internal/wal/wal_test.go:656-660`（比对循环）、`wal_test.go:14-26`（mkEntries）
- 现象：模型比对只查 `Index` 和 `Term`：
  ```go
  if got[i].Index != want[i].Index || got[i].Term != want[i].Term {
  ```
  `Data`、`Type` 从不比对。且 mkEntries 全部用 `EntryNormal`（类型 0）和 `"entry-%d"` 一种数据格式，整个 wal 测试文件没有任何 `EntryConfigChange`/`EntryNoop` 用例（grep 全仓 `*_test.go` 为零命中）。
- 为什么是问题：`docs/L1.md` §「为什么不用 pebble」明说自写格式「靠 L1 的模型测试兜底」，DoD §8 要求「index/term/data 一致」。模型测试是兜底主力，但它对 payload 损坏是盲的。
- 复现（在 /tmp 副本上做变异测试，仓库未动）：
  - 变异 A：`wal.go:802` 的 `Data: append([]byte(nil), data...)` 改成截半 `data[:len(data)/2]` → `go test ./internal/wal -run TestModel` **通过（假绿）**；整包只被 `TestAppendRead`（wal_test.go:89 的定长数据断言）杀掉。即：凡是绕过那一条手工断言的数据损坏路径（截断重写、跨段读、恢复扫描），模型测试全部放行。
  - 变异 B：`wal.go:801` 的 `Type: storage.EntryType(et)` 改成 `EntryType(et+1)` → `go test ./internal/wal` **整包通过（假绿）**。Entry.Type 是 L3 区分配置变更条目的依据，类型位翻转当前没有任何测试能抓到。
- 建议：模型比对加 `bytes.Equal(got[i].Data, want[i].Data)` 和 `Type` 相等；mkEntries 随机化 Type（三种）与 Data 长度（含 0 长度、二进制字节）。

### P2-2 memstore 与 wal 在 Reset 之后的语义分歧 —— 已复现两处

- 位置：`internal/storage/memstore/memstore.go:114-129`（Term）、`memstore.go:132-161`（TruncateAfter）对照 `internal/wal/wal.go:537`、`wal.go:562`
- 现象（/tmp 探针实测输出）：
  1. `Reset(100,7)` + `Append(101..105)` 后 `Term(100)`：wal 返回 `(7, nil)`（靠 position 记录，wal.go:537），memstore 返回 `ErrCompacted`（memstore.go:121-122，firstIndex=101）。
  2. 同序列后 `TruncateAfter(100)`：wal 成功、`Last()=(100,7)`（wal.go:562 特判 posIndex）；memstore 返回 `ErrCompacted`（memstore.go:140-141）。
- 为什么是问题：memstore 的定位是给 L2–L6 测试当替身（docs/L1.md §7），D12 又把「可替换性」押在接口行为一致上。`TruncateAfter(快照点)` 是 InstallSnapshot 后 follower 冲突截断的合法路径：L3/L4 用 memstore 写出的测试会在真 wal 上走出不同分支（或反之，测试里报错、真盘上成功），替身失去保真度。`docs/L1.md` §10 调整 1 只给 wal 加了 position 记录，memstore 没有跟上，且没有任何跨实现一致性测试守着这条缝。
- 复现：上述探针输出 `wal.Term(100)=7 err=<nil> ; memstore.Term(100)=0 err=storage: entry compacted`；`wal: TruncateAfter(100) err=<nil> / memstore: err=storage: entry compacted`。
- 建议：memstore 补 posIndex/posTerm 语义与 wal 对齐；加一个对两个实现跑同一随机序列的一致性测试（现有 runModel 的模型稍改即可复用）。

### P2-3 TestModel 的操作生成分布漏掉关键边界，且规模低于 DoD

- 位置：`internal/wal/wal_test.go:521`（20 种子）、`wal_test.go:606`（300 步）、`wal_test.go:625-627`（truncate 取样）、`wal_test.go:637`（compact 取样）
- 现象与推理：
  - DoD §8 写「1000 轮随机种子」，实现是 20 × 300 = 6000 步（§10 已如实记录缩水，但 DoD 未改口）。总步数尚可，单序列深度浅。
  - `TruncateAfter` 取样后 `if last > 0 && last < m.first { continue }`：`ErrCompacted` 拒绝分支（wal.go:561-564）在模型里永远走不到；`last == posIndex` 特判分支同样走不到（模型从不 Reset）。
  - `CompactBefore` 取样 `b := rng.Uint64() % (m.last+1)`：`boundary > lastIndex` 的钳制分支（wal.go:637-639）永远走不到；`CompactBefore(lastIndex)` 只留最后一条的极端也几乎采不到。
  - `Reset`、`Sync` 错误注入、`Term()` 完全不在随机操作集里（Term 只在专项用例里测过）。`Read` 的 `from > to` 只在空日志测过（wal_test.go:53），非空日志的 `Read(8,3)` 无用例（探针确认行为正确：空、nil）。
- 为什么是问题：这些正是「测试能不能真抓 bug」的关键分支——冲突截断的拒绝/特判逻辑是 Raft 正确性的敏感区，当前只靠代码走查而非测试保障。
- 建议：操作集加入 Reset 与越界 CompactBefore/TruncateAfter（期望错误也进模型），Read 取样允许 from>to，随机穿插 Term 比对。

### P2-4 崩溃恢复测试只覆盖「尾部撕裂」，不覆盖「记录完整但内容坏」与短段头以外的头损坏矩阵

- 位置：`internal/wal/wal.go:224-227`（decodeRecord 失败即报错，即使是最后一段）、`wal.go:160-171`（头校验矩阵）
- 现象：
  - `TestCorruptLastRecordIsTruncated`（wal_test.go:420）只翻 crc → 走 ReadFrame 失败 → 截断。但若最后一段的帧 crc 完好而 payload 结构坏（recordType 未知、count=0、index 不连续），`openSegment` 在 wal.go:225-227 **直接报错、不截断**——最后一段也不能打开。这个行为分支（对「crash 撕裂」和「盘上腐蚀」的区分是否该如此）没有任何测试固定它。
  - 头损坏矩阵：`TestBadHeaderFails` 只测坏 magic（wal_test.go:478）、`TestShortHeaderIsReset` 只测短文件（wal_test.go:501）。满长头 + 好 magic + 坏 version（wal.go:161-165）无用例（探针确认行为正确：报 unsupported format version）；非最后段短头（wal.go:169 `!last`）无用例。
  - 「只有段头没有记录」的合法空段（DoD §3.5 表第 2 行）无用例；探针手工造 header-only 尾段确认 Open/Read/Append 均正常，但该契约点当前零保障。
- 为什么是问题：恢复路径是本设计最自豪也最危险的部分（自写格式无第三方验证），头/尾损坏的行为矩阵应按 §3.5 逐格钉死，现在有三格是空的。
- 建议：补三个用例——crc 完好但 payload 坏的尾帧（断言 Open 报错）、坏 version、header-only 尾段 + 非最后段短头。

### P2-5 单条超段大小、fd 泄漏两条边界无用例（探针确认当前行为正确）

- 位置：`internal/wal/wal.go:317-340`（chunkSize 至少返回 1）、`wal.go:120-127`（Open 失败时 closeFiles）
- 现象：任务清单点名的「单条超段大小」「fd 泄漏」都没有对应测试。/tmp 探针实测：
  - SegmentSize=200 时 Append 一条 5000 字节 Data：成功写入（段文件 5027 字节，超限但不滚段），重开后完整读回。行为合理（单条必须落盘），但「段大小上限」契约（§3.1）实际是软的，无测试记录这一豁免。
  - 对损坏目录连续 300 次失败的 Open：/dev/fd 计数 6 → 6，无泄漏（closeFiles 生效）。同样零测试保障，将来改 Open 错误路径容易悄悄回归。
- 建议：各加一个用例把当前行为钉住（超大条目可读回 + 重开；失败 Open 循环后 fd 数不涨）。

### P2-6 snapshot.List 对坏文件「跳过」与 docs/L1.md §4 「List 报错」矛盾，测试把分歧固化成契约

- 位置：`internal/snapshot/snapshot.go:86-107`（注释与实现均为 skip）、`internal/snapshot/snapshot_test.go:150-181`（TestCorruptSnapshotIsSkipped）、对照 `docs/L1.md:265`（「缺 meta 帧 / 帧坏 → 该文件视为不可用（Open 跳过它，List 报错）」）
- 现象：实现里 List 遇坏 meta 帧 `continue`，Open 依赖 List 所以回落到旧快照；测试断言的正是这个行为。文档说 List 应报错。types.go:89 的接口注释（「all valid snapshots」）站在实现一边。
- 为什么是问题：这是文档-实现-测试三方不一致，测试有效性地「验证了错误的一方」——若有人按文档把 List 改回报错，Open 的回落行为会连带破坏。从测试视角必须指出：当前绿不代表符合设计文档。行为本身（坏新快照回落旧快照）更安全，倾向于修文档而非改代码，但需要设计方拍板。
- 建议：docs/L1.md §4 改为「List 跳过坏文件」并说明理由；或按文档改实现并同步改测试。二选一，不能维持现状。

### P3-1 模型错误比对只查「有无错误」不查种类

- 位置：`internal/wal/wal_test.go:647-651`：`if (err != nil) != (werr != nil)` 后 `if err != nil { continue }`。模型能返回 ErrCompacted，实现若错返回 ErrNotFound 也会被放行。专项用例（wal_test.go:319/326/360）都正确用了 `errors.Is`，唯独模型这条主兜底路径松。建议改为 `!errors.Is(err, werr)` 比对。

### P3-2 memstore 覆盖率 77.9% 里含整函数 0%：CompactBefore、FirstIndex

- 位置：`internal/storage/memstore/memstore.go:164`（CompactBefore 0.0%）、`memstore.go:189`（FirstIndex 0.0%），`go tool cover -func` 实测。memstore 是给上层测试用的替身，自己的 CompactBefore（物理删除，与 wal 的逻辑删除语义不同但接口等价）从未被执行过。FailTruncN/FailSaveN（Snapshot/Meta）钩子也无用例（只测了 Log 的两个钩子，memstore_test.go:46-59）。替身的未测代码会在 L3/L4 第一次使用时才暴露问题。

### P3-3 meta.Load 的错误分支断言宽松 + 尾部垃圾分支未测

- 位置：`internal/meta/meta_test.go:96`（`err == nil` 即失败，不查是否 `storage.ErrCorrupt`/codec 错误）、`internal/meta/meta.go:59-61`（`n != len(buf)` → ErrCorrupt 分支零覆盖）。探针确认追加 2 字节垃圾后 Load 返回 `storage: corrupt data`，行为正确但无测试。meta.Load 覆盖率 73.9%，缺的主要是 ReadFile 非 NotExist 错误与各解码错误分支——错误路径断言建议统一 `errors.Is`。

### P3-4 基准可信度：方向性结论成立，但批量基准混入 fmt.Sprintf 开销、单条数字与文档差 25%

- 位置：`internal/wal/bench_test.go:42`（计时循环内 `fmt.Sprintf` 构造 100 条 payload）、`docs/L1.md:340-347`（基准表）
- 实测（Apple M4 Pro，`-benchtime=200x`）：Single ≈ 3.68 ms/op，Batch100 ≈ 3.99 ms/op。文档记 4.9 / 4.2 ms。
  - 「fsync 主导」结论**站得住**：单条与 100 条一批耗时几乎相同（3.7 vs 4.0 ms），每条摊销差 ~93×，与文档「接近 100 倍」一致。
  - 但 Batch100 把 100 次 `fmt.Sprintf` 算进了 Append 计时（Single 用常量串），严格说测的是「构造+编码+写+fsync」；因 fsync 占比 >90% 结论不受影响，属于方法学瑕疵。绝对值随机器/负载波动明显（200x 采样也偏少），文档数字应注明测量条件。
  - 两个基准都没测「只 Append 不 Sync」对照项，「不是编码瓶颈」是推断而非直接测量（可加一个 no-sync 基准坐实）。

### P3-5 项目约定偏差（如实记录，非本视角扣分项）

- `os` 直调出现在 wal/snapshot/meta（wal.go:101/145/413/584/647/665、snapshot.go:70/89/99/116/129、meta.go:48），与 D12「os 只允许出现在 internal/fileutil」字面冲突。测试因此无法用内存盘注入 IO 错误，所有错误路径只能靠真实文件损坏模拟（现有测试确实这么做的，做得不错）。此为 T-1/T-2 视角的主责，这里只记录它对可测性的影响。
- 本机工具链 go1.27.0，任务约定 Go 1.24；`go.mod` 声明的语言版本未逐一核对，测试全绿说明兼容性无实际问题。

---

## 逐条核对过的契约点（对照 docs/L1.md 编号）

| 契约点 | 核对方式 | 结论 |
|---|---|---|
| §2 LogStore.Read 三种边界（ErrCompacted / 钳制 / from>to） | wal_test.go:94-107 + 探针 Read(8,3) | 行为正确；from>to 仅空日志有用例（P2-3） |
| §2 Append 连续性校验 | TestAppendNonContiguous（gap 与批内 hole 都测） | 覆盖良好 |
| §2 单 goroutine 假设 | types.go:54 注释明写 "not safe for concurrent use" | 已写清 |
| §3.1 段头 12 字节 magic+version | 读 wal.go:136-141；坏 magic 有用例、坏 version 无（探针验证正确） | 部分覆盖（P2-4） |
| §3.3 恢复五步（排序/头校验/尾截断/中段报错/续写） | TestTornTail / TestCorruptLastRecord / TestCorruptMiddleSegment + 探针 | 主路径覆盖；payload 坏但 crc 好的分支未测（P2-4） |
| §3.4 TruncateAfter 记录中截断需重写 | TestTruncateAfterInsideRecord（含重开+续写） | 覆盖良好；但重写路径的数据保真只被 Index/Term 比对（P2-1） |
| §3.4 CompactBefore 逻辑删除+删整段 | TestCompactBefore（边界前 ErrCompacted + 重开） | 覆盖良好；boundary>last 钳制未测（P2-3） |
| §3.4 Reset 后 Last/Term/FirstIndex | TestReset（含重开后 Term(快照点)） | wal 侧覆盖良好；memstore 分歧（P2-2） |
| §3.5 边界表 8 行 | 空目录✓ 尾半记录✓ 尾 crc✓ 中段 crc✓ 坏 magic✓ 不连续✓ from>last✓；header-only 段✗ | 7/8 有测试（P2-4） |
| §4 快照 Save/Open/List/KeepOnly | TestSaveOpen / TestOpenReturnsNewest / TestKeepOnly | 覆盖良好 |
| §4 坏帧文件处理 | TestCorruptSnapshotIsSkipped | 与文档矛盾（P2-6）；raw 数据无校验属设计内（探针确认损坏不可检，符合「不做校验树」§9） |
| §5 meta 往返/缺失/损坏 | TestSaveLoad / TestLoadMissing / TestLoadCorrupt | 主路径覆盖；断言宽松+尾垃圾分支未测（P3-3） |
| §7 memstore 三实现+故障钩子 | TestLogBasics / TestLogFaultHook / TestSnapshotAndMeta | CompactBefore/FirstIndex 0%，部分钩子未测（P3-2） |
| §8 DoD 模型测试 1000 轮 | 实为 20×300，§10 已记录 | 缩水已披露（P2-3） |
| §8 DoD 写 10 万条重开 | 无此用例（最大 200 条）；§10 未提 | 缺失，归入 P2-3 的规模问题 |
| §8 DoD 快照写一半失败旧快照完好 | TestSaveErrorKeepsPrevious（含无 tmp 残留断言） | 覆盖良好，断言到位 |
| §10 覆盖率表 81.2/76.8/76.5/77.9 | 本机 -cover 实测完全一致 | 数字可信 |
| §10 基准 fsync 主导 | 本机复跑方向一致 | 结论成立，方法学瑕疵（P3-4） |
| §10 调整 1/2/3（position 记录/按段切块/短头重置） | TestReset、TestSegmentRollAndReadAcross、TestShortHeaderIsReset | 三处调整各有用例；调整 1 未同步 memstore（P2-2） |

假绿排查：全部测试无 `t.Skip`、无 `time.Sleep`/`time.Now` 断言（grep 零命中）；错误断言绝大多数用 `errors.Is` 查种类，例外见 P3-1/P3-3；`-race -count=1` 全绿且 TestModel 固定种子可复现，无 flaky 迹象。

## 我跑了什么命令、结果如何

全部在 `/Users/admin/worktrees/skiff-fx3`（分支 skiff-fx3 @ 9e875a8，被审内容与 main @ 7c403c66 的 L1 blob 逐一 hash 核对一致）执行；探针与变异测试在 `/tmp/t3-skiff`（tar 副本）执行，仓库零改动（`git status` 干净，仅新增本报告）。

| 命令 | 结果 |
|---|---|
| `git hash-object`（6 个 Entry 文件） | 全部与 task.md blob SHA 一致 |
| `gofmt -l .` | 无输出，exit 0 |
| `go vet ./...` | 通过，exit 0 |
| `go test ./... -race -count=1` | 全部 ok（wal 9.7s），exit 0 |
| `go test ./... -cover` | codec 95.9% / fileutil 79.5% / meta 76.5% / snapshot 76.8% / memstore 77.9% / wal 81.2%，与 docs §10 一致 |
| `go tool cover -func`（4 个 L1 包） | 定位 0% 函数与低覆盖错误分支（P3-2/P3-3 依据） |
| `go test ./internal/wal -bench . -benchtime=200x` | Single 3.68ms/op，Batch100 3.99ms/op（P3-4 依据） |
| /tmp 探针 ×9（memstore 分歧、Term/Truncate 快照点、超大条目、header-only 段、坏 version、fd 泄漏×300、Read(8,3)、TruncateAfter 压缩边界、快照 raw 损坏、meta 尾垃圾） | 输出已引用于各 finding；fd 无泄漏，两处 memstore 分歧确认 |
| /tmp 变异 ×3（Data 截半 / Type+1 / Read 上界+1） | Data 变异 TestModel 假绿、Type 变异整包假绿、Read off-by-one 被杀；副本已还原并复跑全绿 |

工具链：go1.27.0 darwin/arm64（约定 1.24，见 P3-5）。

