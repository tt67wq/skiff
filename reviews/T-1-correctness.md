fail: TruncateAfter 段内原位重写不具崩溃一致性，可丢掉已 fsync 的保留前缀（P0）；memstore 缺位置标记语义、CompactBefore 会永久丢失 Term(快照点)（P1）

# T-1 — L1 存储层正确性评审

- 评审人：skiff-fx1（正确性视角）
- 被审版本：main @ `7c403c66`（L1 实现提交 `beb29b1`）；已逐一核对 task.md 列出的 6 个 blob SHA，与本 worktree 完全一致。
- 方法：通读 `docs/L1.md` 与全部实现/测试；在 `/tmp/t1-review`（仓库副本，原仓库零改动）写了 25 个探针测试逐条实证；跑全量规范检查。
- 结论：**fail**（1 个 P0、2 个 P1；另有 6 个 P2、6 个 P3）。

## 一、问题清单

### P0-1 TruncateAfter 段内重写原位覆盖已同步记录，崩溃可丢掉保留前缀（数据丢失）

- 位置：`internal/wal/wal.go:598-617`（重写分支），配合 `wal.go:204-223`（打开时的坏帧截断）。
- 现象：`last` 落在记录中间时，实现把缩短后的新帧 `WriteAt` 到**旧帧原偏移**（`wal.go:606`），再 `Truncate`（`wal.go:610`）。若崩溃发生在两者之间、且落盘是撕裂的（新帧 payload 区覆盖了旧 payload，但旧帧头 8 字节仍在），重开时该帧 crc 校验失败；它又是旧记录所在位置，恢复逻辑把段截断到**该记录起点**——整条记录（包括 `<= last` 的、早已 `Sync` 过的保留前缀）全部消失。
- 为什么是问题：`TruncateAfter` 的语义是只删 `index > last` 的尾部；`<= last` 的前缀可能已提交、已对客户端应答。设计 §3.5 明确假设撕裂写存在（尾部半条记录/crc 坏），在同一假设下，原位覆盖一条已 fsync 的记录不是崩溃安全的：崩溃后允许的结果是「旧记录完整」或「新记录完整」，不允许是「两者都没了」。
- 实证（`/tmp/t1-review/internal/wal/probe3_test.go` `TestProbeTornRewritePayloadOnly`）：Append 1..10 + Sync；模拟重写 1..5 时只有 payload 区落盘（`WriteAt(frame[8:], off+8)`）；重开后 `Last=(0,0,false)`——已同步的 1..5 全丢。对照组 `TestProbeTornRewriteDebug`（新帧头也落盘）与 `TestProbeTruncRewriteNoTruncCrash`（新帧整体落盘、未 Truncate）都能正确恢复到 1..5，说明危险窗口就是「旧帧被部分覆盖」。
- 修复方向（供实现者参考，不在本任务动手）：重写记录先**追加到段尾**再截断旧区间，或滚新段写入后再删旧段；总之不要原位覆盖唯一一份已同步数据。
- 严重级别：**P0**（丢已 fsync 数据）。

### P1-1 memstore 缺位置标记语义，与 wal 及 docs §10.1 直接矛盾

- 位置：`internal/storage/memstore/memstore.go:114-129`（Term）、`memstore.go:140-142`（TruncateAfter）、`memstore.go:179-186`（Reset）。
- 现象（两处，均已实证）：
  1. `Reset(100,5)` + Append 101..102 后：wal `Term(100)=(5,nil)`（靠 posIndex/posTerm，`wal.go:537-539`）；memstore `Term(100)=ErrCompacted`。docs §10 调整 1 明确承诺「`Term(快照 index)` 靠这条记录回答，不受 `FirstIndex = index+1` 影响」，memstore 没有等价物。
  2. `Reset(100,5)` + Append 101..105 后 `TruncateAfter(100)`：wal 专门放行 `last == posIndex`（`wal.go:561-565`），成功回到 (100,5)；memstore 按 `last < firstIndex` 返回 `ErrCompacted`，日志停在 105。
- 为什么是问题：memstore 是 L2–L6 测试的替身（docs §7）。同一接口两个实现对「快照点」这一 Raft 关键边界给出不同答案：上层在 memstore 上测过的冲突截断/日志匹配逻辑，换到真 wal 行为不同（或反之），测试结论失真。这是接口语义错误，不是风格差异。
- 实证：`probe_test.go` `TestProbeTruncToPosDivergence`、`probe2_test.go` `TestProbeMemTermAfterResetAppend`（输出见 §三）。
- 严重级别：**P1**（语义错）。

### P1-2 CompactBefore 删掉含 position 标记的段后，重启永久丢失 Term(快照点)

- 位置：`internal/wal/wal.go:641-657`（按 `lastIndex < boundary` 删整段，不区分是否含 position 记录）、`wal.go:247-275`（rebuild 只能从现存记录恢复 posIndex/posTerm）。
- 现象：`Reset(100,5)` + Append 101..120（小段多段）后 `CompactBefore(118)`：position 标记所在段的 `lastIndex < 118`，整段被删。进程内 `Term(100)` 仍返回 (5,nil)（内存 posIndex 还在）；**重启后** `Term(100)=ErrCompacted`。
- 为什么是问题：docs §10 调整 1 写 position 记录的目的就是「重启后 Last()/快照点不丢、Term(快照 index) 可回答」。一次正常的快照后压缩就能把这个承诺打破，且同一进程重启前后行为不一致——这正是 §10 想避免的那类错误。`FirstIndex` 重启回退是文档允许的（§3.4），但 `Term(posIndex)` 从成功变 ErrCompacted 不在允许之列。
- 实证：`probe_test.go` `TestProbePosMarkerCompactRestart`：重启前 `Term(100)=5 err=<nil>`，重启后 `Term(100)=0 err=storage: entry compacted`。
- 修复方向：CompactBefore 保留/迁移 position 标记（如删段前把标记重写进新的首段），或 rebuild 时从快照元数据兜底（需上层配合，改文档亦可，但当前文档与实现矛盾）。
- 严重级别：**P1**（语义错）。

### P2-1 Close 之后调用 Append 不报错，且 O_TRUNC 静默摧毁已有段

- 位置：`internal/wal/wal.go:714-723`（Close 只置 `segments=nil`，不清 hasPosition/lastIndex）、`wal.go:362-366` + `wal.go:407-413`（segments 为空时 newSegment 从 1 号起、`O_CREATE|O_TRUNC`）。
- 现象：Close 后 `Append` 照常通过 index 校验，newSegment 以 `O_TRUNC` 重建 `000001.seg`：单段场景把已同步的 1..5 直接清空（重开 `FirstIndex=6`，Read 1..5 → ErrCompacted）；多段场景更糟——1 号段被截成新条目（index 31..32），2 号段还是旧条目，rebuild 得到 `firstIndex=31 > lastIndex=30`，整个日志 Read 全部 ErrCompacted。全程无任何错误返回。
- 为什么是问题：接口未定义 Close 后行为，调用方违约在先；但实现的失败模式是**静默数据摧毁**而非报错，一个上层 error-path 的 use-after-close bug 会被放大成落盘损坏。应置 closed 标志并返回错误。`Reset` 中途失败（删完段、newSegment 失败）也会留下同样的 `segments=nil` 状态，之后一次 Append 即触发同一机制（`TestProbeResetFailThenAppend` 实证）。
- 实证：`TestProbeUseAfterClose`、`TestProbeUseAfterCloseMultiSeg`、`TestProbeResetFailThenAppend`。
- 严重级别：**P2**（需调用方违约触发，但后果是数据损坏，建议尽快加 closed 防护）。

### P2-2 Reset 的崩溃窗口：先删旧段并 SyncDir，后写 position 记录

- 位置：`internal/wal/wal.go:663-702`。
- 现象：删除全部旧段 + `SyncDir`（`wal.go:670`）之后、新段 position 记录 `Sync`（`wal.go:702`）之前崩溃：重开是全新空日志 `Last=(0,0,false)`，快照点丢失（实证 `TestProbeResetCrashState`，手工构造该磁盘状态）。
- 为什么是问题：Reset 用于 InstallSnapshot 之后；快照文件本身已持久，上层理论上可重放 Reset 恢复，故不算不可恢复丢数据。但 L1 自身把「已确认的快照位置」静默回退成 fresh-empty，若上层信任 `Last()` 会从 index 1 重新 Append，造成 index 复用。顺序应反过来：先写含标记的新段并 fsync，再删旧段。
- 严重级别：**P2**。

### P2-3 违反 D12：`os` 调用大量出现在 `internal/fileutil` 之外

- 位置：`internal/wal/wal.go:101,145,413,584,647,665`；`internal/snapshot/snapshot.go:70,89,99,116,129`；`internal/meta/meta.go:48`。
- 现象：ReadDir/OpenFile/Open/Remove/ReadFile 直接散落在三个包里。PLAN.md:159 D12 明文「`os` 调用只允许出现在 `internal/fileutil`」。
- 为什么是问题：D12 的动机是把可替换边界收拢（故障注入、将来换实现）。现状使「只替换 fileutil」不成立。属架构契约违规而非行为错误；要么把文件操作收进 fileutil，要么正式修订 D12——不能默默偏离。
- 严重级别：**P2**（契约违规风险；不影响本次 pass/fail 判级，但必须处置）。

### P2-4 CompactBefore 把 boundary 钳到 lastIndex，偏离文档语义

- 位置：`internal/wal/wal.go:637-639`、`internal/storage/memstore/memstore.go:168-170`；对照 docs §3.4「`firstIndex = max(firstIndex, boundary)`」。
- 现象：last=10 时 `CompactBefore(1000)` → `FirstIndex=10`，entry 10 仍可读（文档应为 1000、全部 ErrCompacted）。附带效应：仅有 position 标记（pos=100）时 `CompactBefore(105)` 把 `FirstIndex` 从 101 **回退**到 100；此时 `Read(100,100)` wal 返回空 nil、memstore 返回 ErrNotFound（又一处双实现分歧）。
- 为什么是问题：上层若按文档以 `CompactBefore(snapIndex+1)` 表达「快照已覆盖全部日志」，得到的 FirstIndex 与预期不符；钳制行为未写进任何文档。两实现虽一致地钳制，但与契约不一致，且引出的 Read 分歧见上。
- 实证：`TestProbeCompactClamp`、`TestProbeWalCompactMarkerOnly`、`TestProbeMemCompactMarkerOnly`。
- 严重级别：**P2**（文档-实现语义偏差，实际危害取决于上层用法）。

### P2-5 snapshot.List 静默跳过坏文件，与 docs §4「List 报错」相反；Open 可能静默回退旧快照

- 位置：`internal/snapshot/snapshot.go:88-112`（注释明说 skip）；对照 docs/L1.md:265「缺 meta 帧 / 帧坏 →…（Open 跳过它，List 报错）」。
- 现象：目录里放一个坏 `.snap`，`List` 返回好文件且 err=nil（实证 `TestProbeListCorruptSkip`）。若坏的恰是**最新**快照，`Open` 会静默返回上一份旧快照。
- 为什么是问题：跳过策略本身可辩护（task 评审重点也用「坏文件跳过」措辞），但它与受审设计文档直接矛盾，且「最新快照损坏 → 静默用旧快照」配合已 CompactBefore 的 WAL 可能让上层装旧快照后读不到中间日志。至少要把行为写回文档并让上层能感知跳过了什么。
- 严重级别：**P2**（文档矛盾 + 静默降级风险）。

### P2-6 memstore Read/Open 返回内部切片别名，调用方改写即污染存储；与 wal 行为不一致

- 位置：`internal/storage/memstore/memstore.go:102-110`（Read 直接 append 内部 Entry，Data 未拷贝）、`memstore.go:239-245` + `258-265`（Open/List 返回 map 里的 Config 切片）。
- 现象：`Read(1,1)` 后改 `r[0].Data[0]`，再读变成 `"Xriginal"`；快照 Open 后改 `meta.Config[0]`，再开变成 `"Xfg"`。wal 的 Read 经解码拷贝无此问题（`TestProbeWalReadNoAlias` 对照）。Append 入参和 Save 的 Config 倒是拷贝了——同一文件内标准不一。
- 为什么是问题：测试替身与真实现的所有权语义不同，上层「改返回缓冲」的 bug 在 memstore 上是存储污染、在 wal 上无害（或反之），掩盖真实缺陷。
- 实证：`TestProbeMemReadAliasing`、`TestProbeMemSnapshotAliasing`。
- 严重级别：**P2**。

### P3-1 chunkSize 低估 count 的 uvarint 长度，段可超上限若干字节；超大单条可无限超

- 位置：`internal/wal/wal.go:330`（`used := int64(2)` 假设 count 占 1 字节；count ≥ 128 时占 2+ 字节）。
- 实证：SegmentSize=1000、一批 400 条 → `000001.seg` 实际 1001 字节（`TestProbeSegOvershoot`）。另 5KB 单条进 100B 段 → 段 5027B（`TestProbeEntryBiggerThanSegment`，单条不跨段时无解，属可接受，但文档称「上限」）。
- 级别：**P3**（软上限偏差，无正确性危害；建议文档改「目标大小」或修正预算）。

### P3-2 分块 Append 中途失败留下已追加前缀，错误语义未定义

- 位置：`internal/wal/wal.go:305-312`。一批被拆成多条记录，第 k 条失败时前 k-1 条已入内存索引（未 Sync）。实证 `TestProbeAppendPartial`：err 非 nil 但 `Last=5`。调用方整批重试会撞 index 校验错误。建议在接口注释写明「失败可能部分生效，重试前先对齐 Last()」。级别：**P3**。

### P3-3 snapshot 文件名 index 与内嵌 meta.Index 不一致时无校验

- 位置：`internal/snapshot/snapshot.go:88-112`（List 信内嵌 meta）、`61-84`（Open 按 meta.Index 拼路径）、`115-134`（KeepOnly 按文件名删）。
- 实证 `TestProbeMetaFilenameMismatch`：文件名叫 300、内嵌 meta=999 时，List 报 999，Open 找 999.snap → ENOENT；`KeepOnly(999)` 反而把这个「要保留的」文件删光。需要外部改坏/改名才会出现（crc 保护内嵌 meta），但 List 顺手校验一下文件名==meta.Index 即可免疫。级别：**P3**。

### P3-4 memstore 故障钩子与注释不符；Save(index 0) 双实现不一致

- 位置：`internal/storage/memstore/memstore.go:204-206`（注释称 FailSaveN「fail after writing part of the data」）vs `220-224`（实际在 fn 执行前就返回，实证 `TestProbeFailSaveN` fn 未被调用）——上层想测「写一半失败」测不到。另 memstore `Save(Index:0)` 成功（`memstore.go:220`），文件版拒绝（`snapshot.go:45-47`），实证 `TestProbeMemSnapshotZeroIndex`。级别：**P3**。

### P3-5 恢复截断未走 fileutil.Truncate（文档 §3.3 步骤 3 指名）

- 位置：`internal/wal/wal.go:213`（`f.Truncate` + `f.Sync` 直写）。效果等价（含 fsync），但与文档措辞不符，且是 P2-3 D12 违规的一部分。级别：**P3**。

### P3-6 rebuild 不校验记录间/段间 index 单调连续

- 位置：`internal/wal/wal.go:247-275`。crc 保证单帧完好，但「帧都合法、序列不合法」（如 P2-1 造成的 1 号段 index 31 接 2 号段 index 10）会被照单全收，得出 `firstIndex > lastIndex` 的病态状态。建议 rebuild 校验 `next.firstIndex == prev.lastIndex+1`（position 标记处按语义豁免），把损坏显式化。级别：**P3**（加固建议）。

## 二、逐条核对过的契约点（对照 docs/L1.md 编号）

| 契约点 | 结论 |
|---|---|
| §1 数据类型/EntryType 常量值（0/1/2）、Data/Config 只当字节 | 一致（types.go:11-42） |
| §2 三个接口签名、ErrCompacted/ErrNotFound/ErrCorrupt、单 goroutine 假设写进注释 | 一致（types.go:44-99，注释明示 not safe for concurrent use） |
| §2 Append→Sync 才算持久；MetaStore.Save 自带 fsync | 一致（wal Sync 只刷末段，roll 时旧段已 Sync，wal.go:399-405；meta 经 AtomicWrite 含 fsync+SyncDir） |
| §3.1 段名 %06d.seg、12B 段头 SKIFFWAL+BE version=1、codec 帧(len4+crc32c4)、记录不跨段 | 一致（wal.go:27-38,132-141；crc 用 Castagnoli，frame.go:18） |
| §3.1/§10.1 记录类型 1=entries、2=position；payload uvarint 编码 | 一致（wal.go:736-755；codec.Encoder 用 AppendUvarint） |
| §3.2 全量扫描建索引、段按 lastIndex 二分 + 段内按 lastIndex 二分、ReadAt 读 | 一致（wal.go:446-461,507-530）；注：文档写「段内按 firstIndex 二分」，实现按 lastIndex 二分，等价且更稳，不算问题 |
| §3.3 步骤 1/2/4/5：排序、头校验不猜、新段号=max+1、当前段 seek 末尾 | 一致（wal.go:101-129,199,240-243） |
| §3.3 步骤 3 + §3.5：末段半条/crc 坏→截断；中间段坏→报错；满长坏头→报错；短头（仅末段）→重置 | 一致且实证（wal.go:157-232；既有测试 TestTornTail/TestCorruptLastRecord/TestCorruptMiddleSegment/TestBadHeader/TestShortHeader 全过）；例外见 P0-1（该规则与原位重写组合后丢前缀）与 P3-5 |
| §3.4 Append 校验 entries[0]==lastIndex+1（空日志=1）、批内连续 | 一致（wal.go:291-302，TestAppendNonContiguous） |
| §3.4/§10.2 按段预算切块、写不下先滚段 | 实现存在（wal.go:305-340,354-361），预算差 1 字节见 P3-1 |
| §3.4 TruncateAfter：删后续段+SyncDir、记录边界截断、记录中间重写 | 行为在无崩溃时正确（TestTruncateAfter* 三个既有测试 + 我的 TestProbeTruncInCompactedRecord/TestProbeTruncToPosMarkerCrossSeg）；崩溃一致性见 P0-1 |
| §3.4 CompactBefore：firstIndex=max(firstIndex,boundary)、删 lastIndex<boundary 整段、不做段内重写、重启 firstIndex 可回退 | 部分不一致：钳制见 P2-4；删标记段见 P1-2；回退本身已实证且文档允许（TestProbeCompactResurrect） |
| §3.4/§10.1 Reset：删全部段、firstIndex=index+1、lastIndex=index、写 position 记录、Term(posIndex) 可答 | 单进程内一致（TestReset + TestProbeTruncToPosMarker）；跨 CompactBefore/重启见 P1-2，崩溃窗口见 P2-2 |
| §3.4 Read：from<firstIndex→ErrCompacted、to 钳到 last、from>to→空、from>last→空 | 一致（wal.go:464-473，TestProbeReadEdges；from>to 优先于 ErrCompacted，两条文档规则冲突时取「空」，合理） |
| §3.5 边界表 8 行（空目录/仅段头/半条/尾 crc/中间 crc/坏 magic/index 不连续/from>last） | 逐行核对，一致（既有测试覆盖 + TestProbeReadEdges） |
| §4 快照 %016d.snap、meta 帧+裸数据、AtomicWriteStream、Open 跳过 meta 帧、KeepOnly 按文件名 | 一致（snapshot.go:39-84,115-134）；List 坏文件行为与文档相反见 P2-5；文件名/meta 不一致见 P3-3 |
| §4 快照写一半失败：旧快照完好、无 tmp 残留 | 实证通过（TestProbeSaveFailNoTmp：fn 写部分后报错，目录只剩旧文件，Term 仍为旧值；atomic.go:32-39 defer 清理） |
| §5 meta：单帧 Term/Vote/Commit、AtomicWrite、缺失→(zero,false,nil)、坏→报错、尾随垃圾→ErrCorrupt | 一致（meta.go:34-79，既有测试 + 代码核对 n!=len(buf) 分支） |
| §6 目录由调用方给 dir、MkdirAll 每级 fsync | 一致（fileutil/fs.go:44-63） |
| §7 memstore 三实现 + Fault 钩子 | 接口齐全；语义分歧见 P1-1/P2-6，钩子注释见 P3-4 |
| §8 DoD 测试清单 | 14 项用例在四个 _test.go 中均有对应（含 TestModel 20 种子×300 步、每 37 步重开）；基准表已记录 §10 |
| §10.3 短头重置 vs 满长坏头报错 | 一致（wal.go:160-190，TestShortHeaderIsReset/TestBadHeaderFails） |
| 资源：Open 失败路径关 fd、Close 幂等、无 goroutine | 核对通过：openSegment 每个错误分支都 f.Close()（wal.go:154-241），Open 失败 closeFiles（wal.go:123），snapshot List/Open 错误路径均 Close；全包无 go 语句；Close 后行为见 P2-1 |

## 三、我跑了什么命令、结果如何

全部在 `/Users/admin/worktrees/skiff-fx1`（被审 SHA 核对一致）执行：

1. `git hash-object docs/L1.md internal/storage/types.go internal/wal/wal.go internal/snapshot/snapshot.go internal/meta/meta.go internal/storage/memstore/memstore.go` —— 6 个 blob SHA 与 task.md 完全一致。
2. `gofmt -l .` —— 无输出（干净），exit 0。
3. `go vet ./...` —— 通过，exit 0。
4. `go test ./... -race -count=1` —— 全部 ok，exit 0（codec 1.39s / fileutil 1.53s / meta 1.49s / snapshot 1.54s / memstore 1.38s / wal 14.44s）。
5. 探针实证：`cp -r` 仓库到 `/tmp/t1-review`（原仓库零改动），新增 `internal/wal/probe{,2,3,4,5}_test.go`、`internal/snapshot/probe_test.go`、`internal/storage/memstore/probe{,2}_test.go` 共 25 个 TestProbe*，`go test ./internal/wal/ ./internal/snapshot/ ./internal/storage/memstore/ -run TestProbe -v -count=1` 全部 PASS（探针以 t.Logf 记录行为证据）。关键输出摘录：
   - `TestProbeTornRewritePayloadOnly`: `payload-only torn rewrite: Last=(0,0,false) — previously synced keep-prefix 1..5 lost? true`（P0-1）
   - `TestProbeMemTermAfterResetAppend`: `memstore Term(100) after Reset(100,5)+Append: 0 err=storage: entry compacted (wal returns 5,nil)`（P1-1）
   - `TestProbeTruncToPosDivergence`: `wal: … err=<nil> Last=(100,5,true)` vs `memstore: … err=storage: entry compacted Last=(105,5,true)`（P1-1）
   - `TestProbePosMarkerCompactRestart`: 重启前 `Term(100)=5 err=<nil>` → 重启后 `Term(100)=0 err=storage: entry compacted`（P1-2）
   - `TestProbeUseAfterClose`: `Append after Close: err=<nil>`，重开 `FirstIndex=6`、`Read(1,8) err=storage: entry compacted`（P2-1）
   - `TestProbeResetCrashState`: `post-crash Reset state: Last=(0,0,false)`（P2-2）
   - `TestProbeCompactClamp`: `CompactBefore(1000): FirstIndex=10`（P2-4）
   - `TestProbeListCorruptSkip`: `List with one corrupt file: metas=1 err=<nil>`（P2-5）
   - `TestProbeMemReadAliasing`: `stored data="Xriginal" (aliased=true)`（P2-6）
   - `TestProbeSegOvershoot`: `000001.seg size=1001 > SegmentSize=1000`（P3-1）
6. 机械预检：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-1` —— 结果见提交回报（PRECHECK_OK）。

局限：崩溃类探针（P0-1/P2-2）用「手工构造崩溃后磁盘状态」模拟撕裂写，未做真实断电注入；构造的字节状态均在设计 §3.5 承认的撕裂写模型之内。

