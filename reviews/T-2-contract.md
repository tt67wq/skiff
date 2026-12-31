fail: memstore 与 wal 在 Reset/TruncateAfter 语义上不一致（P1），且 wal.TruncateAfter 在 CompactBefore 之后可越界 panic（P1）

# T-2 — L1 存储层契约与接口评审

- 评审者：skiff-fx2（契约与接口视角）
- 被审版本：main @ `7c403c66`，L1 实现提交 `beb29b1`；本分支 HEAD `9e875a8`
- Entry blob SHA 全部核对一致（`git hash-object`）：`docs/L1.md` `4f9a38a5…`、`types.go` `8911bc92…`、`wal.go` `ff7edd34…`、`snapshot.go` `9afb9062…`、`meta.go` `487b7158…`、`memstore.go` `73cc89f6…`
- 结论依据：2 个 P1（F1、F2），另有 3 个 P2、5 个 P3。无 P0。

## 发现（按严重级别）

### F1 — P1 语义错：memstore 丢失 Reset 位置语义，与 wal 不一致

- 位置：`internal/storage/memstore/memstore.go:114-128`（`Term`）、`memstore.go:140-142`（`TruncateAfter` 边界检查）；对照 `internal/wal/wal.go:537-539`、`wal.go:561-565`；文档 `docs/L1.md:332-334`（实现记录第 1 条）。
- 现象：wal 的 `Reset(index,term)` 写 position 记录，`Term(index)` 在后续 Append、甚至重启后仍返回 `term`；`TruncateAfter(index)`（截回快照点）也被 `hasPosMarker` 特判放行。memstore 的 `Reset`（`memstore.go:179-186`）只改内存计数，没有等价的位置标记：
  - `Reset(5,2)` 后立即 `Term(5)`：两者都返回 `(2,nil)`（memstore 走 `index==lastIndex` 分支）。
  - `Reset(5,2)` + `Append(6)` 后 `Term(5)`：wal 返回 `(2,nil)`，memstore 返回 `(0, ErrCompacted)`。
  - `Reset(5,2)` + `Append(6)` 后 `TruncateAfter(5)`：wal 成功且 `Last=(5,2,true)`；memstore 返回 `ErrCompacted`，日志停在 `(6,2)`。
- 为什么是问题：`docs/L1.md` §10 明确把「`Term(快照 index)` 靠 position 记录回答，不受 `FirstIndex=index+1` 影响」定为落地契约。L3 装完快照后做日志匹配（`Term(prevLogIndex)`，prevLogIndex 常为快照点）是真实调用路径；用 memstore 写出来的 L3/L4 测试会在真实 wal 上走出不同分支——要么测试假阴性（memstore 报 ErrCompacted 逼上层走快照路径，真 wal 却直接命中），要么假阳性。任务约定 memstore「同一接口同一行为」，这里直接违反。
- 复现：`/tmp/t2repo/probe`（见文末命令），输出：
  `B: wal after Append(6): Term(5)=(2,<nil>)` vs `B: mem after Append(6): Term(5)=(0,storage: entry compacted)`；
  `C: wal TruncateAfter(5)…err=<nil>` vs `C: mem TruncateAfter(5)…err=storage: entry compacted`。

### F2 — P1 语义错：`CompactBefore` 之后 `TruncateAfter(posIndex)` 越界 panic

- 位置：`internal/wal/wal.go:603`（`keep := entries[:last-ref.firstIndex+1]`）；入口特判在 `wal.go:561-565`。
- 现象：`Reset(5,2)` → Append 6..20（小段滚动多段）→ `Sync` → `CompactBefore(18)`（删掉含 position 记录的段）→ `TruncateAfter(5)`。`wal.go:562` 因 `hasPosMarker && last==posIndex` 放行，`Term(5)` 也靠内存 `posIndex/posTerm` 命中（`wal.go:537`），随后 `findRecord(5)` 二分落到现存第一条 entries 记录（firstIndex≥18），`readEntries` 返回的条目里没有 index 5，`last-ref.firstIndex+1` 下溢为巨大 uint64，slice 越界 panic：
  `panic: runtime error: slice bounds out of range [:18446744073709551607] with capacity 6`（`wal.go:603`）。
- 为什么是问题：接口注释只说 `TruncateAfter` 删 `index > last` 的条目，没有任何「CompactBefore 之后不许截回快照点」的前置条件；而 `Term(posIndex)` 在同一状态下又声称可用（返回 posTerm），两个方法对同一 index 的可用性判断互相矛盾。上层（follower 冲突回退到快照点）一个合法调用序列就能把进程打崩。即使认为「不该这么调」，契约上也应返回 `ErrCompacted` 而不是 panic。附带：`CompactBefore` 删掉 position 段后重启，`posIndex/posTerm` 丢失，`Term(5)` 变为 `ErrCompacted`——同一操作序列重启前后行为不同（这是 F2 的次生现象，一并修）。
- 复现：`/tmp/t2repo/probe3`，panic 栈直接指向 `wal.go:603`。
- 备注：`TestModel`（`wal_test.go:520`）的随机模型不含 Reset，且其内存模型 `truncateAfter` 不做边界检查，所以既测不到 F1 也测不到 F2。

### F3 — P2 风险：`Append` 批内失败留下部分写入，错误后状态未定义且未写进契约

- 位置：`internal/wal/wal.go:305-311`（按段预算切块循环）；接口注释 `internal/storage/types.go:59-61`。
- 现象：一批条目被拆成多条记录跨段写入；中途 `roll`/`newSegment` 失败（如目录只读）时返回错误，但之前已写入的记录保留，`lastIndex` 已前移。探针 H：Append 2..10 失败，`Last()` 却变成 5。memstore 的 `Append` 是先全量校验再整体落 map，失败即全无（`memstore.go:44-72`）。
- 为什么是问题：接口没有写「Append 失败后日志处于什么状态」。上层若按「失败=没写入」重试同一批，会撞上 `append starts at 6, want …` 连续性检查而卡死；若按「可能部分写入」处理，又需要接口告诉它从哪继续。真实现在单记录写失败时有回滚（`wal.go:370-373`），批级却没有，语义半途而废。至少要在 `LogStore.Append` 注释里写明失败语义（全无 / 部分前缀），并让 memstore 与之一致。
- 复现：探针 H（目录 chmod 555 + 小段强制滚段），`H: batch append err=…permission denied but Last now=5`。

### F4 — P2 风险：`os` 调用越出 `internal/fileutil`，违反决策 D12 的字面约束

- 位置：`internal/wal/wal.go:101,145,413,584,647,665`（ReadDir/OpenFile/Remove + `f.Truncate/WriteAt/Sync` 等）；`internal/snapshot/snapshot.go:70,89,99,116,129`；`internal/meta/meta.go:48`。
- 现象：PLAN.md:159 D12 写「`os` 调用只允许出现在 `internal/fileutil`」。实际三个实现包都直接 import `os` 并调 ReadDir/OpenFile/Open/Remove/ReadFile。原子写、MkdirAll、SyncDir 确实收敛在 fileutil，但读目录、开段文件、删段/快照文件没有。
- 为什么是问题：D12 的目的是把可替换边界收口（换实现/故障注入走 store 接口）。现状是「写路径收口、读与删不收口」，与决策文本不符。要么把 ReadDir/Open/Remove 补进 fileutil，要么修订 D12 的措辞为「文件系统**写**原语只在 fileutil」——文档与实现必须挑一个改。评审视角这是文档-实现偏差 + 边界失守风险，不定 P1（不产生错误行为）。
- 复现：`grep -rn '"os"' --include='*.go' internal/ | grep -v _test`，五个文件命中（fileutil 两个 + 越界三个）。

### F5 — P2 风险：`storage.ErrCorrupt` 从未被返回，错误契约三分法名存实亡

- 位置：`internal/storage/types.go:49-50`（定义）；`internal/meta/meta.go:60`（唯一返回点）；`internal/wal/wal.go:210,227,519`、`internal/snapshot/snapshot.go:150` 返回的是 `codec.ErrCorrupt`/`codec.ErrShort`/`codec.ErrTooLarge` 的包装。
- 现象：文档 `docs/L1.md:96-98` 把 `ErrCompacted/ErrNotFound/ErrCorrupt` 定为 storage 层错误词汇。实际 wal/snapshot 的坏数据错误都是 codec 层 sentinel（`codec/errors.go:9-13`），`errors.Is(err, storage.ErrCorrupt)` 对它们全部为 false（探针 I 验证）。只有 meta 的「帧后有多余字节」一种情况返回 `storage.ErrCorrupt`。
- 为什么是问题：L3/L4 想统一识别「存储坏了需要走快照恢复」时，必须同时认识 storage 和 codec 两套 sentinel，而且接口注释根本没提 codec 错误会穿透出来。要么 wal/snapshot 把 codec 错误翻译成 `fmt.Errorf("...: %w", storage.ErrCorrupt)`，要么在接口文档写明错误集合。`docs/L1.md:265` 说「List 报错」但实现是跳过坏文件返回 nil（`snapshot.go:103-107`），见 F8。
- 复现：探针 I：`codec.ErrCorrupt == storage.ErrCorrupt? false`（wal 打开坏尾段路径返回的错误链不含 storage.ErrCorrupt）。

### F6 — P3 建议：memstore 返回共享底层数组，调用方可改坏存储内容

- 位置：`internal/storage/memstore/memstore.go:108`（Read 直接 append  map 里的 Entry）、`memstore.go:244`（Open 返回 metas map 里的 Config）。
- 现象：`Read` 返回的 `Entry.Data` 与内部 map 共享；调用方改写后再次 Read 读到被改的数据（探针：stored Data[0] 变 42）。Snapshot `Open`/`List` 返回的 `Config` 同样共享（List Config[0] 变 99）。wal 每次 Read 都从磁盘解码新缓冲（`wal.go:802` 拷贝），无此问题。
- 为什么是问题：测试替身比真实现「更容易被改坏」，上层若无意改了返回的 Data，memstore 测试会污染后续断言，真实现却没事——掩盖或制造假 bug。建议 Read/Open/List 返回深拷贝，与 wal 语义对齐。
- 复现：`/tmp/t2repo/probe2`。

### F7 — P3 建议：`Save(Index=0)` 行为不一致 + 接口未写前置条件

- 位置：`internal/snapshot/snapshot.go:45-47`（拒绝 index 0）；`internal/storage/memstore/memstore.go:220-236`（接受 index 0 且 Open ok=true）；`internal/storage/types.go:85-86`（注释无 index>0 约束）。
- 现象：真实现报 `snapshot: invalid index 0`，memstore 静默接受（探针 E）。`docs/L2.md:126` 已规定 `Snapshot.Meta.Index 必须 > 0`，但 L1 的接口注释没写。
- 为什么是问题：前置条件只活在真实现的报错里，接口使用者无从得知；memstore 测试构造 index=0 快照不会报错，换真实现就炸。把 `index > 0` 写进 `SnapshotStore.Save` 注释，memstore 同样校验。
- 复现：探针 E。

### F8 — P3 建议：`docs/L1.md` 与实现的其余偏差（逐条）

- `docs/L1.md:265`「缺 meta 帧 / 帧坏 → Open 跳过它，**List 报错**」vs `snapshot.go:86-107`：List 对坏文件是**跳过**（注释也写明 skipped），不报错。实现更合理（Open 基于 List），应改文档。测试 `TestCorruptSnapshotIsSkipped` 站在实现这边。
- `docs/L1.md:130`「List 返回所有快照」vs `types.go:89`「all **valid** snapshots」：接口注释与文档措辞不一致，同上统一到「跳过坏文件」。
- `docs/L1.md:202`「失败且是最后一个段 → `fileutil.Truncate`」vs `wal.go:213`：实际用 `f.Truncate`（os 文件句柄方法）。行为等价但与 D12 文本冲突（归入 F4）；`fileutil.Truncate`/`TempFile` 在仓库内**零调用**（grep 验证），是为文档承诺准备却没接上的死代码。
- `docs/L1.md:224`「重启后 firstIndex 可能小于 boundary，这是允许的」：实现一致（`rebuild` 从段首恢复），且 `wal_test.go:333-341` 只断言数据可读不断言 FirstIndex——契约点核对通过，但接口注释 `types.go:76-77` 没写「重启后 FirstIndex 可能回退」，上层若持久化依赖 FirstIndex 单调会踩坑，建议补注释。
- `docs/L1.md:358`「TestModel：20 种子 × 300 步」vs `docs/L1.md:302` DoD「1000 轮随机种子」：DoD 与实现记录自相矛盾（20 ≠ 1000）。实跑 `wal_test.go:521` 确为 20 种子。建议把 DoD 行改成与实现一致或说明缩水原因。

### F9 — P3 建议：接口对上层（L3/L4）的表达力缺口

- `Hint` 快速回退（`docs/L2.md:128-138`）需要「冲突 term 的第一个 index」。L1 只有 `Term(index)` 点查，L3 只能逐条回退扫描或整段 Read 后自己找 term 边界；raft 论文里的 `FindConflictByTerm` 类原语缺失。可后补，不阻塞，但建议现在在 LogStore 注释里写明「快速回退由上层用 Term+Read 组合实现」，免得 L3 各自发明。
- 成批 Append 已支持（`Append([]Entry)` + 攒批 `Sync`，`docs/L1.md:55` 的拆分兑现了）；快照列举 `List` 已有。这两点核对通过。
- `Read(from,to)` 无长度上限参数：`to=MaxUint64` 时 clamp 到 Last 后可能一次读回整段日志（`wal.go:468-469`），L4 发 AppendEntries 需要自己控制批大小。建议注释写明「调用方负责限制区间大小」。
- `MetaStore` 无 `Close`：真实现无句柄可关，成立；但接口不对称（LogStore 有 Close），文档可注明 MetaStore/SnapshotStore 无资源需释放。

## 逐条核对过的契约点（对照 docs/L1.md 编号）

| 契约点 | 出处 | 结论 |
|---|---|---|
| §1 数据类型 Entry/HardState/SnapshotMeta 字段与文档一致 | types.go:23-42 | 通过 |
| §2 Append 必须紧接 Last()，否则报错 | wal.go:295-301, memstore.go:52-59；TestAppendNonContiguous | 通过（批内失败语义未定义 → F3） |
| §2 Append 只写页缓存不 fsync | wal.go:369 无 Sync；roll/newSegment 例外地 Sync（wal.go:401,421） | 通过（滚段时旧段先 Sync 是加强不是违反） |
| §2 Sync 后可声称持久化 | wal.go:439-444 只 Sync 当前段；旧段在 roll 时已 Sync（wal.go:401） | 通过 |
| §2 Read: from<FirstIndex→ErrCompacted；to>Last→clamp；from>to→空 | wal.go:464-473, memstore.go:92-101；TestCompactBefore | 通过（检查顺序：from>last 先于 ErrCompacted，两实现一致） |
| §2 Term: 越界 ErrNotFound、被压缩 ErrCompacted | wal.go:533-553, memstore.go:114-128 | 基本通过；Reset 位置语义分叉 → F1；CompactBefore 后不一致 → F2 |
| §2 TruncateAfter 删 index>last | wal.go:557-629；TestTruncateAfterRecordBoundary/InsideRecord/DropsLaterSegments/ToZero | 通过（last=0 走 Reset(0,0)，两实现 Last=(0,0,true) 一致，探针 D）；F2 场景除外 |
| §2 CompactBefore 逻辑删、boundary>last 时 clamp | wal.go:633-658, memstore.go:164-176 | 通过（探针 F 两实现均 ErrCompacted） |
| §2 Reset 后 FirstIndex=index+1、Last=(index,term,true) | wal.go:695-701, memstore.go:181-184；TestReset | 通过（Term(posIndex) 的后续行为分叉 → F1） |
| §2 MetaStore.Save 原子+fsync；Load 缺文件→(zero,false,nil) | meta.go:34-51, fileutil/atomic.go:24-56；TestLoadMissing/TestSaveLoad/TestLoadCorrupt | 通过 |
| §2 单 goroutine、不要求并发安全 | types.go:53-54 注释明写 | 通过 |
| §3.3 尾段坏帧截断、中段坏报错、坏 magic 报错、短头重置 | wal.go:157-232；TestTornTail/CorruptLastRecord/CorruptMiddle/BadHeader/ShortHeader | 通过（错误类型穿透 → F5） |
| §3.4 重启后 firstIndex 允许回退 | wal.go:247-275；TestCompactBefore 重启段 | 通过（注释缺失 → F8） |
| §4 快照原子写、Open 跳过 meta 帧、KeepOnly、坏文件跳过 | snapshot.go:44-134；TestSaveErrorKeepsPrevious/TestCorruptSnapshotIsSkipped/TestSaveZeroIndexRejected | 通过（List 报错措辞、index=0 前置条件 → F7/F8） |
| §7 memstore 三接口 + Fault 钩子 | memstore.go 全文；TestLogFaultHook | 钩子覆盖 Append/Sync/Truncate/Save 失败点，但缺 FailResetN/FailCompactN，且失败语义与真实现有差（F1/F3/F6/F7） |
| D12 os 只在 fileutil | grep 全仓 | 不满足 → F4 |
| §10 三处落地调整（position 记录、按段切块、短头重置） | wal.go:35,305,160-190 | 实现属实；第 1 条恰恰是 memstore 没跟上的契约 → F1 |

## 我跑了什么命令、结果如何

在 `/Users/admin/worktrees/skiff-fx2`（HEAD `9e875a8`，工作树干净）：

- `git hash-object` 六个 Entry 文件 → 与 task.md blob SHA 全部一致。
- `gofmt -l .` → 无输出（干净）。
- `go vet ./...` → 通过，exit 0。
- `go test ./... -race -count=1` → 全部 ok（codec 1.4s / fileutil 1.6s / meta 1.5s / snapshot 1.7s / memstore 1.4s / wal 12.2s），exit 0。
- `go test ./internal/... -cover -count=1` → wal 81.2% / snapshot 76.8% / meta 76.5% / memstore 77.9%，与 docs/L1.md §10 附表一致。
- `grep -rn '"os"' --include='*.go' internal/ | grep -v _test` → wal/snapshot/meta 越界（F4）；`grep fileutil.Truncate\|fileutil.TempFile` → 零调用。
- 行为探针（仓库代码零改动；副本 `/tmp/t2repo` = `cp -R internal go.mod`，探针在 `/tmp/t2repo/probe{,2,3,4,5}`，`go run ./probeN`）：
  - probe（B/C/D/E/F/H/I）：确认 F1 两处分叉、TruncateAfter(0) 一致、Save(Index=0) 分叉、CompactBefore clamp 一致、批内失败部分写入（Last=5）、codec/storage sentinel 不同。
  - probe2：memstore Read/Open/List 别名污染、KeepOnly(不存在 index) 清空所有快照（与真实现一致，属实现共有行为，未单列问题）。
  - probe3：`CompactBefore(18)` 后 `TruncateAfter(5)` → panic at wal.go:603（F2）。
  - probe4/5：崩溃后「新段只剩头、旧段记录丢失」的重开路径 → Last=(0,0,false)，重新 Append(1) 正常，无 panic（排除一个疑似 P0）。
  - 探针 A（只读目录阻止滚段）：失败后重开 Last 仍 (1,1,true)，重试 idx2 成功——单记录失败回滚路径正确，无丢数据。

机械预检：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-2` → PRECHECK_OK（结果行附在回报）。

