fail: ISSUE-18 的修复不具崩溃一致性——CompactBefore 先持久化删段再迁移 position 标记，窗口内崩溃仍永久丢 Term(快照点)（P1）

# T-4R — 评审 T-4 修复（TruncateAfter 崩溃一致性 + position 标记生命周期）

- 评审者：skiff-fx2
- 被审对象：`skiff-fx1` @ `61f3400`（红 `3bdeee6`），base `17b8e5c`；diff 3 文件与契约一致
- 本分支已按契约对齐 `origin/main`（`17b8e5c`）；被审代码在分离 worktree `/tmp/t4-review`（61f3400）与 `/tmp/t4r-fx2-red`（3bdeee6）查看/运行
- 结论：**fail**。R1、R3 达成且实现质量好；R2 只在无崩溃路径达成，修复自身的崩溃窗口会复现 ISSUE-18 的原始症状（F1，P1）。另有 2 个 P2、3 个 P3。

## 发现

### F1 — P1：CompactBefore 的标记迁移窗口——删段已持久化、迁移未落盘时崩溃，ISSUE-18 原样复发

- 位置：`internal/wal/wal.go:743-763`（先 `os.Remove` 循环 → `fileutil.SyncDir` → 才调 `prependPosition`）；`prependPosition` 在 `wal.go:773` 起才开始写 tmp。
- 现象：`Reset(100,5)` + Append 101..160（SegmentSize=150，3 个段，标记在段 1）→ `Sync` → `CompactBefore(150)`。删除段 1、2 后 `SyncDir(l.dir)`（wal.go:753）已把删除持久化；此时崩溃（tmp 尚未创建，或 tmp 已写但未 rename——rename 前崩溃 Open 会把 tmp 清掉，wal.go:108-115），重开：
  - `Term(100) = (0, ErrCompacted)`（探针 W1）
  - `TruncateAfter(100) = ErrCompacted`（W1）
  - 之后继续 Append/CompactBefore 也**永远无法恢复**标记（Y1：`Term(100)` 仍 ErrCompacted）——posIndex/posTerm 只存在于内存，段一删就没了，这正是 ISSUE-18 的定义。
  - tmp 残留变体（Y3）：Open 清掉 tmp 后同样丢标记，`Term(100)=ErrCompacted`。
- 为什么是 P1：ISSUE-18 的验收语义是「CompactBefore 删掉标记段后，重启仍能回答 Term(posIndex)」。修复只覆盖了「CompactBefore 正常返回后重启」，没有覆盖「CompactBefore 执行中崩溃后重启」。崩溃窗口不是理论构造：删除循环与 tmp 写入之间隔着一次目录 fsync 和一次整段拷贝（`prependPosition` 把首段全部内容读进内存再写 tmp，wal.go:797-806），窗口是毫秒级甚至更长的真实区间。R2 的「重启」在崩溃一致性语境下必须包含崩溃后重启。
- 修法方向（与 ISSUE-20 的处置同构）：**先写迁移后的新首段（tmp+fsync+rename+SyncDir），确认标记已在新首段持久化，再删旧段**。或者把标记写进独立的 marker 文件/新段而不是改写现有首段。当前顺序「先删后补」与 Reset 的已知缺陷（ISSUE-20）是同一个反模式。
- 复现：`/tmp/t4r-fx2-repo/probe3`（W1）、`probe5`（Y1/Y3）。输出：
  `W1 COMPACT-CRASH(no tmp): Term(100)=(0,storage: entry compacted) Last=(160,5,true) FirstIndex=146`
  `Y1 after more work: Term(100)=(0,storage: entry compacted)`
- 注：红测试 `TestCompactBeforeKeepsPosMarkerAcrossRestart` 只测正常路径 Close→Open，测不到这个窗口；这不是测试造假，是覆盖缺口。

### F2 — P2：resetTo 沿用了 ISSUE-20 的「先删后写」窗口，且现在被 TruncateAfter(posIndex) 新路径放大

- 位置：`internal/wal/wal.go:855-866`（`resetTo`：Remove 全部段 → SyncDir → newSegment → 写标记 → Sync）。
- 现象：`TruncateAfter(posIndex)` 现在走 `resetTo`（wal.go:643-647，R3 的修复路径）。在「删完旧段+SyncDir」与「新段标记 Sync」之间崩溃 → 重开 `Last=(0,0,false)`、`Term(posIndex)=ErrNotFound`、`FirstIndex=1`（探针 W4）。上层若信任 Last() 会从 1 重新 Append，造成 index 复用；快照点丢失后只能靠 L3 从快照元数据重新 Reset（Y2 验证手动 `Reset(100,5)` 可恢复，但 L1 自身无法自愈）。
- 为什么不是 P1：这是 ISSUE-20 的既有缺陷（T-4 契约范围外，issue 仍 open），修复没有引入新缺陷，只是让**更常走的路径**（follower 回退到快照点）也经过这个窗口。契约第 3 条明确要求推演「resetTo 是否也有同样的窗口」——答案是有，如实记录。定 P2 提示 conductor：修 ISSUE-20 时应一并覆盖 resetTo（两者已是同一函数，修一处即修两处）。
- 复现：probe3 W4：`W4 RESETTO-CRASH: Last=(0,0,false) Term(100)=(0,storage: not found) FirstIndex=1`；随后 `Append(101)` 报 `want 1`。

### F3 — P2：TruncateAfter 的「删后段」与「切本段」之间崩溃，重开后日志比调用前短但比目标长——语义未写进文档

- 位置：`internal/wal/wal.go:653-660`（先删 si 之后所有段）→ `:679-716`（再切/重写本段）。
- 现象：Append 1..30（4 段）→ Sync → `TruncateAfter(12)` 在删掉段 3、4 之后、切段 2 之前崩溃：重开 `Last=16`（段 2 的尾），13..16 复活（探针「CRASH-WINDOW」：`Last=(16,1,true)`，`Read(13,30)` 返回 4 条）。
- 为什么是问题：TruncateAfter 未返回成功，上层不应假设截断已生效，这本身合法（操作未确认）。但**已 Sync 的 13..16 在崩溃后复活**意味着 raft 层若已按「冲突」逻辑丢弃了这些条目的内存状态，重启后会读到与冲突裁决矛盾的条目。Raft 安全性靠 term 匹配兜底，不必然出错，但接口文档应写明「TruncateAfter 失败/未返回时，重启后日志可能处于 (last, 原Last] 之间的任意位置」。docs/L1.md §3.4 新文本只描述了记录内撕裂窗口，没提段删除窗口。定 P2（风险+文档缺口），不是 P1：无已确认数据丢失，且该窗口在 base 就存在（非本次引入）。
- 复现：`/tmp/t4r-fx2-repo/probe`（第一个场景）。

### F4 — P3：`hasPosMarker = index > 0` 顺手改变了 Reset(0,0)/TruncateAfter(0) 的 Term(0) 语义，memstore 未同步

- 位置：`internal/wal/wal.go:296`（rebuild）、`wal.go:894`（resetTo）；对照 `internal/storage/memstore/memstore.go:114-128`（无 posMarker 概念）。
- 现象：修复前 `Reset(0,0)` 后 `Term(0)=(0,nil)`（T-2 报告探针 D 记录过）；修复后 in-mem 与重启都是 `(0, ErrNotFound)`（探针 U3/U4）。wal 自身前后一致（这点做得对），注释也解释了动机（fresh-empty 语义）。但 memstore 的 `Term(0)` 在 `Reset(0,0)` 后仍返回 `(0,nil)`（走 `index==lastIndex` 分支）——T-2 F1 指出的 memstore/wal 语义分叉家族又添一例。
- 为什么是 P3 不是 P1：`Term(0)` 不是合法 raft 调用（index 从 1 起），且 memstore 分叉是 T-2 F1 已立案的存量问题（ISSUE 编号见 T-2 报告），不算 T-4 新引入。但 T-4 改了 wal 侧行为而没动 memstore，分叉面扩大，建议随 memstore 对齐任务一并处理。
- 复现：probe10 U3/U4。

### F5 — P3：docs/L1.md §3.3 仍写 `fileutil.Truncate`，实现用 `f.Truncate`；§3.4 未提 F3 的段删除窗口

- 位置：`docs/L1.md:203`（「截断到最后一个好帧的末尾（`fileutil.Truncate`）」）vs `wal.go:213/242`（`f.Truncate`）。T-2 F8 已指出该偏差，本次文档更新（§3.3 加了重叠消解、§3.4 重写）没有顺手修正。`fileutil.Truncate`/`TempFile` 依旧零调用。
- 另：§3.4 新文本「崩溃留下的是旧首段或新首段，二者都完整」只对 **rename 窗口**成立，对 F1 的「删段已持久化、tmp 未写」窗口不成立——文档把崩溃一致性说得比实现强。建议随 F1 修复一并改写。
- `docs/L1.md` §11 修复记录本身与实现一致（三条 issue 的修法描述准确）。

### F6 — P3：`prependPosition` 整段读进内存 + 失败路径的句柄/状态残留

- 位置：`internal/wal/wal.go:797-806`（`old := make([]byte, seg.size-segmentHeaderSize)` 一次性读整段）、`wal.go:820-833`（rename 成功后 `seg.f.Close()`/重开失败时直接 return err，`l.segments` 仍指向旧句柄/旧 offset）。
- 现象：64 MiB 默认段下每次标记迁移分配 ~64 MiB 临时缓冲（L1 目标「~1000 行小实现」可接受，但值得注明）；rename 后重开失败的罕见路径上，内存索引已按新布局 shift 而文件句柄还是旧的（实际 rename 后旧句柄仍指向同一 inode，offset shift 已发生但 records 未 shift——状态混合）。单 goroutine + 出错即弃用实例的约定下风险低。
- 建议：迁移用 `io.Copy` 流式拷贝；rename 后的 rebind 失败路径把 Log 标记为不可用或回滚内存索引。

## 必须核对项逐条结论

| 契约要求 | 结论 |
|---|---|
| R1（ISSUE-17）：不原位覆盖已 Sync 记录；撕裂后旧/新记录二选一完整，前缀不丢 | **达成**。`wal.go:693-715` 追加+fsync+截尾；红测试在旧实现上 `cut=15/oldlen: Last=(0,_,false)` 复现丢前缀，新实现全撕裂扫描通过。我另构造「追加后未截断」崩溃镜像（X1/X3）：重叠消解正确，双重 stale 记录链也正确（`1/t1 2/t1 3/t1 4/t2 5/t2 6/t2`） |
| R2（ISSUE-18）：删标记段后重启 Term(posIndex) 可答 | **部分达成**。正常路径通过（红测试绿）；崩溃窗口复发（F1，P1）→ 整体判 fail |
| R3（ISSUE-2）：CompactBefore 后 TruncateAfter(posIndex) 不 panic、Last/FirstIndex 正确 | **达成**。`wal.go:643-647` 走 resetTo；红测试在旧实现 `FirstIndex=18, want 6` 失败（旧代码该序列在 t4 测试的段大小下不 panic 但状态错；T-2 的 panic 序列我也在旧实现复现过），新实现含重启+续写全通过 |
| 红测试有效性：3bdeee6 上三个测试必须失败 | **确认**。三个全 FAIL（输出见下）；61f3400 上三个全 PASS |
| 红绿之间既有断言未被改弱 | **确认**。`git diff 3bdeee6..61f3400 -- internal/wal/` 只有 wal.go（+213/-20），三个 test 文件零改动；`git diff 17b8e5c..3bdeee6` 只新增 t4_red_test.go |
| 崩溃点枚举：TruncateAfter 三段 | 追加→fsync 窗口：旧记录完整，重开消解为旧或新（X1 验证）；fsync→Truncate 窗口：同上；Truncate 后 Sync 前：新记录已 fsync，完整。段删除窗口见 F3 |
| 崩溃点枚举：prependPosition 四段 + tmp 清理 | tmp 写→fsync→rename 窗口安全（U5：残留 tmp+完整段，Open 清理后无损）；**删段→tmp 窗口不安全（F1）**；rename→SyncDir 窗口：rename 已原子生效，安全 |
| 崩溃点枚举：resetTo 先删后写 | 与 ISSUE-20 同窗口（F2），探针 W4 实证 |
| openSegment 重叠消解 | 正确。弹出条件 `lastIndex >= ref.firstIndex`（wal.go:260）对 position 标记也成立（标记 firstIndex=lastIndex=posIndex，后续 entries firstIndex=posIndex+1 不触发弹出，P4 验证）；连续多次截断的 stale 链正确（X2/X3） |
| crc 对但 payload 解不开 → 截断，会否吞合法记录 | 不会。合法记录 payload ≥1 字节 recordType 且 decodeRecord 严格校验（count>0、index 连续、Done()）；crc valid + 解不开只可能是撕裂零填充凑巧（全零帧头 len=0 crc=0）。W5 验证：全零 8 字节尾帧被截，前缀 1..5 完好。非尾段仍报错（wal.go:234-237），不静默 |
| findRecord 按 firstIndex 谓词二分 | 正确。append-then-cut 后 lastIndex 不单调但 firstIndex 严格递增（缩短记录 firstIndex=被替换记录 firstIndex，而被替换记录已从索引弹出/或 kept-filter 丢弃）；`firstIndex > index` 谓词单调，j-1 后检查 containment（wal.go:490-496）。X1..X5、S1..S3 各种 stale 布局下 Read/Term/Truncate 全部正确 |
| Read 只读 live extents / rebuild hasPosMarker | 正确。dead 字节夹在 live 记录间时按 extent 分段读（wal.go:534-568），X4 跨洞 Read 正确；position 记录跳过（wal.go:553）。`hasPosMarker = r.lastIndex > 0` 使 (0,0) 标记不冒充快照点，重启前后一致（U3/U4），但 memstore 分叉见 F4 |
| 新误读/漏读/静默吞 | 未发现。S1 的 `Read(100,160)=ErrCompacted` 是 firstIndex=146 的正确行为（100<146）；V1/V2/V3 双压缩+截断对照组全部一致 |
| 文档一致性 | §3.3/§3.4/§11 主体与实现一致；例外见 F5 |
| 回归 | gofmt 干净、vet 通过、全量 -race 通过（61f3400，见下） |

## 我跑了什么命令、结果如何

- `git fetch origin && git reset --hard origin/main`（本分支，契约授权）→ HEAD `17b8e5c`。
- `git worktree add --detach /tmp/t4-review 61f3400`；红 commit 用 `/tmp/t4r-fx2-red`（`/tmp/t4-red` 已被其他 worker 占用，未触碰）。
- `git diff 17b8e5c..61f3400 --stat` → 3 文件（docs/L1.md +34、t4_red_test.go +269、wal.go +233/-20），与契约一致。
- `git diff 3bdeee6..61f3400 -- internal/wal/` → 仅 wal.go；test 文件零改动。
- 在 `/tmp/t4-review`（61f3400）：
  - `gofmt -l .` → 无输出；`go vet ./...` → exit 0。
  - `go test ./... -race -count=1` → 全 ok（wal 23.9s），exit 0。
  - 三个红测试 `-v -count=1` → 全 PASS。
- 在 `/tmp/t4r-fx2-red`（3bdeee6）：
  - 三个红测试 → 全 FAIL：`cut=15/oldlen: Last=(0,_,false); the synced prefix 1..5 was lost`、`Term(100) after restart = 0, storage: entry compacted`、`FirstIndex = 18, want 6`。
  - `go test ./internal/wal/ -count=1` → 仅这三个 FAIL，既有测试全过（红 commit 不破坏存量）。
- 行为探针（仓库零改动；`/tmp/t4r-fx2-repo` = 61f3400 的 `cp -R internal go.mod`，probe{,2..10}）：
  - probe/probe3：F3 段删除窗口（Last=16 复活）、W1 标记迁移窗口（Term(100)=ErrCompacted）、W4 resetTo 窗口（fresh-empty）、W5 零帧尾截断正确。
  - probe4：X1..X5 重叠消解/双重 stale/跨洞 Read 全正确。
  - probe5：Y1 标记丢后不可自愈、Y3 tmp 残留变体同丢、Y4 双迁移正常路径正确。
  - probe6/probe8：Z1/Z2、V1/V2/V3 双压缩+截断对照组——Read/Term/Truncate 全部正确（排除一个疑似误读）。
  - probe7：q1 确认 `TruncateAfter` 在 Close 后调用报 ErrNotFound 属调用方错误，非缺陷。
  - probe9：S1..S3 迁移+截断+回退快照点组合正确。
  - probe10：U1 只读目录 CompactBefore 失败不脏状态、U3/U4 Term(0) 语义变化、U5 残留 tmp 清理无损。
- 机械预检：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-4R` → 结果一行附回报。
- 清理：`git worktree remove --force /tmp/t4-review /tmp/t4r-fx2-red`（评审 worktree；/tmp/t4r-fx2-repo 为纯副本目录，直接 rm）。

## 给 conductor 的备注

- 契约「回报命令」代码块是未填充的占位符 `@@REPORT@@`。我按 T-2 契约中同一 conductor 的地址发送回报；若地址已变请 conductor 以 manifest 为准补发。
- F1 建议开新 issue（或并入 ISSUE-18 重开）：「CompactBefore 标记迁移先删后写，崩溃窗口丢快照点」；修法与 ISSUE-20 同构（先写后删），两者可合并成一个修复任务。

