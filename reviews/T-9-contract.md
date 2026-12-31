pass sha=3df5ad3

# T-9 — L0 契约与测试评审（docs/L0.md 对照 + 测试清单 + 覆盖率）

- 评审者：skiff-fx2（契约与测试视角；正确性/边界/崩溃一致性归 T-8，不重复）
- 被审：main @ `3df5ad3`；`docs/L0.md`（209 行，blob 出自 `2195057`）、`internal/codec/`、`internal/fileutil/`
- 本分支已对齐 origin/main；被审代码在分离 worktree `/tmp/t9`，变异在副本 `/tmp/t9-mut`，仓库零改动
- 结论：**pass**。无 P0/P1。1 个 P2（崩溃点测试是同义反复，§2.6 该条实质未测）、6 个 P3。

## A. docs/L0.md ↔ 实现对照

| 项 | 文档 | 实现 | 结论 |
|---|---|---|---|
| §1.2 Encoder 8 个方法签名 | U64/U32/Bool/PutBytes/String/Bytes/Len/Reset | encoder.go:15-49 全部一致，无 error | ✓ |
| §1.2 Bytes() 失效语义 | 下一次写入或 Reset 后失效 | encoder.go:41-43 注释一致 | ✓ |
| §1.2 PutBytes 重名注记 | 「重名，写端用 PutBytes」 | Encoder 只有 PutBytes，Decoder 只有 Bytes，**已无重名**；注记是历史残留，读者会找不存在的旧名 | F1（P3）：删注记 |
| §1.3 Decoder 7 行边界表 | ErrShort（varint 不够/空 buf）| decoder.go:34-35（U64 n==0）、58-59（Bool）、83-84（Bytes）| ✓ 逐行核对 |
| | varint >10 字节/溢出 → ErrCorrupt | decoder.go:37-38（binary.Uvarint n<0）| ✓ |
| | Bytes 长度 > max → ErrTooLarge **先判** | decoder.go:80-82 在 Remaining 检查之前 | ✓（顺序有测试钉住，变异被杀）|
| | 长度 > Remaining → ErrShort | decoder.go:83-84 | ✓ |
| | Bool 非 0/1 → ErrCorrupt | decoder.go:68-69 | ✓ |
| | U32 > MaxUint32 → ErrCorrupt | decoder.go:50-51 | ✓ |
| | Done 多余字节 → ErrCorrupt | decoder.go:104-108 | ✓ |
| §1.3 max 默认 64MiB | MaxValueLen | encoder.go:6 = 64<<20，NewDecoder 默认 | ✓ |
| §1.3 NewDecoderWithMax | **文档未列** | decoder.go:24-29 存在（非正 max 回退默认）| 记一笔：文档外扩展，建议补进 §1.3（F1 一并）|
| §1.3 Bytes 不拷贝 | 子切片，调用方拷贝 | decoder.go:73-74 注释+实现一致 | ✓ |
| §1.4 三个错误值 | errors.Is 可用 | errors.go:7-13 sentinel；测试全部用 errors.Is | ✓ |
| §1.5 常量 | FrameHeaderSize=8、MaxFrameSize=64MiB | frame.go:13,15 | ✓ |
| §1.5 WriteFrame/ReadFrame/FrameSize/ScanFrame | 语义如文档 | frame.go:27,43,24,64；EOF→ErrShort、crc 坏→ErrCorrupt、空 payload 允许（TestFrameRoundTrip nil/{}）| ✓ |
| §1.5 maxLen 语义 | 文档只说「超 maxLen → ErrTooLarge」 | frame.go:49：`maxLen>0` 才生效，**0 = 只受 MaxFrameSize 约束**；代码注释写清了，文档没写 | F2（P3）：文档补 maxLen==0 语义 |
| §1.6 快照用法 | 「第一个帧是 meta，后面是状态机数据**帧**」 | snapshot 实际是 meta 帧 + **裸字节流**（docs/L1.md §4 与实现一致）| F3（P3）：L0 §1.6 措辞改「裸数据」 |
| §2 七个函数 | 全部列出 | atomic.go:10,24；fs.go:14,31,44,66,96 全部存在 | ✓ |
| §2.1 六步顺序 | tmp→fn→Sync→Close→Rename→SyncDir | atomic.go:26-55 顺序一致；同目录 CreateTemp | ✓（Sync-after-Close 变异被杀）|
| §2.1 失败「%w 包装」 | 返回用 %w 包装的错误 | atomic.go 直接 `return err`，**无包装**（errors.Is 仍可用，测试也过）| F4（P3）：文档与实现二选一改齐 |
| §2.2 SyncDir | 伪码 defer Close | fs.go:18-26 捕获 Close 错误（比伪码强）；windows 返回 nil 分支在 | ✓ |
| §2.3 MkdirAll 伪码 | 忽略 Exists/Mkdir/SyncDir 错误 | fs.go:44-63 全部传播错误、ErrExist 容忍（比伪码强）| ✓ 实现更强，无需改 |
| §2.4 Truncate | 不扩文件 | fs.go:66-93 另有 size==当前早退、负数拒绝（文档未提，测试已钉）| ✓ 差异良性，F4 顺带补一句 |
| §2.5 无状态/无并发/不打日志 | — | 全部符合 | ✓ |
| §3 行数 | ~450 | 实际 429（49+109+98+14+57+102）| 噪声，符合估算 |

### D12 判断（给 conductor 的决定依据，不算 L0 缺陷）

`git grep '"os"' -- '*.go' | grep -v _test`：除 fileutil 外，wal/snapshot/meta 三个包共 **18 处**直接 os 调用（ReadDir/OpenFile/Open/Remove/ReadFile）。L0 视角的根因：**fileutil API 面缺读/删原语**——只有写路径（AtomicWrite*、MkdirAll、SyncDir、Truncate）收敛了，读目录、开文件、删文件没有对应封装，上层必然绕过。且 `fileutil.Truncate`/`TempFile` 在仓库内**零调用**（wal 用打开句柄的 `f.Truncate`，fileutil 版本是按路径重开——API 形状不匹配实际需求）。建议二选一：
1. fileutil 补 `ReadDir/Open/OpenFile/Remove/ReadFile` 薄封装 + 把 Truncate 改成句柄版（或加 `TruncateFile(f, size)`），D12 字面成立；
2. 修订 D12 措辞为「文件系统**写/持久化**原语只在 fileutil；只读与删除可直接 os」，并删掉零调用的 Truncate/TempFile 或给它们找到真实用途。
倾向 2（成本低、诚实）；1 的收益主要是未来 VFS 替换面完整。

## B. 测试清单对照

### §1.7（codec）

| 清单项 | 测试 | 结论 |
|---|---|---|
| 随机值序列 round-trip（含 0/1/MaxUint64/空串）| TestEncoderDecoderRoundTrip | 部分：**固定序列**非随机；**1<<63 缺失**（§1.7 明确列出）→ F5（P3）|
| fuzz 不许 panic | FuzzDecoder、FuzzScanFrame 真实存在 | ✓ 各跑 8s（~630 万 execs）无 crash、无新 interesting |
| 帧任意字节截断 → ErrShort | TestFrameTruncatedAtEveryOffset（ReadFrame+ScanFrame 双查，含完整帧对照）| ✓ 硬 |
| 翻转 len/crc/payload 任一位 → 对应错误 | TestFrameBitFlip | 部分：只断言 `err != nil`，未按区域断言 ErrTooLarge/ErrCorrupt；「不分配内存」**无任何断言**（无 AllocsPerRun）→ F6（P3）|
| len=0xFFFFFFFF → ErrTooLarge | TestFrameTooLarge + TestScanFrameNeverAllocatesForHugeLength | ✓（后者名字声称 never-allocates 但没测分配，归 F6）|
| U64 边界 0/1/1<<63/MaxUint64 | TestEncoderDecoderRoundTrip | 1<<63 缺 → F5 |
| Done 多余字节 | TestDecoderCorrupt/trailing_bytes | ✓ |

### §2.6（fileutil）

| 清单项 | 测试 | 结论 |
|---|---|---|
| 新文件/覆盖 | TestAtomicWriteNewFile / TestAtomicWriteOverwrite | ✓ |
| fn 错误 → 旧内容 + 无 tmp 残留 | TestAtomicWriteStreamErrorKeepsOldContent（断言 errors.Is + 目录只剩目标）| ✓ 硬（no-cleanup 变异被杀）|
| 崩溃点：只建 tmp 不 rename | TestAtomicWriteCrashPoint | **同义反复**：手工写一个 tmp 文件再 stat 目标，**没有执行 AtomicWriteStream 的任何代码**；把实现整个删掉该测试照样过 → F7（P2）|
| Truncate 变短/超大报错 | TestTruncate（另钉 same-size no-op、负数）| ✓ 硬（>= 变异被杀）|
| MkdirAll 多级 + SyncDir | TestMkdirAll（多级+幂等）、TestSyncDir | ✓（SyncDir 只测 happy path）|
| Exists 存在/不存在/**权限错误** | TestExists | 权限错误分支**无测试**（清单明确列出）→ F8（P3；可用 chmod 000 目录+非 root 构造）|

### 变异表（/tmp/t9-mut 副本，10 个变异，8 杀 2 存活）

| 变异 | 结果 |
|---|---|
| Decoder.Bytes `n > max` → `n >= max` | **存活**——n==max 边界无测试（文档语义是 >max 拒绝、==max 接受）→ F5 一并补 |
| Bool 接受 2 | 被杀（TestDecoderCorrupt/bad_bool）|
| AtomicWriteStream 去掉 SyncDir | **存活**——rename 后目录持久化步骤无任何断言 → F7 佐证 |
| AtomicWriteStream Sync 移到 Close 后 | 被杀（TestAtomicWriteNewFile：对已关句柄 Sync 报错）|
| Truncate `size > fi.Size()` → `>=` | 被杀（TestTruncate same-size）|
| ReadFrame 跳过 crc 校验 | 被杀（TestFrameBitFlip）|
| Done 恒 nil | 被杀（TestDecoderCorrupt/trailing_bytes）|
| U32 溢出检查去掉 | 被杀（TestDecoderCorrupt/u32_overflow）|
| Bytes 的 TooLarge/Short 检查顺序对调 | 被杀（TestDecoderTooLarge：先判上限）|
| fn 失败不清理 tmp | 被杀（TestAtomicWriteStreamErrorKeepsOldContent）|

## C. 覆盖率（-covermode=atomic）

| 包 | 实测 | 文档声称 | 一致 |
|---|---|---|---|
| codec | 95.9% | 95.9% | ✓ |
| fileutil | 79.5% | 79.5% | ✓ |

函数级未全覆盖（全部是错误分支空洞，除两处）：
- codec：NewDecoderWithMax 66.7%（默认回退分支没测——文档外扩展连测试也薄）；WriteFrame 87.5% / writeAll 83.3%（写错误/短写没测）；translateIOErr 66.7%（非 EOF 错误透传没测）。
- fileutil：AtomicWrite 80%（短写分支）；AtomicWriteStream 78.3%（Sync/Close/Rename/SyncDir 失败路径全没测——与 F7 同源：**失败路径零覆盖**）；SyncDir 77.8%（open 失败/close 错误）；Exists 83.3%（权限错误，F8）；MkdirAll 69.2%（Exists 错误/parent 递归失败/Mkdir 失败）；Truncate 88.9%（open 失败）；TempFile 75%（CreateTemp 失败）。
评估：codec 的空洞是无害错误透传；fileutil 的空洞集中在「持久化链条失败」——恰是 L1 崩溃一致性依赖的部分，建议随 F7 用故障注入（如只读目录、路径占位）补 2-3 个失败路径测试。

## D. API 表达力（给 L1/L2 的余量）

- **fileutil 缺读/删原语**（ReadDir/Open/Remove/ReadFile）→ D12 被迫失守（见 A 节，18 处）。
- **ReadFrame 不返回消耗字节数**：snapshot.readMeta（snapshot.go:136-157）为了拿 metaLen 手工重写了帧头解析+_crc 校验——L0 已有全部逻辑却复用不上。建议 `ReadFrame` 加变体 `ReadFrameN`（返回 n）或让 ScanFrame 支持 io.Reader。
- **Truncate 形状不匹配**：按路径重开 vs wal 需要句柄版；零调用（见 A）。
- **Encoder 无上限检查**：PutBytes 超 64MiB 编码成功、WriteFrame 才拒——写端晚失败。L2 的 entryCount/data 上限靠上层自查（docs/L2.md:125），可接受但可在 Encoder 注释写明「上限由帧层/调用方负责」。
- Decoder.Bytes 别名语义已写清且 wal/snapshot 都拷贝了，无碍。
- L2 需要的 `maxLen` 上限、ErrTooLarge/ErrCorrupt 区分、crc32c——L0 全部够用（docs/L2.md:101,245-248 的用法都能表达）。

## 发现分级清单

| ID | 级别 | 内容 |
|---|---|---|
| F7 | P2 | §2.6「崩溃点」测试同义反复（不调用被测代码）+ SyncDir 变异存活 + AtomicWriteStream 失败路径零覆盖：原子写清单的崩溃一致性条目**实质未测**。建议：用「路径占位目录」让 Rename 失败、只读目录让 SyncDir 失败，断言旧内容/无残留；崩溃点测试改为对 AtomicWriteStream 注入 fn 内 panic 或分步 hook |
| F1 | P3 | §1.2 PutBytes「重名」注记已失效；NewDecoderWithMax 未入文档 |
| F2 | P3 | §1.5 未写 maxLen==0 语义（代码注释有） |
| F3 | P3 | §1.6 快照「数据帧」应为「裸数据」（与 L1 §4 对齐） |
| F4 | P3 | §2.1「%w 包装」与实现不符（直接 return err）；§2.4 早退/负数拒绝未入文档 |
| F5 | P3 | U64 边界 1<<63 缺测；Bytes n==max 边界缺测（变异存活）；round-trip 是固定序列非随机 |
| F6 | P3 | 位翻转只断言 err!=nil 未按区域分错误类型；「不分配内存」无断言（AllocsPerRun 可补） |
| F8 | P3 | Exists 权限错误分支无测试（清单明确列出） |

## 我跑了什么命令、结果如何

- `git fetch origin && git reset --hard origin/main` → `3df5ad3`；`git worktree add --detach /tmp/t9 3df5ad3`。
- 在 `/tmp/t9`：`go test ./internal/codec ./internal/fileutil -count=1` 全 ok；`gofmt -l` 干净；`go vet` exit 0。
- `go test -coverprofile=/tmp/t9cover.out -covermode=atomic` + `go tool cover -func` → codec 95.9% / fileutil 79.5%（与文档一致），函数级明细见 C。
- `go test -fuzz FuzzDecoder -fuzztime 8s` / `-fuzz FuzzScanFrame -fuzztime 8s` → 各 ~630 万 execs，PASS，无 crash。
- `git grep '"os"' -- '*.go' | grep -v _test` → L1 三包 18 处直接 os 调用；`grep fileutil.Truncate\|TempFile` 上层零调用。
- 变异：`/tmp/t9-mut`（cp -R 副本），10 个变异逐个 patch→`go test`→还原，8 杀 2 存活（表见 B）。
- precheck：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-9` → 结果附回报。
- 清理：`git worktree remove --force /tmp/t9`；`rm -rf /tmp/t9-mut /tmp/t9cover.out /tmp/t9-mut-*`。

