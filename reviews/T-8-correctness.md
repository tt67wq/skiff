pass sha=3df5ad3

# T-8 — L0 正确性评审（codec + fileutil）

- 评审人：skiff-fx1（正确性视角；契约对照/测试清单/覆盖率归 T-9，未重复）
- 被审：main `3df5ad3`；`internal/codec`（decoder/encoder/errors/frame）、`internal/fileutil`（atomic/fs）、docs/L0.md
- 方法：通读全部实现 + 调用方 grep；`/tmp/t8`（`cp -R` 副本，仓库零改动）写 8 个探针测试实证；两个 fuzz target 各跑 15s。
- 结论：**pass**。无 P0/P1。2 个 P2、5 个 P3。

## 发现

### P2-1 AtomicWriteStream：Rename 后 SyncDir 失败 → 报错但目标已被替换，注释承诺失真

- 位置：`internal/fileutil/atomic.go:50-55` + 注释 `:22-23`（"If anything fails … the target keeps its old content"）。
- 现象：`os.Rename` 成功后 `SyncDir(dir)` 失败（实证：fn 里把目录 chmod 成 0o333，rename 只需 w+x 仍成功，SyncDir 的只读 Open 失败）→ 返回错误，但目标文件**已经是新内容**（探针 `TestProbeSyncDirFailAfterRename`：`err=open …: permission denied target="new" files=[state]`）。defer 的 `os.Remove(tmpName)` 此时删的是不存在的路径（无害 no-op）。
- 为什么是问题：调用方（`meta.Save`、`snapshot.Save`）按注释理解「失败=旧内容保留」，可能据此回滚内存状态或重试旧值，而磁盘已是新值。另有一个更深的窗口：rename 已生效但目录 fsync 未完成时断电，重启后 rename 可能丢失（回到旧内容）——即该错误路径下**新旧两种结局都可能**，语义必须写清而不是承诺其一。
- 定 P2 而非 P1：无已确认数据损坏（rename 前 tmp 已 fsync，新内容完整；旧内容丢是「替换成功后目录项未落盘」的标准原子写窗口），错在文档/注释把话说满了。wal 的同类路径（T-4b 修复）已在 docs/L1.md 如实描述，L0 应同样处理。
- 修法方向：注释与 docs/L0.md §2.1 改为「Rename 之前的失败保证旧内容；Rename 之后 SyncDir 失败时目标可能已是新内容，且断电后可能回退旧内容」；或返回值区分阶段。
- 级别：**P2**。

### P2-2 原子替换后文件权限从 0644 静默变 0600

- 位置：`internal/fileutil/atomic.go:26`（`os.CreateTemp` 固定 0600）→ `:50` rename 覆盖。
- 现象：探针 `TestProbeAtomicPerms`：0644 的 `state` 被 `AtomicWrite` 覆盖后变 `-rw-------`。
- 为什么是问题：影响所有经 AtomicWrite/Stream 落盘的文件（`meta/state`、`snapshot/*.snap`；wal 段不走此路径，仍 0644——同一节点目录里权限不一致）。单用户部署无碍；换 uid 的运维/备份进程、多进程读快照会突然 EACCES。行为未写进任何文档。
- 定 P2：真实风险但当前单机单用户场景不触发损坏；至少要文档写明，或 rename 前 `tmp.Chmod(0o644)`（或继承旧文件 mode）。
- 级别：**P2**。

### P3-1 fn panic 时 tmp 残留（defer 清理只认 err != nil）

- 位置：`internal/fileutil/atomic.go:32-39`。
- 现象：探针 `TestProbeFnPanicResidue`：fn 写入部分后 panic → 目录留下 `state.tmp-1964616768`。
- 评估：panic 属调用方 bug，进程通常随之崩溃，此时任何写法都会留 tmp（崩溃一致性本就靠「rename 前 tmp 无效」兜底）；但 recover 后继续跑的场景会累积垃圾。snapshot 目录的 tmp 不以 `.snap` 结尾会被 List 忽略，无正确性影响。建议 defer 无条件清理（`if err != nil || panicked`）或文档注明。级别：**P3**。

### P3-2 MkdirAll 把「路径是普通文件」当成功

- 位置：`internal/fileutil/fs.go:45-51`（`Exists` 对 regular file 返回 true → MkdirAll 返回 nil）。
- 现象：探针 `TestProbeMkdirAllEdges`：`MkdirAll(<regular file>) = nil`。调用方随后往里写文件才报错，错误位置远离根因。`os.MkdirAll` 会返回 ENOTDIR。建议 Exists 改 Stat 判 IsDir。另 `MkdirAll("")` 报 `mkdir : no such file or directory`（可接受，但与标准库行为不同）。级别：**P3**。

### P3-3 错误包装未满足 docs/L0.md §2.1「返回用 %w 包装的错误」

- 位置：`internal/fileutil/atomic.go:28,41,44,48,51,54` 等全部裸 `return err`。
- 现象：探针 `TestProbeAtomicFailurePaths`：missing-dir 错误无 `fileutil:` 前缀；但 `*os.PathError` 自带路径与操作名，`errors.Is/As` 全部可用，fn 的自定义错误也原样保真（`errors.Is(err, boom)=true`）。
- 判 P3 不判 P2 的理由：文档承诺的「包装」意图是可追溯 + errors.Is 可判——os.PathError 已提供路径上下文，fn 错误保真反而比包装更利于调用方判等；实质损失仅是缺 `fileutil` 包名一层。属文档-实现措辞偏差，改文档或统一加 `fmt.Errorf("fileutil: …: %w", err)` 均可。级别：**P3**。

### P3-4 MkdirAll 的 ErrExist 分支不补 SyncDir；已存在目录不保证曾落盘

- 位置：`internal/fileutil/fs.go:59-62`。
- 现象：`os.Mkdir` 返回 ErrExist（并发创建竞态）视为成功后仍走 `SyncDir(parent)`——这条其实**有** fsync（顺序上 ErrExist 不 return，落到 :62），竞态路径没问题。真正的缺口是 :49-51「目录已存在 → 直接 return」：若该目录是崩溃前刚建、父目录项未落盘的，本次调用不会补 fsync。单 goroutine 约定 + 上层每次写文件都 fsync 的场景影响极小。探针 8 个并发 MkdirAll 同一路径无错。级别：**P3**（备注性质）。

### P3-5 Truncate 的 size==当前大小 早退不 fsync；TOCTOU 窗口

- 位置：`internal/fileutil/fs.go:78-80`（等大小直接 nil）、:67-81（Stat 与 OpenFile 之间文件可被并发替换/增长）。
- 评估：等大小早退语义上是 no-op，正确；「别人刚写入未 fsync 的数据恰好等长」这种依赖不存在于调用约定。TOCTOU 在单 goroutine 约定下不可触发。**当前全仓零调用**（`git grep fileutil.Truncate` 只有定义；wal 恢复用自己的 `f.Truncate`，即 T-1 P3-5 已记录的偏差）。作为死代码带隐患，建议接线或删除，随 ISSUE-8 一并处理。级别：**P3**。

## 查了哪些、为何认为没问题（无发现项）

| 检查点 | 结论 |
|---|---|
| Decoder off 越界 panic | 不会。`U64` 对 `buf[off:]`（off==len 时空切片）返回 ErrShort；`Bytes` 先 max 后 remaining 双检，off 恒 ≤ len；空 buf/耗尽后连续读 5 轮探针无 panic（`TestProbeDecoderBoundaries`） |
| U64 n<0（10×0xff+0x02 溢出）→ ErrCorrupt；n==0（0x80 截断）→ ErrShort | 探针证实 |
| U32 > MaxUint32 → ErrCorrupt；Bool 非 0/1 → ErrCorrupt | 探针证实 |
| Bytes 伪造 0xFFFFFFFF：先 ErrTooLarge 不分配；n==Remaining 恰好读完 Done()=nil | 探针证实 |
| max 负/0 → 默认 64MiB；小 max 生效；MaxInt 不溢出（`uint64(d.max)` 转换安全，max 恒正） | 探针证实 |
| ReadFrame `make([]byte, n)` 上限 | n>MaxFrameSize 或 >maxLen 先拒（frame.go:49-51），最大分配 64MiB 有界；maxLen=0 只受 MaxFrameSize 约束，语义与注释一致 |
| ScanFrame `int(n)` 溢出 | n ≤ 64MiB 恒 fits int32/int64，`end` 无溢出；32 位平台同样安全 |
| 帧头 len 不受 CRC 保护 | 篡改 len 到范围内 → crc 失配 ErrCorrupt（两个变体探针证实）。全零 8 字节头=合法空帧（crc32c(空)=0），这是格式固有性质；wal 已把「crc 对但 payload 解不开」按撕裂尾处理（T-4 修复），meta 的 Done() 拒空 payload，无实际误读路径 |
| ReadFrame 部分读 | 一次 1 字节的 slowReader 正常读回；任意字节截断（0..len-1 全扫）→ ErrShort；writeAll 短写无错 → io.ErrShortWrite；WriteFrame 超限 errors.Is(ErrTooLarge) 可判 |
| translateIOErr 只认 EOF/UnexpectedEOF | 自定义错误原样透传（errors.Is 保真）、`fmt.Errorf("%w", io.EOF)` 包装也能转 ErrShort——比只判等值更稳，合适 |
| fuzz | 真 target 存在：`FuzzDecoder`（覆盖 U64/U32/Bool/Bytes/String 全方法+Done+Remaining 不变量）、`FuzzScanFrame`（含 ScanFrame→ReadFrame 交叉验证）。各 `-fuzztime=15s`：10.8M / 10.7M execs，零 panic 零失败。ReadFrame 无独立 target 但被 FuzzScanFrame 间接覆盖 |
| Decoder.Bytes 别名误用 | 全仓 grep：`wal.go:1062` 与 `snapshot.go:177` 都 `append([]byte(nil), data...)` 拷贝后保存；其余 Bytes() 调用是 Encoder 侧即时消费。无误用 |
| Encoder.Bytes 复用失效 | 文档有声明；调用方（meta.go:40、wal frameBytes）都在下一次写前消费完，无跨 Reset 持有 |
| AtomicWriteStream 步骤顺序 | 与 docs §2.1 完全一致（tmp 同目录 → fn → Sync → Close → Rename → SyncDir）；fn 失败旧内容保留、无 tmp 残留（新文件/覆盖两种都验证）；Close 失败路径 defer 因 closed=true 跳过二次 Close、Remove 仍执行，正确 |
| Rename 覆盖原子性 | 同目录 rename 覆盖已存在文件在 APFS/Linux 均原子（探针验证行为；POSIX 保证） |
| SyncDir 错误组合 | Sync 错优先、Close 错仅在 Sync 成功时上报，两错都关 fd，无泄漏；windows 早退不影响本平台 |
| MkdirAll `.`/`/`/相对路径 | `parent == dir` 终止递归正确；相对路径逐级可用；权限错误透传（Exists 不把 EACCES 当不存在） |
| Truncate 收缩/负数/扩张/不存在 | 行为全部符合文档（探针）；对已打开 fd 的 ReadAt 立即可见截断（n=2, EOF） |
| 调用方影响面 | `wal` 用 ReadFrame/ScanFrame/WriteFrame/Encoder/Decoder + MkdirAll/SyncDir；`snapshot` 用 AtomicWriteStream/WriteFrame/Checksum + MkdirAll/SyncDir；`meta` 用 AtomicWrite/ScanFrame + MkdirAll。上述 P2 两项影响 meta/snapshot 的文件权限与错误语义，不影响 wal 数据路径 |

## 我跑了什么命令、结果如何

1. `git fetch origin && git reset --hard origin/main` → `3df5ad3`（契约授权）。
2. `gofmt -l .` 无输出；`go vet ./...` exit 0；`go test ./internal/codec ./internal/fileutil -race -count=1` 全 ok。
3. `rm -rf /tmp/t8 && cp -R <worktree> /tmp/t8`（去 .git）；探针 `internal/codec/probe_test.go`（4 个 TestProbe*）、`internal/fileutil/probe_test.go` + `probe2_test.go`（8 个 TestProbe*），`go test -run TestProbe -v -count=1` 全 PASS。关键输出：
   - `TestProbeSyncDirFailAfterRename`: `err=open …: permission denied target="new" files=[state]` → `CONFIRMED: error returned but target already holds NEW content`（P2-1）
   - `TestProbeAtomicPerms`: `perms after atomic replace of 0644 file: -rw-------`（P2-2）
   - `TestProbeFnPanicResidue`: `after fn panic: files=[state.tmp-1964616768]`（P3-1）
   - `TestProbeMkdirAllEdges`: `path is a regular file: err=<nil>`（P3-2）
   - `TestProbeAtomicFailurePaths`: `content="old" files=1 errIsBoom=true`；`PathError=true; has 'fileutil:' prefix=false`（P3-3）
   - `TestProbeFrameForgedLen`: `all-zero 8-byte header: n=8 err=<nil>`（格式固有性质，见上表）
4. fuzz：`go test ./internal/codec -run=XXX -fuzz=FuzzDecoder -fuzztime=15s` → PASS，10,817,166 execs；`-fuzz=FuzzScanFrame -fuzztime=15s` → PASS，10,681,336 execs。均零 panic。
5. `git grep` 调用方核对（wal/snapshot/meta 的 codec/fileutil 用法、Bytes 别名、fileutil.Truncate/TempFile 零调用）。
6. 清理：`rm -rf /tmp/t8`；被审仓库零改动（`git status` 干净，只新增本报告）。
7. 机械预检：`python3 …/jev.py precheck …/T-8` → 结果一行附回报。

局限：SyncDir-after-rename 断电窗口未做真实断电注入（用 chmod 强制 SyncDir 失败证明错误语义矛盾，断电回退是 POSIX rename+dir-fsync 的标准推论）；fuzz 各 15s 属抽查非穷尽。

