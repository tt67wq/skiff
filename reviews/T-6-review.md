pass sha=19a7316

# T-6R — 评审 T-6（补测试 + 文档）

- 评审人：skiff-fx1
- 被审：`t6-delivery` tip `19a7316`（`feb99a8` 测试 + `19a7316` 文档），diff 按契约用 `e2fec4a..19a7316`（5 文件 +688/-37，与任务包一致）
- 本分支已对齐 origin/main `0568b2a`（我的 T-8 评审已合入 `169c7cd`，无未合入交付）；被审代码在 `/tmp/t6-review`（detached worktree）查看/运行
- 结论：**pass**。无 P0/P1/P2。2 个 P3 建议。测试真钉住行为（3 个变异全部被杀）、文档与实现逐条相符。

## 必须核对项逐条结论

### 1. TestModel 加强真实有效 ✓（变异实证）

diff 核对：比对加 `Type` 相等 + `bytes.Equal(Data)`（wal_test.go:817-819）；错误比对改 `checkErr`（`errors.Is` 精确判等，nil 也要精确，:723-737）；操作集扩为 10 分支：Append/TruncateAfter（含 below-frontier 期望 ErrCompacted、posIndex 特判、越界 no-op）/CompactBefore（含 boundary>last 钳制、==last、no-op）/Read（含 from>to）/Term（5 种选点：越界、posIndex、first-1、last、区间内）/Reset（超前或低位）/Sync。模型镜像 posIndex/posTerm/hasPosMarker 与 reset 语义（含 (0,0) 不立 marker）、read 跳过 marker index、truncateAfter 先 Term 后 reset 的实现顺序。`mkEntries` 确定性变化 3 种 Type × 3 种 Data 形态（空/二进制含 0 与 0xff/文本）。DoD 形状（20 种子×300 步、每 37 步重开）与文档新措辞一致。

**变异表**（每个变异独立 `cp -R` 副本改 wal.go，跑 `go test ./internal/wal -run TestModel -count=1`）：

| # | 变异 | 结果 | 击杀证据 |
|---|---|---|---|
| ① | `encodeEntries` 写入 `ent.Data[:len/2]`（Data 截半） | **被杀** | `step 96 entry 1 = {…Data:[4 35]}, want {…Data:[4 35 66 97 128]}` |
| ② | `decodeRecord` 读回 `EntryType(et+1)` | **被杀** | `step 3 entry 0 = {…Type:3…}, want {…Type:2…}` |
| ③ | `CompactBefore` 钳制改 `lastIndex-1`（错一位） | **被杀** | `step 234 Term(254): err = <nil>, want storage: entry compacted`；另一种子 `step 204 Read(1,1): unexpected error … compacted` |

三个变异在 T-3 时代的旧 TestModel 下 ①② 均假绿（不比 Data/Type）、③ 无钳制操作根本不会被触发；加强后全部被杀。

### 2. TestCrashRecoveryMatrix 断言严格、无同义反复 ✓

5 个子用例逐个核对（t6_boundaries_test.go:28-165），全部先构造真实损坏字节再断言**具体行为**：

| 子用例 | 断言 | 与实现对照 |
|---|---|---|
| crc-valid-bad-payload-tail-truncated | Last=10、Read 全量 10 条、`segments[0].size` 回到损坏前 goodSize、cut 后可继续 Append | wal.go openSegment 的 decode 失败按尾撕裂截断（T-4 修订）✓；goodSize 断言排除「没截但恰好读对」的假绿 |
| crc-valid-bad-payload-middle-fails | 非尾段追加坏 payload 帧 → Open 必须报错 | 非尾段 decode 失败 return err ✓ |
| bad-version-fails | 满长头+好 magic+version+7 → 错误且含 "unsupported format version" | wal.go:163 ✓（错误消息断言而非只判非 nil） |
| header-only-trailing-segment | 追加 header-only 000009.seg → Last=100、全量可读、新 Append 落入空段且可读 | §3.5 合法空段 ✓ |
| short-header-non-last-fails | 首段截成 "SKIF" → Open 报错 | 短头重置只豁免末段 ✓ |

坏 payload 用 `e.U64(99)`（未知 recordType）构造，crc 由 frameBytes 正确计算——真「crc 对但解不开」，不是随手翻字节撞 crc。无 T-9 式「err!=nil 就算过」的空断言。

### 3. TestFdNoLeakOnFailedOpen 不假绿，但覆盖面有缺口（P3-1）

- `/dev/fd` 计数在 macOS 可用（本机实测 before=6）；linux 也有。不可用时 Skip 而非假 PASS。
- 循环 300 次每次都断言 `err != nil`——真失败，不是空转。
- **灵敏度实证**：探针故意泄漏 50 个 fd，计数 6→56，`after > before+5` 判定触发——计数方式真能抓泄漏。
- 缺口见 P3-1：损坏的是**首段**，Open 在第一个 openSegment 就失败，`l.segments` 为空，`closeFiles()` 实际没被 exercising。

### 4. TestCompactBeforeBoundaryBeyondLast 真钉住 clamp ✓（附注意事项）

FirstIndex==100（钳到 last）、Read(99,100)=ErrCompacted、Read(100,100) 返回该条、Term(100)=1、重开后 Last=100 且可续写——把当前钳制语义完整钉死（t6_boundaries_test.go:263-296）。**注明**：ISSUE-21（钳制 vs 文档 max(firstIndex,boundary) 语义）尚未拍板；此测试与 TestModel 的钳制分支、memstore 的 t5 钳制用例都把现行行为当契约，将来若改语义必须同步改这三处测试——这是钉住测试的本意，不是缺陷，但 conductor 决策 ISSUE-21 时应知道改动成本已上升。

### 5. TestOversizedEntryRoundTrip / TestMetaLoadTrailingGarbage 断言够 ✓

- Oversized：5000B 单条进 200B 段 → Append 成功、段文件 >200（软上限豁免实证）、Term/Type/Data 逐字段 `bytes.Equal` 读回、重开再读、后续正常 Append 可用。断言充分。
- TrailingGarbage：合法帧+2 字节尾垃圾 → ok=false 且 `errors.Is(err, storage.ErrCorrupt)`（钉住 meta.go:59 `n != len(buf)` 分支，正是 T-3 指出的未测分支）。`TestLoadCorrupt` 同时升级为查错误种类（codec.ErrCorrupt 或 storage.ErrCorrupt，覆盖两条路径）。

### 6. docs/L1.md 改动逐条与实现对照 ✓

| 文档改动 | 实现核对 |
|---|---|
| §2/§4 List「有效快照…坏文件跳过」「Open 经 List 回落旧快照」 | snapshot.go:88-112 skip + Open 经 List ✓（T-1 P2-5/T-3 早已实证；本次把文档改对而非把话说满，且注明 ISSUE-8 出处） |
| §2 调用方义务补「重启后 FirstIndex 可能回退」 | wal rebuild 从物理首段恢复 ✓（docs §3.4 原文一致） |
| §3.5 新增 4 行（坏 version / crc 好 payload 坏 / 非尾段短头 / 单条超段） | 全部与 wal.go 当前行为一致，且每行都有对应测试（矩阵 3 个 + TestShortHeaderIsReset + TestOversizedEntryRoundTrip）✓ |
| §8 DoD「1000 轮」改「20 种子×300 步」并注明以实现为准 | runModel 实际形状 ✓；10 万条用例行指向 TestLargeLogReopen（实测存在且过，-short 可跳过）✓ |
| §10 基准表：初版数字保留存档、新表注明条件（go1.27.0 darwin/arm64、-benchtime=300x -count=1、payload 预生成、b.TempDir()）、加 no-sync 对照 | bench_test.go 实现与描述一致 ✓。我在本机同参数复测：Sync ~6.4ms vs NoSync ~162µs（比值 ~40×，负载下绝对值偏高）；文档已明写「绝对值随机器/负载波动，只比较同机同轮相对值」，~150× 是其同机测得，不构成说错。「fsync 主导」结论在两个环境下都成立 |
| §10 覆盖率更新 wal 82.8% / meta 79.4% | 本机 `go test -cover` 实测 **82.8% / 79.4%，逐字吻合** ✓ |
| §14 修复记录（含变异证据声明） | ①② 变异我独立复做均被杀 ✓；模型对齐说明（Term-before-reset、Read 跳过 marker index）与模型代码一致 ✓ |

### 7. 既有断言未改弱 ✓

`git diff e2fec4a..19a7316 -- internal/wal/wal_test.go` 的全部删除行逐条核对：旧 Data 字符串断言→换成 Type+bytes.Equal（更强）；旧 truncateAfter 模型→加错误语义（更强）；旧「err 有无一致」→checkErr 精确 errors.Is（更强）；旧操作集分支→扩展（超集）。`mkEntries` 数据形态变化配套更新了 TestAppendRead 的期望（同强度），其余测试不依赖字面 data。meta 的 TestLoadCorrupt 加错误种类断言（更强）。无任何删除/放宽。

### 8. 回归 ✓（/tmp/t6-review，基于 e2fec4a，无 T-5 改动，按自身包范围）

`gofmt -l .` 无输出；`go vet ./...` exit 0；`go test ./... -race -count=1` 全 ok（wal 16.8s）。

### 9. 提交噪声 ✓

两条 commit message 干净规范；diff 全文 grep `[[`/`]]` 零命中。

## 发现（非阻塞）

### P3-1 TestFdNoLeakOnFailedOpen 没打到 closeFiles 的多 fd 路径

- 位置：`internal/wal/t6_boundaries_test.go:229-237`（损坏 `000001.seg`）。
- 现象：Open 按序开段，首段即坏 → openSegment 自己关 fd 后返回，`l.segments` 为空，`Open` 里的 `l.closeFiles()`（wal.go:131）遍历空表——**真正需要防泄漏的「已开 N 个段后第 N+1 个失败」路径没被执行**。当前测试钉住的是 openSegment 单 fd 错误路径（也有价值），但若将来 closeFiles 被改坏，此测试不报警。
- 修法：改损坏一个**中间非尾段**（如 3+ 段时坏第 2 段），Open 失败前已持有 ≥1 个句柄，才真正压到 closeFiles。
- 级别：**P3**（测试覆盖面建议；现有测试本身不假绿——灵敏度已实证）。

### P3-2 钳制语义被三处测试钉死，ISSUE-21 决策成本上升（备忘性质）

- 位置：`t6_boundaries_test.go:263`、`wal_test.go` TestModel compact 钳制分支、（main 上）memstore `t5_coverage_test.go` compact-noop-and-clamp。
- 说明：不是缺陷——钉住现状正是 T-6 的任务。但 ISSUE-21 若最终判「按文档 max(firstIndex,boundary)」，上述三处 + 模型 + docs §3.4 需一起改；建议 conductor 在 ISSUE-21 里记一句「clamp 已被测试钉住」。级别：**P3**（备忘）。

## 我跑了什么命令、结果如何

1. `git fetch origin && git reset --hard origin/main` → `0568b2a`；确认自己的 T-8 交付已合入（`169c7cd`）。
2. `git worktree add --detach /tmp/t6-review 19a7316`；`git diff e2fec4a..19a7316 --stat` → 5 文件 +688/-37。
3. 回归：`gofmt -l .` 干净、`go vet ./...` 通过、`go test ./... -race -count=1` 全 ok。
4. 变异：3 个 `cp -R` 副本各改一处 wal.go，`go test ./internal/wal -run TestModel -count=1` 全 FAIL（击杀证据见变异表）；副本已删。
5. 新测试单跑 `-v`：TestCrashRecoveryMatrix 5 子用例 + Oversized + FdNoLeak + CompactBeyondLast + LargeLogReopen 全 PASS。
6. fd 灵敏度探针（写入 worktree 后跑完即删）：故意泄漏 50 fd，计数 6→56，判定触发。
7. 覆盖率：`go test ./internal/wal ./internal/meta -cover` → 82.8% / 79.4%（与文档逐字一致）。
8. 基准：`-bench 'BenchmarkAppend' -benchtime=300x -count=1` → Sync 6.4ms/6.5ms，NoSync 162µs/170µs（本机负载下；fsync 主导结论成立）。
9. `git log` 与 diff 噪声抽查：零命中。
10. 清理：`git worktree remove --force /tmp/t6-review`；`rm -rf /tmp/t6-mut{1,2,3} /tmp/mut.py`。
11. 机械预检：`python3 …/jev.py precheck …/T-6R` → 结果一行附回报。

