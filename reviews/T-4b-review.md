fail: resetTo 先写后删的中间态重开后，跨段重叠消解缺失——新 Sync 的条目被旧段 stale 条目静默遮蔽（P1，探针 G2 实证）

# T-4bR — 评审 T-4b（第二轮：先写后删 + 文档）

- 评审者：skiff-fx2
- 被审：`skiff-fx1` @ `2c7bb84`（红 `acb9586`），基于第一轮 `61f3400`；diff 3 文件与契约一致（docs/L1.md +48、t4b_red_test.go +383、wal.go +118/-46）
- 本分支已对齐 `origin/main`（`b43ce90`）；被审代码在分离 worktree `/tmp/t4b-review`（2c7bb84）、`/tmp/t4br-fx2-red`（acb9586）
- 结论：**fail**。F1（ISSUE-25）确认关闭；F2（ISSUE-20）的「不回到 fresh-empty」达成，但先写后删引入的**跨段中间态**没有被恢复逻辑正确处理（N1，P1）。另 1 个 P2、2 个 P3。

## 发现

### N1 — P1：resetTo 崩溃中间态重开后，重叠消解只在段内生效——旧段 stale 条目遮蔽新段已 Sync 条目，Term 答错

- 位置：`internal/wal/wal.go:260-262`（重叠消解仅作用于 `seg.records`，段内）；`wal.go:285-309`（`rebuild` 顺序遍历段，后段 marker 重置 lastIndex/firstIndex，但**前段 records 仍留在索引里**）；`wal.go:492-510`（`findRecord` 按段 `lastIndex >= index` 二分，命中**靠前的旧段**）。
- 现象（探针 G2，完整序列）：
  1. `Reset(100,5)` + Append 101..130（term 5，data 01xx，3 段）+ `Sync`。
  2. `TruncateAfter(100)` → `resetTo`：新 marker 段 000003 写入并 fsync 后崩溃，**旧段一个还没删**（k=0，写先序下合法崩溃点）。
  3. 重开：`Last=(100,5,true)`、`Term(100)=(5,nil)` ✓（红测试只断言到这里）。
  4. 上层按 Last=100 续写：`Append(101..103, term 6, data 02xx)` + `Sync` 成功。
  5. **`Term(101)=(5,nil)`——错，应为 6**。再重开后 `Read(101,103)` 返回 3 条 **term=5、data=0165/0166/0167 的旧条目**；刚 Sync 的 term-6 条目在段 3 里物理存在、crc 完好，但永远不会被读到。
- 根因：崩溃镜像里旧段 2 含 101..130，新段 3 含 marker(100)+新 101..103。`rebuild` 让 marker 把 `lastIndex` 重置为 100，但旧段 2 的 records 没被弹出；`findRecord(101)` 的段级二分 `segments[i].lastIndex >= 101` 先命中旧段 2（lastIndex=130），段内二分命中 stale 记录。第一轮实现的重叠消解（`openSegment` 内 `lastIndex >= ref.firstIndex` 弹栈）只处理**同段**的 append-then-cut；resetTo 的先写后删把重叠搬到了**跨段**，恢复逻辑没有对应的跨段消解。
- 为什么是 P1（不是 P0）：磁盘上新条目完好（无物理丢失），但**已 fsync 的写入对读不可见、Term 返回错误任期**——语义错。对 raft 的后果：follower 重放时把旧任期条目当新条目交给 L3，日志匹配/commit 裁决全部失真。且这正是契约第 2 条点名要推演的状态（「旧 entries 段 + 末尾 marker 段，marker.firstIndex 可能 < 前段 lastIndex，这个状态重开是否自洽」）——`Open` 成功、`Last`/`Term(posIndex)` 正确，但**续写后不自洽**。
- 红测试为什么没抓到：`TestResetToCrashKeepsMarker` 的 `checkLast` 只断言重开瞬间的 `Last()` 等于 pre-op 或 target，没有在崩溃镜像上**续写再读**。k=0..n 的 sweep 全部只查 Last。
- 复现：`/tmp/t4br-fx2-repo/probe4`（G2）。输出：
  `idx=101 term=5 data=0165 [NEW entries were term=6 data=02xx]`、`G2 reopen Term(101)=(5,<nil>) [want 6]`。
  同形 Reset 低 index 变体（probe2 F）：`Read(11,13) n=0 err=<nil>`——新条目直接被吞成空。
- 修法方向：`rebuild`（或 Open 收尾）做跨段消解——遇到 position 记录时，把**之前所有段**中 `lastIndex >= posIndex` 的记录弹出/整段丢弃（物理删除可延后）；或 resetTo 改为「新 marker 段写入后，先删旧段再对外可见」不够——崩溃窗口仍在，必须在恢复侧消解。段级二分也应跳过被 marker 覆盖的段。

### N2 — P2：resetTo 删旧段中途失败后，Log 内存/磁盘分裂且**重试同一 Reset 也失败**，只能重开

- 位置：`internal/wal/wal.go:905-912`（Remove 循环出错即 return，`l.segments` 未更新、内存索引未推进、未置 `broken`）。
- 现象（探针 H2/L）：`Reset(100,5)` 在删 seg2 时失败（模拟：路径被非空目录占住）。内存 `Last` 仍 (60,1,true)，磁盘 marker 段已持久化。此后：
  - `Append(61..63)` 在内存里成功并 Sync（写进 marker 段），重开后 `Last=63` 但 `FirstIndex=22`、`Term(100)=ErrNotFound`、`Read(1,100)=ErrCompacted`——内存认为日志是 1..63，磁盘认为是 marker(100)+杂散段，完全两本账。
  - 故障清除后**重试 `Reset(100,5)` 也失败**：`remove 000001.seg: no such file or directory`（第一次已删掉的段还在 `l.segments` 里）。自然重试路径死锁，唯一出路是 Close+重开。
- 为什么是 P2 不是 P1：触发前提是 Remove 失败（权限/外部占用），正常崩溃路径由 N1 覆盖；但 F6 的 `broken` 机制恰恰是为「磁盘变了内存跟不上」设计的，这里同类状态却没置 broken，也没让 Remove 容忍 `ErrNotExist`（重试幂等）。建议：Remove 循环忽略 not-exist；出错后置 broken（与 prependPosition 一致）；或把删段做成可重入。
- 复现：probe3 H2、probe5 L。

### N3 — P3：`broken` 检查漏了 `FirstIndex`/`Last`/`Close`

- 位置：`internal/wal/wal.go:939-950`。Append/Sync/Read/Term/TruncateAfter/CompactBefore/Reset 七处都查 `l.broken`；`FirstIndex()`/`Last()` 直接返回内存值，`Close()` 不查（Close 本身应始终可用，合理）。
- 为什么是问题：broken 的语义是「内存索引与磁盘不再对应」，此时 `Last()`/`FirstIndex()` 返回的正是**不可信的内存值**。上层错误处理里常见「操作失败→查 Last 决定回退」的模式会拿到误导答案。注释说「All public operations then fail」，与实现不符。签名无 error 返回的 accessor 至少该在文档里写明 broken 时返回值不可信，或返回零值。Close 不查是对的（必须能关）。
- 推理级发现（broken 触发路径本身是 rename 后 rebind 失败的罕见 I/O 错误，未构造注入）。

### N4 — P3：docs/L1.md §3.4 Reset 段「任何崩溃点重启 Last 要么 pre-op 要么 target」为真，但隐瞒了中间态的可用性限制

- 位置：`docs/L1.md` §3.4 Reset 段（新增文本）与 §12 第 2 条。
- 现象：「绝不回到 fresh-empty」确实达成（红测试 sweep 验证）；但文档没说「marker 段与旧段共存时，旧段条目在索引里仍可见/或遮蔽新写入」——N1 表明该中间态**不能安全续写**。文档把一个只能「重开即再 Reset/由上层重新对齐」的状态描述成了完全正常的崩溃恢复结果。
- 建议：随 N1 修复补一句「中间态重开后上层必须重新执行 Reset/快照对齐，不得直接续写」，或修复后删除该限制。§3.4 CompactBefore 段与 ISSUE-26 段删除窗口的新文本与实现一致（核对通过）。

## 核对清单（契约逐条）

| 要求 | 结论 |
|---|---|
| F1/ISSUE-25：先迁移后删段 | **关闭**。wal.go:767-776 先 `prependPosition(l.segments[keep],…)` 再删；ordering probe（堵 tmp 路径）旧段无损；crash sweep k=0..n 全过。我另构造「迁移 durable+零删除」镜像（probe5 K）：重开 Term(100)=5、续写+再压缩+重启+TruncateAfter(100) 全部正常——CompactBefore 的中间态**段内**消解够用（marker 在新首段头部，同段 records 偏移一致） |
| prependPosition 对 segments[keep] 操作、rebuild 移位 | 正确。keep 段在删段前就是未来首段；rename 后 offset shift + rebuild 一致（K 探针续写验证）；`l.segments[keep-1].lastIndex >= posIndex` 判定标记在待删段内，正确 |
| F2/ISSUE-20：resetTo 先写后删 | 「不回到 fresh-empty」**达成**（红测试 + 探针 C：header-only 新段崩溃 → pre-op 保留；D：部分删除 → Last=target）。**但中间态续写不自洽（N1，P1）** |
| 崩溃在「新段已写、旧段未删完」重开是否自洽 | Open 成功、Last/FirstIndex/Term(posIndex) 正确；**续写后 Read/Term 被旧段遮蔽（N1）**。非连续段号（删了前面几个）Open 正常（D：firstIndex 从 marker 恢复 121，正确） |
| F3/F5/ISSUE-26：文档 + 行为钉住 | 一致。第三红测试在 acb9586 上 PASS（行为钉住，如实声明，不算缺陷）；§3.3 `f.Truncate`+`f.Sync` 措辞已对齐（上轮 F5 关闭）；段删除窗口文本与实现一致 |
| F6：io.Copy + broken | io.Copy 流式（wal.go:823-825）✓；broken 七处检查 ✓；**漏 FirstIndex/Last（N3）**；Close 不查属合理 |
| 红签 | acb9586：前两个 FAIL（`blocked-migration: Term(100)=0,ErrCompacted`、`reset: operation succeeded despite the blocked marker segment`），第三个 PASS ✓ 与预期完全一致；2c7bb84 三个全 PASS |
| 既有断言未改弱 | `git diff acb9586..2c7bb84 -- internal/wal/` 仅 wal.go（+79/-39）；`61f3400..acb9586` 仅新增 t4b_red_test.go。零测试改动 ✓ |
| 不重审已通过部分 | T-4b 未触及 TruncateAfter 重写/段内重叠消解/findRecord 谓词（diff 确认），未重审 |
| 回归 | 2c7bb84：gofmt 干净、vet 通过、全量 -race 通过（见下） |

## 我跑了什么命令、结果如何

- `git fetch origin && git reset --hard origin/main` → `b43ce90`；worktree `/tmp/t4b-review`（2c7bb84）、`/tmp/t4br-fx2-red`（acb9586）。
- `git diff 61f3400..2c7bb84 --stat` → 3 文件，与契约一致；`git diff acb9586..2c7bb84 -- internal/wal/` → 仅 wal.go。
- 在 `/tmp/t4b-review`：`gofmt -l .` 无输出；`go vet ./...` exit 0；`go test ./... -race -count=1` 全 ok（wal 11.8s）exit 0；三个 t4b 测试 `-v` 全 PASS。
- 在 `/tmp/t4br-fx2-red`：三个 t4b 测试 → FAIL/FAIL/PASS（输出见核对清单）。
- 行为探针（仓库零改动；`/tmp/t4br-fx2-repo` = 2c7bb84 副本，probe{,2..5}）：
  - probe：A（Reset 遇不可删段——目录占位发生在 Open 前，Open 跳过该段，不构成缺陷）、C（header-only 新段崩溃 → pre-op）、D（部分删除+非连续段号 → Last=target、续写正常）。
  - probe2：E（k=1 中间态：Read 空但无 stale 遮蔽——旧段恰好不含新 index 区间）、F（Reset 低 index 变体 → Read 空）。
  - probe3：G（k=0 中间态初探）、H（Reset 失败后内存 Last=pre-op、磁盘=target）。
  - probe4：**G2 实证 N1**（stale term-5 条目遮蔽 Sync 的 term-6 条目）、H2 实证 N2 前半（失败后继续 Append → 两本账）。
  - probe5：K（CompactBefore 中间态续写全链路正常）、L 实证 N2 后半（重试 Reset 报 no such file）。
- precheck：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-4bR` → 结果附回报。
- 清理：`git worktree remove --force /tmp/t4b-review /tmp/t4br-fx2-red`；`rm -rf /tmp/t4br-fx2-repo`。

## 给 conductor 的备注

- N1 建议开新 issue：「resetTo 崩溃中间态跨段重叠未消解，stale 条目遮蔽新 Sync 写入」，P1。修复在恢复侧（rebuild/Open 跨段消解），并给红测试补「崩溃镜像上续写再读」断言。
- N2 可与 N1 同任务处理（resetTo 删除循环幂等 + broken 一致性）；N3/N4 顺手。
- ISSUE-25 可关闭；ISSUE-20 的「fresh-empty」症状已修但中间态语义未闭环，建议保持 open 或拆新 issue 跟踪 N1。

