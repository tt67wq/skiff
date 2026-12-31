pass sha=6f76032

# T-4cR — 评审 T-4c（第 3 轮：resetTo 中间态跨段消解 + 删段失败一致性）

- 评审者：skiff-fx2
- 被审：`skiff-fx1` @ `6f76032`（红 `eaaf8ad`），基于 `2c7bb84`；diff 3 文件与契约一致（docs/L1.md +28、t4c_red_test.go +274、wal.go +62/-10）
- 本分支已对齐 `origin/main`（`bf66e09`）；被审代码在分离 worktree `/tmp/t4c-review`（6f76032）、`/tmp/t4cr-fx2-red`（eaaf8ad）
- 结论：**pass**。N1（ISSUE-27）、N2（ISSUE-28）、N3/N4（ISSUE-29）全部关闭；未发现 P0/P1。1 个 P3 备注。

## 逐条核对

### N1 / ISSUE-27 — 关闭

- 实现：`internal/wal/wal.go:294-310`——`rebuild` 遇 position 记录把 `l.segments[:si]` 全部 `records=nil, firstIndex=0, lastIndex=0, lastTerm=0`；段级二分（`findRecord` 的 `lastIndex >= index` 谓词）自然跳过清零段。
- 复跑上轮 G2 序列（Reset(100,5)+Append 101..130 → TruncateAfter(100) 崩在 k=0 → 重开 → 续写 term 6 → Sync → 再重开）：
  `Term(101..103)=(6,nil)`，`Read(101,103)` 返回 3 条 term=6、data=02xx 的新条目。上轮的 stale term-5 遮蔽消失（probe G2）。
- 低 index 变体（上轮 probe2 F：Reset(10,2) 覆盖 1..60，k=0）：重开 `Last=(10,2,true)`，续写 11..13 term 4 后 `Read(11,13)` 与 `Term(11)` 全部返回新条目（probe F）。上轮的「Read 空」消失。
- **清零副作用逐项排查**（契约点名）：
  - `CompactBefore` keep 循环：清零段 `lastIndex=0 < boundary` 被判删除——正确，它们只含被 marker 覆盖的记录；物理删除后 marker 段仍在，`Term(posIndex)` 重启后可答（probe X1：compact(150) 后重开 Term(100)=5、TruncateAfter(100) 成功；probe W2：broken 重开 + compact 后残留段被物理清掉，只剩活段）。
  - `TruncateAfter`：mid-state 上直接截断（不先 compact）——`findRecord` 跳过清零段，命中 marker 段里的新记录；重开后 Read/Term 全对（probe U4：truncate(140) 后 Term(120)=6）。
  - `Read`/`FirstIndex`：清零段不贡献 firstIndex（rebuild 的 entriesSeen 逻辑从 marker 后第一条记录起算）；跨清零段的 Read 正常（probe S1/T1/V1：compact+truncate+重开+续写+再重开，Read(30,65) 连续无洞无重）。
  - `Sync`/`Append` 选段：都取 `l.segments[len-1]`（marker 段是最新段），不碰清零段；清零段句柄仍开着但只读不写，Close 正常。
  - `Open` 收尾：`openSegment` 对清零前的原始文件照常扫描（清零发生在 rebuild，不影响磁盘），无新 panic/下溢路径。
  - **会不会抹掉不该抹的记录**：marker 只可能出现在（a）resetTo 的新段（编号最大，前面全是旧段——全部该抹）、（b）prependPosition 迁移后的首段头部（前面没有段）、（c）TruncateAfter(0) 的 (0,0) 标记（同 a）。不存在「marker 在非首段且前段含 > posIndex 的活记录」的合法构造——resetTo 语义就是丢弃全部旧日志。双 marker 崩溃链（probe U5：两次 resetTo 各崩在 k=0）：最后一个 marker 生效，Term(105)=7、旧 Term(100)=ErrCompacted、续写可读——正确。
  - 同段 marker+entries（prependPosition 形态）：清零只作用于**之前的段**，同段 marker 后的 entries 不受影响（红测试 trunc-to-pos 的 Term(100)=5 + Read(101,103) 同时断言，通过）。
- 一次疑似异常（probe S1 首跑 `Last=13`）为我探针自身的状态误读，用逐步打印复跑（T1/V1）与三次重复（U1）排除，实现无此问题。

### N2 / ISSUE-28 — 关闭

- 实现：`wal.go:924-936`——Remove 忽略 `os.ErrNotExist`（幂等）；其它错误置 `broken`；`o.f = nil` 防双关，`closeFiles`（wal.go:336-338）与 `Close`（wal.go:988-990）都跳过 nil 句柄。
- 验证（probe S4/S5/W2）：
  - 预删段 1 后 `Reset(100,5)` 成功（幂等），续写+重开可读。
  - 段 2 被非空目录占住 → Reset 报错且 broken；故障清除后 Close+重开 → `Last=(100,5,true)`、`FirstIndex=101`、`Term(100)=5`，续写 term 6 后 `Term(102)=6`——恢复状态恰为新 marker。
  - broken 期间 7 个方法（Append/Sync/Read/Term/TruncateAfter/CompactBefore/Reset）全部报错，`Close` 返回 nil。

### N3/N4 / ISSUE-29 — 关闭

- `FirstIndex()` broken 返回 0（wal.go:965-971）、`Last()` 返回 (0,0,false)（wal.go:973-980），注释写明「不可信、需重开」；`Close` 不查 broken（正确，必须可关）。实测（probe W2）：broken 时 FirstIndex=0、Last=(0,0,false)。
- `docs/L1.md` §3.4 Reset 段新增「中间态可安全续写」与实现一致（G2/F 实证）；「删段失败的处置」段与 broken 策略一致；§13 修复记录准确。

### 红签 — 有效

- `eaaf8ad`：两个红测试**全 FAIL 且子测试全 FAIL**（trunc-to-pos、reset-low-index、missing-segment-idempotent、delete-error-broken-then-reopen 四个子测试逐一 FAIL）。
- `6f76032`：两测试四子测试全 PASS。
- `git diff eaaf8ad..6f76032 -- internal/wal/` 仅 wal.go（+52/-10）；`2c7bb84..eaaf8ad` 仅新增 t4c_red_test.go。既有断言零改动。
- 红测试质量：崩溃镜像上**续写+再重开读**（正是上轮指出的覆盖缺口），断言到 term 和 data 字节；delete-failure 测试断言 broken 全方法 + 重开一致性。

### 回归 — 通过

- `6f76032`：`gofmt -l .` 无输出；`go vet ./...` exit 0；`go test ./... -race -count=1` 全 ok（wal 23.0s）。

## 备注（P3，不阻塞）

- **B1**：清零段的物理删除依赖下一次 CompactBefore/Reset；若上层长期不 compact，被 marker 覆盖的旧段文件会一直占盘（索引已跳过，无正确性问题）。docs 已如实写明「物理删除延后」，属已声明的取舍。可在未来给 Open 收尾加一个「顺手删掉被覆盖段」的优化，非必须。

## 我跑了什么命令、结果如何

- `git fetch origin && git reset --hard origin/main` → `bf66e09`；worktree `/tmp/t4c-review`（6f76032）、`/tmp/t4cr-fx2-red`（eaaf8ad）。
- `git diff 2c7bb84..6f76032 --stat` → 3 文件与契约一致；红绿之间仅 wal.go 改动。
- 在 `/tmp/t4c-review`：`gofmt -l .` 干净；`go vet ./...` exit 0；`go test ./... -race -count=1` 全 ok exit 0；两个 t4c 测试 `-v` 全 PASS（含 4 子测试）。
- 在 `/tmp/t4cr-fx2-red`：两个 t4c 测试全 FAIL（4 子测试逐一 FAIL）。
- 行为探针（仓库零改动；`/tmp/t4cr-fx2-repo` = 6f76032 副本，probe{,2..7}）：
  - probe：G2/F 复跑（新条目可读、Term 正确）、S1 副作用初查、S4 broken 全方法+重开、S5 幂等。
  - probe2/probe3：R1/R3/R5 新鲜状态 compact+truncate 对照组（排除清零段引入回归）、T1 逐步打印。
  - probe4：U1 三次重复（排除偶发）、U2 compact 后 marker 存活、U3 低 index compact、U4 不 compact 直接 truncate、U5 双 marker 崩溃链。
  - probe5：V1 精确复跑 S1（确认首跑异常为探针误读）。
  - probe6：W1 段号碰撞/连续性（Read(30,65) 连续 OK）、W2 broken 全方法矩阵+物理清理。
  - probe7：X1 compact 物理删清零段后 marker 仍可答、X4 TruncateAfter(0) on mid-state、X5 二次 resetTo 叠加。
- precheck：`python3 /Users/admin/.claude/skills/conductor/scripts/jev.py precheck /Users/admin/Project/Golang/skiff/.agents/tasks/T-4cR` → 结果附回报。
- 清理：`git worktree remove --force /tmp/t4c-review /tmp/t4cr-fx2-red`；`rm -rf /tmp/t4cr-fx2-repo`。

## 给 conductor 的备注

- ISSUE-27/28/29 可关闭。T-4 全链（ISSUE-17/2/18/20/25/26/27/28/29）至此全部闭环，L1 可进入合入流程。

