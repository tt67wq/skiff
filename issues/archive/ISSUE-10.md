# ISSUE-10 — TestModel 不比对 Data 和 Type，变异测试证实整包漏检

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

`internal/wal/wal_test.go:656-660` 模型比对只查 `Index` 和 `Term`，`Data`、`Type` 从不比对；
`mkEntries` 全用 `EntryNormal` 和同一种数据格式（全仓测试里 `EntryConfigChange`/`EntryNoop` 零命中）。

T-3 变异测试：
- 把 `wal.go:802` 的 Data 拷贝改成截半 → `go test ./internal/wal -run TestModel` **通过（假绿）**，整包只被 `TestAppendRead` 的一条手工断言杀掉
- 把 `wal.go:801` 的 `Type` 改成 `Type+1` → `go test ./internal/wal` **整包通过（假绿）**

## 影响范围

`docs/L1.md` 说自写格式「靠 L1 的模型测试兜底」，但模型对 payload 损坏是盲的；
`Entry.Type` 是 L3 区分配置变更条目的依据，类型位翻转当前无人能抓。

## 处置

- [x] 模型比对加 `bytes.Equal(got[i].Data, want[i].Data)` 与 `Type` 相等
- [x] `mkEntries` 随机化 Type（三种）与 Data 长度（含 0 长度、二进制）


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
