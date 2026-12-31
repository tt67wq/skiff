# ISSUE-12 — 崩溃恢复测试只覆盖尾部撕裂，头/尾损坏矩阵有空格

- **状态**: closed
- **发现于**: T-3（`reviews/T-3-tests.md` @ `734e8ad`），被审 main @ `7c403c66`
- **发现时间**: 2026-12-31T10:40:00Z
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx3 / T-3
- **严重程度**: medium
- **blocker_kind**: real_defect
- **判据来源**: conductor 自行判断（T-3 报告已给出变异/探针证据）

## 现象

- `TestCorruptLastRecordIsTruncated` 只翻 crc（走 ReadFrame 失败 → 截断）。
  但若最后一段「帧 crc 完好而 payload 结构坏」（未知 recordType、count=0、index 不连续），
  `wal.go:224-227` **直接报错不截断**——最后一段也不能打开。此分支无用例固定。
- 头损坏矩阵：`TestBadHeaderFails` 只测坏 magic，`TestShortHeaderIsReset` 只测短文件；
  满长头 + 好 magic + 坏 version（`wal.go:161-165`）无用例；非最后段短头（`wal.go:169`）无用例。
- 「只有段头没有记录」的合法空段（§3.5 表第 2 行）无用例。

## 处置

- [x] 补用例：crc 完好但 payload 坏的尾帧（断言 Open 报错）；坏 version；header-only 尾段；非最后段短头


_closed by T-6（评审 T-6R pass @ skiff-fx1 `bf89a2c`、测试签核 T-6T pass @ skiff-fx2 `edafd26`，交付 `19a7316` 合入 main `3288955`）_
