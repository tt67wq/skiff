# ISSUE-36 — L0 codec 测试缺口（1<<63 边界缺测、Bytes n==max 边界缺测且变异存活、位翻转未分错误类型、无分配断言、Exists 权限错误）

- **状态**: closed
- **发现于**: T-9 L0 契约/测试评审
- **来源**: 评审
- **关联 worker / 任务**: skiff-fx2 / T-9
- **严重程度**: low
- **blocker_kind**: test_gap

## 明细

- §1.7 要求 U64 边界含 `1<<63`：`TestEncoderDecoderRoundTrip` 缺该值；且是固定序列非随机（文档写「随机值序列」）。
- 变异：`Decoder.Bytes` 的 `n > max` → `n >= max` **存活** → n == max 边界无测试（文档语义：> max 拒绝、== max 接受）。
- 位翻转测试只断言 `err != nil`，未按区域断言 ErrTooLarge / ErrCorrupt；「不分配内存」无任何断言（可加 `AllocsPerRun`）。
- `Exists` 权限错误分支无测试（§2.6 明确列出）。
- `WriteFrame` 写错/短写、`translateIOErr` 非 EOF 透传、`NewDecoderWithMax` 默认回退分支均无测试。


_closed by T-10（评审 T-10R pass @ skiff-fx1 `fa63947`、测试签核 T-10T pass @ skiff-fx2 `c1cb0ed`，交付 `b6e0f32` 合入 main `8a0e888`）；遗留 P3 见 ISSUE-41/42_
