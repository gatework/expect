# ADR 0002　应用负责录像

2026-12-25　已接受。取代 [ADR 0001](0001-expect-rewrite.md) 的默认录像、存储与配置决策。

## 原因

流引擎能识别输入、待发送文本和脱敏边界。只有应用知道是否需要留存、写入何处、何时过期，以及存储失败是否应中止交互。由会话创建目录、解析环境变量和清理历史文件会让打开连接影响用户文件，也使每个测试都需要显式关闭录像。

## 决策

`expect` 不读取录像配置，不创建、修改或清理录像目录。应用自行管理已有文件。`Observer` 提供元数据。可选的 `Tap` 按交互顺序接收脱敏后的字节，`Session.Close` 刷新尾部。应用在 `Close` 返回后释放接收器。`Tap.Sent` 是请求发送的文本，实际写入量由写入结果给出。

## 迁移

| 旧用法 | 迁移方式 |
|---|---|
| 默认录像、`EXPECT_RECORD*`、`record.Config` | 应用显式配置并提供实现。未注入时没有录像。 |
| `WithoutRecording()`、`record.Disabled()` | 删除这些参数。 |
| `WithRecorder`、`Session.Transcript` | 使用 `WithTap`。位置、标识、格式和资源由调用方管理。在首包前用 `WithRedaction` 注册凭据。 |
| `WithWindow` | 通过 `spawn.WithSize` 设置初始终端尺寸。运行中使用 `Session.Resize`。应用自行保存尺寸信息。 |
| `record.ReadCast`、`expecttest.Replay` | 应用解析自己持有的样本。单元测试可将数据转成 `expecttest.Pipe` 的 `Say`、`HearMasked` 和 `Pause`。 |

`net-connector` 通过 `terminal.Recorder` 工厂为每个会话创建应用的实现，负责在会话刷新后关闭一次。上层可以通过 `connector.Options.Recorder` 或 `bootstrap.WithRecorder` 显式传入。升级时先验证旧配置依赖，防止原本依赖默认录像的应用漏记。
