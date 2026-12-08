# SSE 解析语义与规范对照

实现位于 `src/sse/parser.ts`，目标是与 WHATWG HTML 《Server-sent events》的
“Interpreting an event stream” 处理模型以及浏览器 `EventSource` 的可观察结果一致。
本文件记录逐条对应关系、我们在测试中钉死的边界，以及有意的工程化差异。

## 字节 → 行

1. 输入是字节流；行分隔符只可能是 `U+000D`（CR, `0x0D`）、`U+000A`（LF, `0x0A`）
   或二者连续的 CRLF。扫描器在字节层识别，不依赖解码后的字符串。
2. CR 总是立即结束当前行；若下一个字节是 LF，则该 LF 作为 CRLF 的配对部分被消费，
   不产生空行。配对判定是跨 `push()` 调用保持的状态（`crPending`），所以
   `...\r` 与 `\n...` 分两次到达与一次到达等价。
3. 流开头若有恰好一个 UTF-8 BOM（`EF BB BF`，即 U+FEFF），在第一行解析前剥离；
   BOM 出现在其他位置时只是普通内容字节（可能使首字段名不匹配任何已知字段）。
4. UTF-8 解码发生在**完整行/完整 data 块**上（`TextDecoder('utf-8')`，
   非 fatal），因此跨 chunk 切开的多字节序列先在累加器里拼齐再解码。

## 行 → 字段

对每个完整行：

- 空行（剥离 BOM 后长度为 0）→ 结束当前事件块，执行派发逻辑。
- 首字节为 `:`（`0x3A`）→ 注释/保活，忽略整行。
- 否则找第一个 `:`：
  - 无冒号：字段名 = 整行，字段值 = 空字符串（例如裸 `data` 等价于 `data:`）。
  - 有冒号：字段名 = 冒号前字节；字段值 = 冒号后字节；若值的第一个字节是
    单个 U+0020（空格），剥掉**恰好一个**。`data:  x` 的值是 ` x`。
- 字段名按 ASCII 字节精确匹配（大小写敏感、不 trim）：
  - `data`：把值字节追加到事件 data 块，并追加一个 `0x0A` 作为多行连接符。
  - `event`：UTF-8 解码值，记录事件类型；块内未出现或值为空时，派发类型为
    `"message"`（与 EventSource 一致，已用内置 EventSource 验证）。
  - `id`：值中若含 NUL（`0x00`）则整字段忽略（持久 id 缓冲不变）；否则更新
    持久的 last-event-id 缓冲。
  - `retry`：值非空且全部为 ASCII 数字（`0x30–0x39`）时按十进制整数解析为
    重连毫秒；否则忽略该字段（保留旧值）。`retry: 007` → 7；`retry: -5`、
    `retry: 12a`、`retry:  1500`（剥一个空格后仍以空格开头）均忽略。
  - 其他字段名（含 `data `、`x-unknown` 等）→ 忽略。

## 派发

空行时：

- 若块处于超大丢弃态：不派发，且把持久 id 缓冲回滚到块开始前的值（丢弃的块
  不得影响后续事件游标）。
- 若没有任何 `data` 字段：不产生事件（规范的 “data buffer 为空字符串则不派发”）。
- 否则解码 data 块（每行值 + 连接 LF），去掉末尾那一个连接 LF，得到 `data`
  字符串；事件对象携带：
  - `type`（默认 `message`）；
  - `data`（多行 `data` 以 `\n` 连接后的结果）；
  - `lastEventId`（派发时刻的持久 id 缓冲，等价于 `MessageEvent.lastEventId`）；
  - `id` / `hasId`（**本块自己**的 id 字段，供规范序列化与网关游标使用）；
  - `retryMs`（本块有效 retry，否则 null）；
  - `wireBytes`（该块链路上的原始字节数，用于 1MiB 策略与诊断）。

## 流结束 / 断线

`finish()` 在所有 `push()` 之后调用：

- 若最后停在空行边界（或流为空）→ 返回 `null`。
- 否则返回 `IncompleteStream`：尾部未终止行字节数、未闭合块字节数、
  `hasData`（已完整 data 行或尾部未终止行形似 `data` 字段）。
- 未闭合块**永远不会**作为事件返回；会话层据此给出明确的未完成提示。

## 与浏览器 EventSource 的差异/边界

- 我们不实现 EventSource 的自动重连、`readyState`、`onerror` 重连退避与
  `Last-Event-ID` 请求头自动发送；这些是传输/客户端职责。网关 HTTP 层
  （`src/gateway/server.ts`）负责透传客户端的 `Last-Event-ID`。
- 1 MiB 单事件上限是网关的工程策略（任务数字目标 2），WHATWG 规范没有此限制；
  超限块被诊断并丢弃，而参考解析器/EventSource 对拍时以 `maxEventBytes`
  关闭上限来验证纯帧语义。
- 转发序列化（`src/sse/serialize.ts`）是**规范化**输出：统一 LF、
  `field: value` 单空格、默认 `message` 类型省略 `event:` 行、多行 data
  拆成多行。它是解析事件的纯函数，回灌解析器/EventSource 后三元组不变。
- 预言机使用 Node 24 内置 EventSource（undici）。它是规范的成熟实现但不是
  真实浏览器；浏览器矩阵未覆盖项在 `records/COMPARISON-RECORD.md` 声明。
