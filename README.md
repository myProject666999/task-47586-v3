# inference-gateway-sse

推理网关流式对话接口的**零第三方依赖**重写：一个 Node.js + TypeScript 的
SSE（Server-Sent Events）字节流解析与转发管线。针对上周五集群切换演练暴露的
四类事故（首段文字缺失、事件错位、`[DONE]` 结束事件触发两次、断线重连重复生成），
本仓库提供可逐字节对拍验证的确定性实现与完整测试/对拍记录。

- 运行时依赖：**无**（只用 Node 内置模块与全局 `TextDecoder`/`fetch`）。
- 工具链：Node.js ≥ 22.6（开发与验收环境为 **Node v24.19.0**，原生运行 `.ts`，无需编译、无需 `npm install`）。
- 测试框架：`node:test` + `node:assert`（内置）。

## 快速开始

```bash
# 不需要 npm install（没有依赖）
npm test                 # 全部单元/对拍/端到端测试（约 30~60s，含 EventSource 子进程对拍）
npm run fuzz             # 500+ 语料 × 多种随机切分的大规模对拍，写 records/fuzz-report.json
taskset -c 0 npm run bench   # 性能基准，写 records/bench.json（建议绑单核）
npm run memory           # 1 万会话交错喂入内存/串扰测试，写 records/memory.json
npm run rss              # 50GB 连续喂入 RSS 测试，写 records/rss-50gb.json
# 快速冒烟 RSS：RSS_GB=1 npm run rss
npm run records          # 依次跑 fuzz / bench / memory 并汇总 records/REPORT.md
```

直接运行网关服务（需要一个上游 SSE 地址）：

```bash
UPSTREAM_URL=http://127.0.0.1:9000/v1/chat/completions PORT=8080 \
  node src/gateway/server.ts
# 浏览器/SDK 访问 http://127.0.0.1:8080/...；重连时浏览器自带的
# Last-Event-ID 头会被透传给上游。
```

## 目录结构

```
src/
  sse/
    types.ts        # 公共类型与默认 1MiB 事件上限
    byte-builder.ts # 可增长字节累加器（逐字节喂入 O(1) 均摊、无逐字节分配）
    parser.ts       # SseParser：字节级确定性状态机 + parseSseBytes 一次性入口
    serialize.ts    # encodeSseEvent：确定性规范 SSE 帧编码（转发字节）
  chat/
    protocol.ts     # 聊天 JSON 增量文本提取、usage 归一化与累计
    session.ts      # ChatStreamSession：解析→规范转发→聊天事件/用量/游标/DONE 闸门
  gateway/
    server.ts       # node:http 网关服务（fetch 上游、背压、断连、Last-Event-ID、中断提示）
  index.ts          # 公共 API 出口
test/
  helpers/
    rng.ts              # 确定性 PRNG 与 5 种切分策略（byte/tiny/mixed/big/random-cuts）
    corpus.ts           # EOL 全组合矩阵 + 手写对抗用例 + 仿真聊天流 + 随机对抗流
    reference.ts        # 独立的一次性字符串式 SSE 参考解析器（第二预言机）
    es-oracle-worker.ts # 子进程：用 Node 内置 EventSource 经 loopback HTTP 解析字节
    es-oracle.ts        # EventSource 预言机批处理客户端
  parser.test.ts      # 解析器 9 组测试
  chat.test.ts        # 会话/事故回归 7 组测试
  differential.test.ts# 参考解析器 + 内置 EventSource 双对拍 2 组
  server.test.ts      # HTTP 网关端到端 2 组（中断/重连/502）
  fuzz.ts             # 大规模随机对拍（产出 records/fuzz-report.json）
  bench.ts            # 吞吐 + 逐字节 p99（records/bench.json）
  memory-sessions.ts  # 1 万会话内存与隔离（records/memory.json）
  rss-50gb.ts         # 50GB RSS 稳定性（records/rss-50gb.json）
  make-report.ts      # 汇总 records/REPORT.md
records/              # 对拍记录、基准 JSON、汇总报告、EOL 覆盖说明
docs/
  SSE-SEMANTICS.md    # 实现与 WHATWG SSE 规范的逐条对应与边界决策
```

## 核心设计

### 1. 字节级状态机，切分无关

`SseParser.push(chunk)` 是一个确定性字节自动机，跨调用状态只有：

- `crPending`：上一字节是 `CR` 且已结束一行；若下一字节是 `LF` 则作为 CRLF 的配对半字节吞掉
  （专门处理 `CR` 落在一个 chunk 末尾、`LF` 落在下一个 chunk 开头的经典 bug）；
- 当前行字节累加器与 `lineCount`（即使在超大块丢弃模式下也计数，用于正确识别空行）；
- 当前事件块的 data 字节块、event/id/retry 字段状态；
- 持久的 `lastEventId` 缓冲。

因此同一份字节无论按 1 字节、1~6 字节、随机边界、1MiB 大块还是整段一次喂入，
交出的事件序列、诊断、未完成判定完全一致（测试中以 JSON 深比较强制）。

行边界只认 ASCII `0x0A`/`0x0D`/CRLF，字段名/冒号/空格/NUL 都按字节比较；
UTF-8 只在**完整行/完整 data 块**上用 `TextDecoder` 解码，绝不对单个 chunk 解码，
所以被切开的多字节字符（含 emoji）由累加器拼回后再解码。

### 2. 规范语义与 EventSource 对齐

实现遵循 WHATWG HTML 的 “Interpreting an event stream”，并已用 Node 24 内置
`EventSource`（undici，规范实现；通过 loopback HTTP 喂同一份字节）做三元组
（`type` / `data` / `lastEventId`）逐案对拍，全部一致。已钉死的边界包括：

- 开头至多一个 UTF-8 BOM（`EF BB BF`），仅在流首剥离；
- `\n`、`\r`、`\r\n` 及**混用**；CR 立即结束当前行，其后 LF 配对消费；
- 空行派发；无 data 字段的块不产生事件；
- 多行 `data` 以 `\n` 拼接（等价于每行追加值+LF、派发时去掉末尾 join）；
- 冒号后只剥**一个** U+0020：`data:  x` → 值为 ` x`；
- `data : x`（冒号前有空格）字段名是 `data `，按未知字段忽略 → 无事件；
- 无冒号的 `data` 行视为空值 data 字段；
- `event:` 空值解析为默认类型 `message`；
- `id` 值含 NUL 整行忽略（持久 id 缓冲不变）；`lastEventId` 跨事件持久；
- `retry` 仅当值为**纯 ASCII 数字且非空**时生效；`12a`、`-5`、`007`（→7）、
  两个空格导致的 ` 1500` 均按规范处理；
- 冒号开头为注释（保活），未知字段忽略。

详见 [`docs/SSE-SEMANTICS.md`](./docs/SSE-SEMANTICS.md) 与
[`records/COMPARISON-RECORD.md`](./records/COMPARISON-RECORD.md)（含**未测组合**声明）。

### 3. 四个事故的对应保证

| 事故 | 根因类别 | 本实现的保证 | 回归测试 |
|---|---|---|---|
| 首段文字缺失 | 跨 chunk 行/UTF-8 拼接错误、事件被缓存 | 行/块累加器跨调用拼字节；事件在终止空行所在的**同一次 `push()`** 内同步交出 | `parser.test.ts` 同步派发测试、`chat.test.ts` 多语言 delta 元数据比对、EOL 矩阵 |
| 事件错位 | CR/LF/CRLF 与跨块配对状态错误 | 显式 `crPending` 状态机；747 个 EOL 选择全组合（5 个骨架、每个终止槽三选一）× 多种切分对拍 | `parser.test.ts` EOL 矩阵、`differential.test.ts` EventSource 对拍 |
| 结束事件触发两次 | DONE 闸门缺失/重复 | 会话内 `doneFlag` 闩锁：首个 `[DONE]` 只产生一个 `done` 事件和一帧转发；其后**所有**事件（含重复 DONE、同 chunk 后续帧）丢弃 | `chat.test.ts` duplicate-DONE、`server.test.ts` 完整流 |
| 断线重连重复生成 | 游标被半条事件的 id 提前推进 | `lastEventId` 只在完整派发的事件上更新；`finish()` 对尾部半块返回 `STREAM_INCOMPLETE` 且不派发；HTTP 层透传 `Last-Event-ID`，mock 上游按游标只重放后续 | `chat.test.ts` 半块 id=4 不推进游标、`server.test.ts` 断连→带 `Last-Event-ID: 3` 重连只收 4..6 |

### 4. 数字目标的实现手段与实测

- **同调用交出**：事件在扫描到终止行结束符时同步 push 到返回数组/回调，无定时器、无跨调用队列。
- **1 MiB 上限**：按事件块链路原始字节计数（含字段行与结束符），严格超过 `1048576`
  即发一次 `EVENT_TOO_LARGE` 诊断并进入 discard 模式；discard 期间仍跟踪行边界直到
  **真正的**终止空行，整块丢弃且回滚该块可能更新的持久 id，后续事件不受影响。
  恰好 1 MiB 的块接受（有边界测试）。
- **吞吐/延迟**：热循环是单遍字节扫描 + 运行时内联的紧凑分支；行内容用
  `ByteBuilder` 倍增缓冲，大块内容只在成行时一次拷贝；逐字节喂入无逐字节分配。
  实测见 `records/bench.json`（绑核运行）。
- **内存**：每会话只有解析器、两个小累加器（行/ data 块，超大后释放 backing）、
  用量累加器与少量标量；不缓存事件序列、不缓存转发字节（`push` 结果按调用返回）。
  1 万会话交错测试见 `records/memory.json`；50 GB 长流 RSS 见 `records/rss-50gb.json`。
- **断线语义**：`finish()` 返回 `IncompleteStream { code:'STREAM_INCOMPLETE',
  tailLineBytes, blockBytes, hasData }`，半条事件绝不进入事件序列；HTTP 服务据此
  向客户端补一帧 `event: gateway-error`（稳定码 `UPSTREAM_STREAM_INCOMPLETE`）后结束响应。

### 5. 转发字节

`ChatStreamSession.push()` 返回的 `bytes` 是由已解析事件经 `encodeSseEvent`
生成的**规范 SSE 帧**（LF 行结束、`field: value` 单空格、多行 data 按 `\n` 拆回），
它是事件的纯函数，因此任意切分下逐字节相同；把这些字节再喂给解析器/EventSource，
得到的 `(type,data,lastEventId)` 与直接解析上游原始字节一致（测试强制）。
若部署上需要**原始字节透传**（不经规范化），`SseParser` 本身只做解析、不改动输入，
网关可直接 pipe 原始 chunk；本仓库的 HTTP 服务默认走规范转发，以便下游
EventSource/SDK 获得统一帧格式。

## 测试与对拍记录

`npm test`（`node --test test/*.test.ts`，共 22 个用例，全部通过）包含：
- `test/parser.test.ts`：9 组（规范边界、同步派发、747 个 EOL 全组合 × 参考解析器 × 切分策略、超大块丢弃与尾部泄漏回归、1MiB 边界、规范帧回环、40 个随机对抗种子）；
- `test/chat.test.ts`：7 组（仿真聊天元数据精确比对、5 种切分会话输出逐字节一致、DONE 一次与后置丢弃、重连游标、用量累计、非法 JSON、全部手写语料）；
- `test/differential.test.ts`：2 组（约 130 语料的参考解析器 + EventSource 双预言机）；
- `test/event-semantics.test.ts`：2 组（重复 `event:` 字段“最后非空值生效”规则的解析断言与全类型捕获的 EventSource 对拍，含暴露过监听盲区的 adv/20157 对抗语料回归）；
- `test/server.test.ts`：2 组（loopback mock 上游的完整 HTTP 网关、中断提示、Last-Event-ID 重连不重复、502）。
- `records/fuzz-report.json`：1200+ 语料、近万次切分运行、参考解析器比对与 220 份 EventSource 全类型抽样对拍的机器可读结果（最终运行 0 不一致）。
- `records/bench.json` / `memory.json` / `rss-50gb.json`：数字目标实测。
- `records/REPORT.md`：由 `test/make-report.ts` 汇总的目标对照表。
- `records/COMPARISON-RECORD.md`：对拍方法、EOL 组合覆盖矩阵、**明确列出没有测的
  行结束符组合与其他未覆盖项**。

## 设计取舍与已知边界

1. 事件大小上限按**链路上的事件块原始字节**计（`maxEventBytes` 可调）；若验收方按
   “data 载荷长度”口径，边界用例的阈值会有 framing 开销差异，但“明显超过 1MB”的
   对抗用例两种口径都会触发丢弃。
2. EventSource 预言机使用 Node 内置 undici 实现（WHATWG 规范的成熟实现）经 loopback
   HTTP 驱动，**不是真实 Chrome/Firefox/Safari 浏览器**；浏览器差异（如自动重连
   退避）不在本解析器职责内。未测组合见对拍记录。
3. 输入按 UTF-8 解码（`TextDecoder('utf-8', { ignoreBOM: true })`，非法字节以
   U+FFFD 替换；流首 BOM 由字节层唯一剥离，流中 BOM 作为内容保留）。SSE 规范要求
   UTF-8；非 UTF-8 字节不会使解析器崩溃，切分不变性由同一代码路径保证，且随机
   对抗语料（含随机原始字节）已与 EventSource 全类型对拍通过。
4. HTTP 服务是参考实现：请求体按小 JSON 缓冲、上游用全局 `fetch`；生产部署可将
   `ChatStreamSession` 嵌入现有框架（Express/Fastify/原生 http 均可），核心不依赖
   任何服务框架。
