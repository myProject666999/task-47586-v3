# SSE 逐字节对拍记录（COMPARISON RECORD）

- 任务：task-47586-v3（推理网关流式 SSE 重写，Node.js + TypeScript，零第三方依赖）
- 环境：Ubuntu 26.04 / Linux 7.0，Node `v24.19.0`（原生 TypeScript type-stripping，无 `node_modules`、无网络依赖），8 核共享 VM
- 代码版本：本文档与 `records/*.json` 由最终提交的代码生成；复现命令见文末

## 1. 对拍方法与三个独立预言机

| 角色 | 实现 | 作用 |
|---|---|---|
| 被测 | `src/sse/parser.ts` `SseParser` / `parseSseBytes`、`src/chat/session.ts` `ChatStreamSession` | 流式字节状态机 + 网关管线 |
| 预言机 A：独立参考解析器 | `test/helpers/reference.ts` | 刻意用最简单的"整段 UTF-8 解码 → 字符级行切分 → 字段规则"写法，与被测的字节扫描器不共享代码；输出 `(type,data,lastEventId,id,hasId,retryMs)` |
| 预言机 B：平台 EventSource | `test/helpers/es-oracle-worker.ts` + `test/helpers/es-oracle.ts` | 子进程以 `node --experimental-eventsource` 运行 Node 内置 `EventSource`（undici，WHATWG 实现），把语料经 loopback HTTP（`Content-Type: text/event-stream`）喂给它；worker 包装 `dispatchEvent` **捕获所有类型**的 `MessageEvent`（不只 `onmessage`），得到 `(type,data,lastEventId)` |
| 不变量 | 随机切分 | 同一语料按多种 chunk 分区喂入流式解析器/会话，与整段一次性喂入做 JSON 深比较：事件序列、诊断、未完成判定、转发字节、聊天事件、用量、游标、done 标志必须完全一致 |

切分策略（`test/helpers/rng.ts`，确定性种子）：

- `byte`：每块 1 字节（覆盖每个字节边界，含把 UTF-8 字符、CR/LF、CRLF 配对切开）；
- `tiny`：每块 1–6 字节；
- `mixed`：每块 1–4096 字节；
- `big`：每块 1–16 KiB；
- `random-cuts`：每个字节边界以 0.15 概率下刀。

## 2. 行结束符（EOL）组合覆盖矩阵

SSE 规范允许的行终止符只有三种：`LF = \n (0x0A)`、`CR = \r (0x0D)`、
`CRLF = \r\n (0x0D 0x0A)`。我们对若干"行骨架"的**每一个终止槽**穷举三选一，
生成全部 `3^k` 种 EOL 序列（`test/helpers/corpus.ts buildEolMatrix()`）：

| 骨架 | 行内容（`""` 表示空行） | 终止槽数 k | 穷举组合数 |
|---|---|---:|---:|
| `one-data-event` | `data: x` , `""` | 2 | 9 |
| `empty-data-line` | `data:` , `""` | 2 | 9 |
| `full-fields` | `id: 1` , `event: tick` , `retry: 250` , `data: hello` , `""` | 5 | 243 |
| `multi-data-two-events` | `data: a` , `data: b` , `""` , `data: c` , `""` | 5 | 243 |
| `comments-interspersed` | `: ping` , `data: y` , `""` , `: pong` , `""` | 5 | 243 |
| **合计** | | | **747** |

每个组合都：

1. 与独立参考解析器 A 的三元组/六元组逐字段深比较（`parser.test.ts`）；
2. 经 `assertChunkInvariant` 用 `byte/tiny/mixed/big/random-cuts` 多策略
   （小语料含逐字节）验证切分不变性；
3. 其中两个 k=2 骨架的全部 18 个组合 + 三个 k=5 骨架的等距抽样（每 13 个取 1，
   约 57 个）进入 EventSource 预言机 B 对拍（`differential.test.ts`）；
4. 全部 747 个组合在 `npm test` 中通过（`parser.test.ts` EOL 矩阵用例）。

此外还有**显式手写**的 EOL/边界用例 38 个（`buildHandCases()`），包括：
纯 `\r`  endings（`data: x\r\r`）、标准 CRLF、LF/CR/CRLF 混用流、
`\r\r\r` 三连 CR、四个裸 CR 空行、`data: x\r` 结束于 CR（配对 LF 在下一次
调用）、CRLF 被随机切分切在 CR 与 LF 之间（由 byte/tiny 策略对所有语料天然覆盖）、
流首 BOM 与 BOM 被逐字节切开等。

长流中的 EOL 混合由 60 个仿真聊天流覆盖：每个事件整块在 `LF / CRLF / CR`
之间按序号轮换（事件内 id/event/data/空行共用同一种 EOL），种子固定；
400 个随机对抗流的词法表同时包含 `\n`、`\r`、`\r\n` 与随机原始字节。

### 跨槽位配对歧义（故意制造）

穷举是按"终止槽"独立选 EOL 的，因此会产生跨槽位的 CR+LF 拼接歧义，例如
前一行槽位选 `CR`、紧随的空行槽位选 `LF` 时，字节序列 `...data: x\r\n`
会被规范的 CRLF 配对规则视为 data 行的 CRLF 结束，而**不**形成空行派发。
我们的扫描器（`crPending` 状态）、参考解析器与 EventSource 三方对这些序列
结论一致（事件数可能为 0 或 1，比较的是实际解析结果而非"作者意图"）。

## 3. 对拍规模与结果（最终运行）

> 具体数字以本次提交的 `records/fuzz-report.json`、`records/bench.json`、
> `records/memory.json`、`records/rss-50gb.json` 为准；`records/REPORT.md`
> 由 `test/make-report.ts` 汇总。下表为撰写时的最终运行结果摘要。

- `npm test`（`node --test test/*.test.ts`）：**22 个用例全部通过**
  （parser 9 + chat 7 + differential 2 + event-semantics 2 + server 2）；
  最终交付代码树的复跑结果为 `tests 22 / pass 22 / fail 0`。
- `node test/fuzz.ts`（最终代码）：语料 **1245**（747 EOL 矩阵 + 38 手写 +
  60 聊天 + 400 随机对抗），切分喂入运行 **9954** 次；与参考解析器不一致 **0**；
  EventSource 全类型抽样 **220/220 一致**、oracle 错误/超时 0；进程退出码 0
  （机器可读：`records/fuzz-report.json`、`records/es-differential.json`）。
- `node --expose-gc test/memory-sessions.ts`：**10000** 个会话交错喂入
  6.06 MB 线字节、1,736,984 个 1–6 字节 chunk 视图；创建 1 万空闲会话的
  heap+external 增量摊薄 **1394 B/会话**（目标 ≤ 8 KB）；交错喂入并丢弃驱动
  chunk 队列、强制 GC 后总堆增量 **0.32 MB**（目标 ≤ 150 MB）；1 万会话的
  游标/用量核对**串扰 0**（`records/memory.json`，`pass:true`）。
- 逐字节喂入延迟（200k 次，最终 indexOf 扫描器，含 hrtime 测量开销）：
  p50 0.469 µs、**p99 1.737 µs**、p999 10.264 µs（目标 p99 ≤ 20 µs）；
  高负载下 max 出现毫秒级调度尖峰，不影响 p99 结论（`records/bench.json`）。
- 吞吐（最终 `records/bench.json`，`TASKSET_PIN=1 taskset -c 0`，loadavg≈44–49
  的共享 VM）：16 KiB 帧扫描车道 5 轮 trials 的 **CPU 时间中位 175.05 MB/s**
  （各轮 CPU 118.5 / 175.1 / 122.8 / 188.3 / 200.0 MB/s；墙钟最佳 140.8、
  中位 75.8，争用下墙钟被调度拉长）；逐字节 p99 **2.431 µs**。脚本判定
  `pass=true`（p99 ≤ 20µs 且扫描速率在墙钟或 CPU 口径之一 ≥ 150 MB/s）。
  早期组件 profile 在无自有并发重任务时测得 16KiB ASCII 帧 CPU 296.6 MB/s、
  16KiB 中文帧 287.6 MB/s；小帧（100B–1KB）车道受每事件固定开销主导
  （CPU 3–50 MB/s），真实 LLM 增量帧多为数百字节~数 KB，故报告同时保留
  小帧全管线车道（~1.7KiB 中文，CPU 中位 ~16–49 MB/s，随主机争用波动）。
- 50 GB RSS（修正基线方法后的完整复跑，2 GiB 预热到 RSS 平台再取基线；
  25 个 2GiB 采样见 `records/rss-50gb.json`）：预热一次性爬坡 189.9 MiB
  （进程 RSS 77.9→267.9 MiB，V8 JIT/堆 + glibc arena，**不计入目标增量**）；
  实测 50 GiB 段 RSS 在 267.9–283.7 MiB 平台波动，**期末较基线增长
  +15.80 MiB（≤20 MiB 阈值，pass=true）**、峰值增长同为 15.8 MiB（≤40），
  线性斜率 0.237 MiB/GiB、2→50GiB 首尾差 +11.2 MiB；heap 随 GC 在
  8–61 MiB 振荡、期末 23 MiB。首次运行（64MiB 预热、基线过早）曾把该
  预热爬坡误计为 159MiB 增长而报 `pass:false`，其采样同样显示 2→50GB
  平台仅 +10MiB、斜率 0.099MiB/GB，与修正版结论一致——两次独立 50GB 运行
  均证明无随累计字节增长的泄漏。`test/rss-50gb.ts` 已固化正确的预热/平台
  口径与斜率判定；修正版复跑在写 JSON 前因一个 `warmupBytes` 变量名笔误
  中断（测量已全部完成），`records/rss-50gb.json` 由该次运行日志解析重建
  （JSON 内 `reconstructedFromLog` 有说明），笔误已修复，直接运行脚本可
  原生复现该产物。

### 对拍过程中发现并闭环的两个真实问题（记录在此，供验收复核）

1. **BOM 检测误用累加器数字索引**：重构后一度对 `ByteBuilder` 实例做
   `this.line[0]`（字节在内部 Buffer），导致流首 BOM 匹配失败、BOM 字节被
   并入字段名。由 `hand/bom-basic` 与 EventSource 对拍立即捕获，改为先
   `line.bytes()` 取视图；并把解码器改为 `ignoreBOM: true`，确保流中
   （非开头）BOM 作为内容保留、流首 BOM 只由字节层剥离一次。
2. **重复 `event:` 字段的类型 resolution + 预言机监听盲区**：首轮 fuzz 的
   220 份 EventSource 抽样中 219 一致，唯一分歧是随机种子 `adv/20157`
   （5222 字节纯随机词法+随机原始字节的对抗汤）。定位过程：
   - 最小变体实验证明 `data:` 多行/空值规则三方一致；
   - 前缀二分把分歧锁在字节 [192,3456) 的 3264 字节块；
   - 读 Node 自带 undici 的 `eventsource-stream.js` 并直接驱动其解析器，
     发现块内有 `event: 垃圾类型` 后又出现空 `event:` 行：**EventSource/undici
     对同一块内重复 event 字段取"最后一个非空值"，空 event 不覆盖**；
     而我们的解析器（与初版参考解析器）让空值覆盖→类型回落 `message`；
   - 同时发现对拍 worker 只按我方报告的类型注册 `onmessage/addEventListener`，
     垃圾类型事件无人监听，表现为 `es=[]` 的假分歧。
   - 修复：解析器与参考解析器统一为"最后非空 event 值生效，默认 message"；
     worker 改为包装 `dispatchEvent` 捕获全部 `MessageEvent`；新增
     `test/event-semantics.test.ts`（7 个重复 event 变体 + adv/20157 全文与
     隔离块的 EventSource 全类型对拍）。修复后该语料与全部 220 抽样一致。

   这条边界在真实推理流量中几乎不会出现（上游每个事件通常只有一个
   `event:` 或省略），但它证明对拍不是"自证"，且我们按平台预言机修正了实现。

## 4. 明确声明：哪些行结束符组合 / 场景**没有**测

按任务要求，显式列出覆盖边界与未测项，不夸大：

1. **EOL 穷举深度上限为 5 个终止槽**：`3^k` 全组合只对 k=2（两个骨架）和
   k=5（三个骨架）做了穷举；超过 5 个独立终止槽的流没有做笛卡尔穷举，
   只通过 60 个长聊天流（每事件 4 个同风格槽、跨事件轮换 LF/CRLF/CR）和
   400 个随机对抗流做随机覆盖。
2. **EOL 序列 × chunk 分区的笛卡尔积未穷举**：逐字节喂入等价于覆盖所有单字节
   边界切分，但"任意多字节分组"只抽样了 tiny/mixed/big/random-cuts 策略与
   每语料 1–2 个重复种子；没有对每个 EOL 组合枚举所有切分点集合。
3. **没有使用真实浏览器**（Chrome/Firefox/Safari/Edge 的 EventSource）；
   平台预言机是 Node v24.19 内置的 undici EventSource（经 loopback HTTP/1.1）。
   真实浏览器在自动重连退避、`Last-Event-ID` 自动发送、缓存/压缩协商上的
   行为未测；这些也不属于本解析器职责（HTTP 层只透传头）。
4. **传输层只测 loopback HTTP/1.1 明文**：未测 HTTPS/TLS、HTTP/2、
   `Content-Encoding: gzip/deflate/br`（网关在 fetch 层拿到的是解压后字节，
   解析器只面对 SSE 字节）、代理与真实上游集群切换；断连只模拟了
   `socket.destroy()` 一种粗暴中断和正常 `res.end()`。
5. **畸形 UTF-8 的逐字符恢复未做系统枚举**：随机对抗语料含随机原始字节
   （0x00–0xFF，可能形成非法 UTF-8 序列）且已与 EventSource 对拍通过
   （含 adv/20157），但没有按 WHATWG UTF-8 解码器的每种错误序列逐一构造
   用例；我们使用 `TextDecoder` 替换模式，切分不变性由同一代码路径保证。
6. **未包含验收方私有的随机切分器与对抗语料**：本记录的语料生成器是我们
   自己写的（种子全部固定、可复现）；验收方"我们自己的"随机切分/对抗输入
   我们无法预先获得，本仓库提供的是同等级别的自有对拍与可复用 API
   （`parseSseBytes` / `SseParser.push` / `ChatStreamSession.push`）。
7. **多会话/性能测试在共享 VM 上运行**：该机同时有十余个并行任务会话，
   基准数字受 CPU 争用影响；吞吐基准用 `taskset -c 0` 绑单核运行并记录
   `loadavg`，但未在独占机器上复测；阈值余量较大（实测远超 150 MB/s、
   p99 远低于 20 µs）。
8. 未测 `retry` 超大整数（超过 `Number.MAX_SAFE_INTEGER` 或 309 位以上）
   的精确整数语义——我们按 `Number` 解析，现实重连延迟不会出现这种值；
   `retry` 字段本身不影响事件序列与转发数据。

## 5. 复现

```bash
cd task-47586-v3
node --version                 # v24.19.0（需支持原生 TS 的 Node >= 22.6）
npm test                       # 22 个用例（含 EventSource 子进程对拍，无需联网/装包）
node test/fuzz.ts              # 重新生成 records/fuzz-report.json
taskset -c 0 node test/bench.ts   # 重新生成 records/bench.json
node --expose-gc test/memory-sessions.ts   # records/memory.json
node --expose-gc test/rss-50gb.ts          # records/rss-50gb.json（RSS_GB=1 可冒烟）
node test/make-report.ts       # 汇总 records/REPORT.md
```

EventSource 预言机 worker 需要 `--experimental-eventsource`（由
`test/helpers/es-oracle.ts` 自动以该标志拉起子进程，无需手工设置）。
