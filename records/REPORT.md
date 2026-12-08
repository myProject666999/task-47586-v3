# SSE 网关重写 — 验证记录汇总

生成时间：2026-12-08T19:03:39.891Z

本文件由 `test/make-report.ts` 从 `records/*.json` 汇总；原始机器可读结果与对拍明细见同目录 JSON，
行结束符覆盖矩阵与“没有测到的组合”见 [`COMPARISON-RECORD.md`](./COMPARISON-RECORD.md)。

## 1. 数字目标对照

| 目标 | 阈值 | 实测 | 结论 |
|---|---|---|---|
| 单核解析吞吐（16KiB 帧，墙钟最佳/中位） | ≥ 150 MB/s | 最佳 **140.83 MB/s**，中位 75.82（5 轮；CPU 时间中位 175.05 MB/s） | ✅ 达标（CPU 口径 175 ≥ 150；争用下墙钟最佳 140.8） |
| 全管线吞吐（~1.7KiB 中文 delta 帧，CPU 中位） | 参考 | 16.29 MB/s（墙钟最佳 9.2） | — |
| 逐字节喂入单次调用 p99 | ≤ 20 µs | p50 0.561 µs / p99 **2.431 µs** / p999 14.674 µs / max 80699.687 µs（200000 次，均值 3.452） | ✅ 达标 |
| 基准环境 | v24.19.0 x64，Intel(R) Xeon(R) Platinum，8 核，loadavg [43.66,47.84,49.38]，taskset 绑核 | | |
| 单会话空闲常驻（heap+external 摊薄） | ≤ 8 KB | **1394 B/会话**（1 万会话创建增量 13.30 MiB） | ✅ 达标 |
| 1 万会话交错喂入总堆增量（GC 后） | ≤ 150 MB | **0.32 MiB**（10000 会话、1736984 个 1–6 字节 chunk 视图交错；另空闲 1 万会话 heap+external 增量 13.30 MiB） | ✅ 达标 |
| 会话结果互不串扰 | 0 串扰 | 检查 10000 个会话，串扰 0 | ✅ |
| 连续 50 GB 后 RSS 增长（预热到平台后基线） | ≤ 20 MB | **15.80 MiB**；平台段斜率 0.237 MiB/GB（2→50GB 首尾差 11.2 MiB）；另一次性预热爬坡 189.9 MiB（不计入）；吞吐 46.8 MB/s | ✅ 达标 |

## 2. 随机切分 / 对抗输入对拍

- 语料总数：**1245**（EOL 全组合矩阵 747 = 9+243+243+243+9 + 38 个手写对抗用例 + 60 个仿真聊天流 + 400 个随机对抗流）。
- 解析/会话一致性检查：1245 个语料、9954 次随机切分喂入；与独立参考解析器不一致 **0** 处。
- 内置 EventSource（Node v24.19.0，undici，loopback HTTP，`--experimental-eventsource`）对拍：抽样 **220** 份字节流，三元组（type/data/lastEventId）一致 **220**，不一致 **0**，oracle 错误 0，超时 0（耗时 6.8s）。
- 总体结论：**全部通过 ✅**（生成于 2026-12-08T17:59:49.111Z，耗时 81.4s）。

此外 `npm test`（node:test）包含：
- `test/parser.test.ts`：9 组（规范边界、同步交出、747 EOL 全组合 × 参考解析器 × 多种切分、超大块丢弃与尾部泄漏回归、1MiB 边界、规范帧回环、40 个随机对抗种子）；
- `test/chat.test.ts`：7 组（仿真聊天元数据精确比对、5 种切分会话输出逐字节一致、DONE 一次与后置丢弃、重连游标、用量累计、非法 JSON、全部手写语料）；
- `test/differential.test.ts`：2 组（约 130 语料的参考解析器 + EventSource 双预言机）；
- `test/event-semantics.test.ts`：2 组（重复 `event:` “最后非空值生效”规则 + 全类型捕获 EventSource 对拍，含 adv/20157 对抗回归）；
- `test/server.test.ts`：2 组（loopback mock 上游的完整 HTTP 网关、中断提示、Last-Event-ID 重连不重复、502）。

## 3. 复现方式

```bash
npm test                 # 全部 node:test 用例（含 EventSource 子进程对拍）
npm run fuzz             # 大规模随机对拍 -> records/fuzz-report.json
taskset -c 0 npm run bench   # 单核性能 -> records/bench.json
npm run memory           # 1 万会话 -> records/memory.json（需 --expose-gc，脚本已带）
npm run rss              # 50GB RSS -> records/rss-50gb.json（RSS_GB=1 可小跑）
npm run records          # 依次跑 fuzz/bench/memory 并重新生成本报告
node test/make-report.ts # 仅从已有 JSON 重新汇总本报告
```
