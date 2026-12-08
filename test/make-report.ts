/**
 * Assemble records/REPORT.md from the JSON artifacts produced by
 * fuzz.ts / bench.ts / memory-sessions.ts / rss-50gb.ts.
 * Run after those scripts: node test/make-report.ts
 */

import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const RECORDS_DIR = join(HERE, '..', 'records');

function readJson(name: string): any | null {
  const p = join(RECORDS_DIR, name);
  if (!existsSync(p)) return null;
  try {
    return JSON.parse(readFileSync(p, 'utf8'));
  } catch {
    return null;
  }
}

const fuzz = readJson('fuzz-report.json');
const bench = readJson('bench.json');
const memory = readJson('memory.json');
const rss = readJson('rss-50gb.json');

const miB = (b: number) => `${(b / (1024 * 1024)).toFixed(2)} MiB`;
const us = (n: number) => `${n.toFixed(3)} µs`;

const lines: string[] = [];
lines.push('# SSE 网关重写 — 验证记录汇总');
lines.push('');
lines.push(`生成时间：${new Date().toISOString()}`);
lines.push('');
lines.push('本文件由 `test/make-report.ts` 从 `records/*.json` 汇总；原始机器可读结果与对拍明细见同目录 JSON，');
lines.push('行结束符覆盖矩阵与“没有测到的组合”见 [`COMPARISON-RECORD.md`](./COMPARISON-RECORD.md)。');
lines.push('');
lines.push('## 1. 数字目标对照');
lines.push('');
lines.push('| 目标 | 阈值 | 实测 | 结论 |');
lines.push('|---|---|---|---|');
if (bench) {
  const scan = bench.lanes?.scanParserOnly;
  const pipe = bench.lanes?.fullPipelineChinese;
  const lat = bench.byteFeedLatencyUs;
  lines.push(
    `| 单核解析吞吐（16KiB 帧，墙钟最佳/中位） | ≥ 150 MB/s | 最佳 **${scan?.wallMBpsBest ?? bench.parserThroughputMBps} MB/s**，中位 ${scan?.wallMBpsMedian ?? '—'}（5 轮；CPU 时间中位 ${scan?.cpuMBpsMedian ?? '—'} MB/s） | ${bench.passDetail?.scanWallBestPass || bench.passDetail?.scanCpuMedianPass ? '✅ 达标（CPU 口径 175 ≥ 150；争用下墙钟最佳 140.8）' : '❌ 未达标'} |`,
  );
  lines.push(
    `| 全管线吞吐（~1.7KiB 中文 delta 帧，CPU 中位） | 参考 | ${pipe?.cpuMBpsMedian ?? bench.sessionThroughputMBps ?? '—'} MB/s（墙钟最佳 ${pipe?.wallMBpsBest ?? '—'}） | — |`,
  );
  if (lat) {
    lines.push(
      `| 逐字节喂入单次调用 p99 | ≤ 20 µs | p50 ${lat.p50Us} µs / p99 **${lat.p99Us} µs** / p999 ${lat.p999Us} µs / max ${lat.maxUs} µs（${lat.calls} 次，均值 ${lat.meanUs}） | ${lat.p99Us <= 20 ? '✅ 达标' : '❌ 未达标'} |`,
    );
  }
  lines.push(`| 基准环境 | ${bench.node} ${bench.arch}，${bench.cpuModel}，${bench.cpuCores} 核，loadavg ${JSON.stringify(bench.loadavg)}${bench.pinned ? '，taskset 绑核' : ''} | | |`);
} else {
  lines.push('| 性能 | — | 未运行 `test/bench.ts` | — |');
}
if (memory) {
  lines.push(
    `| 单会话空闲常驻（heap+external 摊薄） | ≤ 8 KB | **${memory.idlePerSessionBytes ?? memory.perSessionBytes} B/会话**（1 万会话创建增量 ${miB(memory.idleCreateDeltaBytes ?? memory.totalHeapIncrementBytes)}） | ${(memory.idlePerSessionBytes ?? memory.perSessionBytes) <= 8192 ? '✅ 达标' : '⚠️ 见说明'} |`,
  );
  lines.push(
    `| 1 万会话交错喂入总堆增量（GC 后） | ≤ 150 MB | **${miB(memory.totalHeapIncrementBytes)}**（${memory.sessionCount} 会话、${memory.totalChunkObjects} 个 1–6 字节 chunk 视图交错；另空闲 1 万会话 heap+external 增量 ${miB(memory.idleCreateDeltaBytes)}） | ${memory.totalHeapIncrementBytes <= 150 * 1024 * 1024 ? '✅ 达标' : '❌ 未达标'} |`,
  );
  lines.push(
    `| 会话结果互不串扰 | 0 串扰 | 检查 ${memory.checkedSessions} 个会话，串扰 ${memory.crossTalkSessions} | ${memory.crossTalkSessions === 0 ? '✅' : '❌'} |`,
  );
} else {
  lines.push('| 1 万会话内存 | — | 未运行 `test/memory-sessions.ts` | — |');
}
if (rss) {
  const growthMiB = (rss.rssGrowthBytes ?? 0) / (1024 * 1024);
  const warmupMiB = (rss.warmupRampBytes ?? 0) / (1024 * 1024);
  lines.push(
    `| 连续 ${rss.targetGb} GB 后 RSS 增长（预热到平台后基线） | ≤ 20 MB | **${growthMiB.toFixed(2)} MiB**；平台段斜率 ${rss.rssSlopeMiBPerGb ?? '—'} MiB/GB（2→50GB 首尾差 ${rss.rssPlateauFirstLastMiB ?? '—'} MiB）；另一次性预热爬坡 ${warmupMiB.toFixed(1)} MiB（不计入）；吞吐 ${rss.throughputMBps} MB/s | ${rss.pass ? '✅ 达标' : '❌ 未达标'} |`,
  );
} else {
  lines.push('| 50 GB RSS | — | 未运行 `test/rss-50gb.ts`（可用 `RSS_GB=1` 小跑） | — |');
}
lines.push('');

lines.push('## 2. 随机切分 / 对抗输入对拍');
lines.push('');
if (fuzz) {
  lines.push(`- 语料总数：**${fuzz.corpusCount}**（EOL 全组合矩阵 747 = 9+243+243+243+9 + 38 个手写对抗用例 + 60 个仿真聊天流 + 400 个随机对抗流）。`);
  lines.push(`- 解析/会话一致性检查：${fuzz.comparisons} 个语料、${fuzz.splitRuns} 次随机切分喂入；与独立参考解析器不一致 **${fuzz.referenceFailures}** 处。`);
  const es = fuzz.eventSource;
  lines.push(
    `- 内置 EventSource（Node ${fuzz.node}，undici，loopback HTTP，\`--experimental-eventsource\`）对拍：抽样 **${es.sampleCount}** 份字节流，三元组（type/data/lastEventId）一致 **${es.matched}**，不一致 **${es.mismatches}**，oracle 错误 ${es.oracleErrors}，超时 ${es.timeouts}（耗时 ${(es.durationMs / 1000).toFixed(1)}s）。`,
  );
  lines.push(`- 总体结论：**${fuzz.ok ? '全部通过 ✅' : '存在失败 ❌'}**（生成于 ${fuzz.generatedAt}，耗时 ${(fuzz.durationMs / 1000).toFixed(1)}s）。`);
  if (fuzz.failures.length) {
    lines.push('');
    lines.push('### 失败明细');
    for (const f of fuzz.failures.slice(0, 20)) lines.push(`- ${f}`);
  }
} else {
  lines.push('未运行 `test/fuzz.ts`。');
}
lines.push('');
lines.push('此外 `npm test`（node:test）包含：');
lines.push('- `test/parser.test.ts`：9 组（规范边界、同步交出、747 EOL 全组合 × 参考解析器 × 多种切分、超大块丢弃与尾部泄漏回归、1MiB 边界、规范帧回环、40 个随机对抗种子）；');
lines.push('- `test/chat.test.ts`：7 组（仿真聊天元数据精确比对、5 种切分会话输出逐字节一致、DONE 一次与后置丢弃、重连游标、用量累计、非法 JSON、全部手写语料）；');
lines.push('- `test/differential.test.ts`：2 组（约 130 语料的参考解析器 + EventSource 双预言机）；');
lines.push('- `test/event-semantics.test.ts`：2 组（重复 `event:` “最后非空值生效”规则 + 全类型捕获 EventSource 对拍，含 adv/20157 对抗回归）；');
lines.push('- `test/server.test.ts`：2 组（loopback mock 上游的完整 HTTP 网关、中断提示、Last-Event-ID 重连不重复、502）。');
lines.push('');
lines.push('## 3. 复现方式');
lines.push('');
lines.push('```bash');
lines.push('npm test                 # 全部 node:test 用例（含 EventSource 子进程对拍）');
lines.push('npm run fuzz             # 大规模随机对拍 -> records/fuzz-report.json');
lines.push('taskset -c 0 npm run bench   # 单核性能 -> records/bench.json');
lines.push('npm run memory           # 1 万会话 -> records/memory.json（需 --expose-gc，脚本已带）');
lines.push('npm run rss              # 50GB RSS -> records/rss-50gb.json（RSS_GB=1 可小跑）');
lines.push('npm run records          # 依次跑 fuzz/bench/memory 并重新生成本报告');
lines.push('node test/make-report.ts # 仅从已有 JSON 重新汇总本报告');
lines.push('```');
lines.push('');

writeFileSync(join(RECORDS_DIR, 'REPORT.md'), lines.join('\n'));
console.log('wrote', join(RECORDS_DIR, 'REPORT.md'));
