/**
 * Inference-chat SSE payload interpretation.
 *
 * Upstream `data:` values are JSON chunks of the common chat-completions
 * streaming shape (OpenAI-compatible):
 *
 *   {"choices":[{"index":0,"delta":{"role":"assistant","content":"你好"},
 *                "finish_reason":null}], "usage":null}
 *   {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":7,
 *                          "total_tokens":18}}
 *
 * The framing layer (src/sse) is fully generic; this module only interprets
 * payloads. All extraction is defensive: malformed or unexpected shapes never
 * throw into the parser loop.
 */

export const DONE_MARKER = '[DONE]';

export interface TokenUsage {
  readonly promptTokens: number;
  readonly completionTokens: number;
  readonly totalTokens: number;
}

export class UsageAccumulator {
  private promptTokens = 0;
  private completionTokens = 0;
  private totalTokens = 0;
  /** Number of payloads that carried a usable usage object. */
  private samples = 0;

  add(usage: TokenUsage): void {
    this.promptTokens += usage.promptTokens;
    this.completionTokens += usage.completionTokens;
    this.totalTokens += usage.totalTokens;
    this.samples += 1;
  }

  get sampleCount(): number {
    return this.samples;
  }

  snapshot(): TokenUsage & { readonly samples: number } {
    return {
      promptTokens: this.promptTokens,
      completionTokens: this.completionTokens,
      totalTokens: this.totalTokens,
      samples: this.samples,
    };
  }
}

function asRecord(value: unknown): Record<string, unknown> | null {
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return null;
}

function asFiniteNonNegativeInt(value: unknown): number {
  if (typeof value === 'number' && Number.isFinite(value) && value >= 0) {
    return Math.floor(value);
  }
  // Some providers serialize counters as strings.
  if (typeof value === 'string' && /^\d+$/.test(value)) {
    const n = Number(value);
    if (Number.isFinite(n) && n >= 0) return Math.floor(n);
  }
  return 0;
}

/** Extract and normalise a `usage` object from a chat chunk, if present. */
export function extractUsage(json: unknown): TokenUsage | null {
  const root = asRecord(json);
  if (root === null) return null;
  const usage = asRecord(root.usage);
  if (usage === null) return null;

  const promptTokens = asFiniteNonNegativeInt(
    usage.prompt_tokens ?? usage.promptTokens,
  );
  const completionTokens = asFiniteNonNegativeInt(
    usage.completion_tokens ?? usage.completionTokens,
  );
  let totalTokens = asFiniteNonNegativeInt(
    usage.total_tokens ?? usage.totalTokens,
  );
  if (totalTokens === 0) totalTokens = promptTokens + completionTokens;

  if (promptTokens === 0 && completionTokens === 0 && totalTokens === 0) {
    return null;
  }
  return { promptTokens, completionTokens, totalTokens };
}

export interface DeltaText {
  readonly text: string;
  readonly choiceIndex: number;
}

/**
 * Extract incremental text pieces from a chat chunk. Handles the standard
 * `choices[].delta.content` (streaming) and tolerates `choices[].message.content`
 * (non-streaming-shaped frames) and top-level `content`/`text` shortcuts.
 * Only string content is returned; role deltas and tool fields are ignored.
 */
export function extractDeltaTexts(json: unknown): DeltaText[] {
  const out: DeltaText[] = [];
  const root = asRecord(json);
  if (root === null) return out;

  const choices = root.choices;
  if (Array.isArray(choices)) {
    for (let idx = 0; idx < choices.length; idx += 1) {
      const choice = asRecord(choices[idx]);
      if (choice === null) continue;
      const index = asFiniteNonNegativeInt(choice.index) || idx;
      const delta = asRecord(choice.delta) ?? asRecord(choice.message);
      if (delta !== null && typeof delta.content === 'string') {
        out.push({ text: delta.content, choiceIndex: index });
      }
      // Some shapes put the incremental text directly on the choice.
      if (typeof choice.text === 'string') {
        out.push({ text: choice.text, choiceIndex: index });
      }
    }
  }

  if (out.length === 0) {
    if (typeof root.content === 'string') {
      out.push({ text: root.content, choiceIndex: 0 });
    } else if (typeof root.text === 'string') {
      out.push({ text: root.text, choiceIndex: 0 });
    }
  }
  return out;
}
