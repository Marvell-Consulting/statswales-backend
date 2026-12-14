import { config } from '../config';

// The model service turns text into embeddings for smart search's search by meaning (model-service/ in this repo).
// It returns the model's name with every embedding, so embeddings from different models are never compared.

export type EmbedKind = 'query' | 'document';

export interface Embeddings {
  model: string;
  vectors: Float32Array[];
}

// Search by meaning is used only when it is turned on and the model service has a URL.
export const modelServiceConfigured = (): boolean => config.search.meaning && config.search.modelServiceUrl !== '';

const isVector = (v: unknown): v is number[] =>
  Array.isArray(v) && v.length > 0 && v.every((x) => typeof x === 'number' && Number.isFinite(x));

const serviceUrl = (path: string): URL => {
  if (!config.search.modelServiceUrl) throw new Error('the model service is not configured');
  return new URL(path, config.search.modelServiceUrl);
};

// The name of the model the model service is running, from its health check.
export const modelName = async (timeoutMs: number = config.search.modelTimeoutMs): Promise<string> => {
  const res = await fetch(serviceUrl('/health'), { signal: AbortSignal.timeout(timeoutMs) });
  if (!res.ok) throw new Error(`the model service answered ${res.status}`);
  const body = (await res.json().catch(() => null)) as { model?: unknown } | null;
  const model = body?.model;
  if (typeof model !== 'string' || !model) throw new Error('the model service did not give its model name');
  return model;
};

// Embeds each text, as a search (query) or as dataset text (document). Throws if the model service can't be reached,
// answers with an error, answers with something that isn't one embedding for each text, or takes longer than
// timeoutMs.
export const embed = async (
  kind: EmbedKind,
  texts: string[],
  timeoutMs: number = config.search.modelTimeoutMs
): Promise<Embeddings> => {
  const res = await fetch(serviceUrl('/embed'), {
    method: 'POST',
    // eslint-disable-next-line @typescript-eslint/naming-convention
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ kind, texts }),
    signal: AbortSignal.timeout(timeoutMs)
  });
  if (!res.ok) throw new Error(`the model service answered ${res.status}`);

  const notEmbeddings = new Error('the model service gave an answer that is not embeddings');
  const body = (await res.json().catch(() => {
    throw notEmbeddings;
  })) as { model?: unknown; vectors?: unknown } | null;
  const { model, vectors } = body ?? {};
  if (
    typeof model !== 'string' ||
    !model ||
    !Array.isArray(vectors) ||
    vectors.length !== texts.length ||
    !vectors.every(isVector) ||
    vectors.some((v) => v.length !== vectors[0].length)
  ) {
    throw notEmbeddings;
  }

  return { model, vectors: vectors.map((v) => Float32Array.from(v)) };
};
