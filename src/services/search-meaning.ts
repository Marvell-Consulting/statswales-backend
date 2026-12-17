import { config } from '../config';
import { Locale } from '../enums/locale';
import { PublishedDatasetRepository } from '../repositories/published-dataset';
import { logger } from '../utils/logger';

import { embed } from './model-service';

// Smart search's search by meaning (SW-1374). The model service embeds the search, and each replica scores it against
// the stored embeddings of the revisions the site shows, which it keeps in memory: about 7 MB for 1,700 datasets, and
// about 1 ms to score.

// How many datasets a search by meaning returns: the model's best
export const MEANING_RESULTS = 50;

// With fewer datasets than this, the median is too close to each one's own score for any to stand out from it
const MIN_DATASETS_FOR_MARGIN = 3;

// How long each replica keeps the embeddings before loading them again, so newly published datasets are found by
// meaning within a minute or two. Each search checks its best are still shown, so a removed one is never found.
const RELOAD_AFTER_MS = 90_000;

interface Embeddings {
  datasetIds: string[];
  revisionIds: string[];
  dims: number;
  // each revision's vector, one after the other
  vectors: Float32Array;
}

interface CacheEntry {
  loadedAt: number;
  embeddings?: Embeddings;
  loading?: Promise<Embeddings>;
}

// by model and language
const cache = new Map<string, CacheEntry>();

const loadEmbeddings = async (lang: Locale, model: string): Promise<Embeddings> => {
  const rows = await PublishedDatasetRepository.searchEmbeddings(lang, model);
  // every embedding from one model has the same length, so leave out any that don't have the usual one
  const lengths = new Map<number, number>();
  for (const r of rows) lengths.set(r.vector.length, (lengths.get(r.vector.length) ?? 0) + 1);
  const [dims] = [...lengths].reduce((most, next) => (next[1] > most[1] ? next : most), [0, 0]);
  const usable = rows.filter((r) => r.vector.length === dims);
  if (usable.length < rows.length) {
    logger.warn(
      `search by meaning: left out ${rows.length - usable.length} embeddings that don't have ${dims} numbers`
    );
  }
  const vectors = new Float32Array(usable.length * dims);
  usable.forEach((r, i) => vectors.set(r.vector, i * dims));
  return {
    datasetIds: usable.map((r) => r.dataset_id),
    revisionIds: usable.map((r) => r.revision_id),
    dims,
    vectors
  };
};

// The embeddings from the cache, loading them the first time and again once they are RELOAD_AFTER_MS old. While they
// load again, searches use the ones already loaded.
const embeddingsFor = async (lang: Locale, model: string): Promise<Embeddings> => {
  // a new model's embeddings replace the old model's
  for (const key of cache.keys()) {
    if (!key.startsWith(`${model}|`)) cache.delete(key);
  }

  const key = `${model}|${lang}`;
  let entry = cache.get(key);
  if (!entry) {
    entry = { loadedAt: 0 };
    cache.set(key, entry);
  }

  if (Date.now() - entry.loadedAt >= RELOAD_AFTER_MS && !entry.loading) {
    const loading = entry;
    loading.loading = loadEmbeddings(lang, model)
      .then((embeddings) => {
        loading.embeddings = embeddings;
        loading.loadedAt = Date.now();
        return embeddings;
      })
      .finally(() => {
        loading.loading = undefined;
      });
    // A search waiting on the first load gets its error and logs it. A load again isn't waited on, as searches use
    // the embeddings already loaded, so its error is logged here.
    loading.loading.catch((err) => {
      if (loading.embeddings) logger.error(err, 'search by meaning: could not load the embeddings again');
    });
  }

  return entry.embeddings ?? (entry.loading as Promise<Embeddings>);
};

// The ids of the datasets whose title and summary are closest in meaning to the search, best first, at most
// MEANING_RESULTS, and the model that compared them. A dataset must score at least the minimum for the site's
// language, and at least the margin for it above the search's median score over every dataset, so a search that
// nothing fits finds nothing rather than the least bad. Throws if the model service fails.
export const searchByMeaning = async (locale: Locale, text: string): Promise<{ model: string; ids: string[] }> => {
  const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
  const {
    model,
    vectors: [query]
  } = await embed('query', [text]);
  const { datasetIds, revisionIds, dims, vectors } = await embeddingsFor(lang, model);
  if (datasetIds.length === 0) return { model, ids: [] };
  if (query.length !== dims) {
    throw new Error(`search by meaning: the search has ${query.length} dimensions, but the datasets have ${dims}`);
  }

  // the vectors are of unit length, so the dot product is the cosine similarity
  const scores = new Float32Array(datasetIds.length);
  for (let i = 0; i < datasetIds.length; i++) {
    let score = 0;
    const offset = i * dims;
    for (let d = 0; d < dims; d++) score += query[d] * vectors[offset + d];
    scores[i] = score;
  }
  // the model scores some searches high against every dataset, Welsh ones especially, so a dataset must also stand
  // out from the median, if there are enough datasets to have a middle. A margin of 0 turns this off
  const english = lang === Locale.EnglishGb;
  let minScore = english ? config.search.relatedMinScoreEnglish : config.search.relatedMinScoreWelsh;
  const margin = english ? config.search.relatedMinMarginEnglish : config.search.relatedMinMarginWelsh;
  if (margin > 0 && scores.length >= MIN_DATASETS_FOR_MARGIN) {
    const sorted = Float32Array.from(scores).sort();
    const mid = Math.floor(sorted.length / 2);
    const median = sorted.length % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
    minScore = Math.max(minScore, median + margin);
  }
  const best = [...scores.keys()]
    .filter((i) => scores[i] >= minScore)
    .sort((a, b) => scores[b] - scores[a])
    .slice(0, MEANING_RESULTS);
  if (best.length === 0) return { model, ids: [] };

  // the embeddings can be a minute or two old, so keep only revisions the site still shows
  const shown = new Set(
    await PublishedDatasetRepository.shownRevisionsAmong(
      lang,
      best.map((i) => revisionIds[i])
    )
  );
  return { model, ids: best.filter((i) => shown.has(revisionIds[i])).map((i) => datasetIds[i]) };
};

// Empties the cache, so the next search loads the embeddings again
export const clearMeaningCache = (): void => cache.clear();
