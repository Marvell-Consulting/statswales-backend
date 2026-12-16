import { config } from '../config';
import { dbManager } from '../db/database-manager';
import { SearchResultDTO, SimilarWord } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { logger } from '../utils/logger';

import { embed, modelName, modelServiceConfigured } from './model-service';
import { REVISIONS_TO_EMBED, SHOWN_REVISIONS } from './search-embeddings';

// Smart search's similar words (SW-1374): a dataset found by meaning alone shows up to 2 words in its title and
// summary closest in meaning to the search's words, such as "dental" for "teeth". Every word in the text of the
// revisions the site shows or will show has a stored vector, so a search compares stored vectors and makes no extra
// call to the model service. A search word that isn't in that text has no vector, and finds no similar words.
//
// The words of a revision the site will show later are embedded ahead of publication, so they are ready. A search word
// is only compared once it is in the text of a revision the site shows.

const WORD = /[\p{L}\p{M}]+/gu;
const MIN_LETTERS = 3;
const SIMILAR_WORDS_PER_RESULT = 2;
const EMBED_BATCH = 100;
const WORDS_TIMEOUT_MS = 20_000;
const DEFAULT_MAX_FAILURES_IN_A_ROW = 3;
// The word the backfill embeds to learn the model's name and the length of its vectors
const LENGTH_CHECK_WORD = 'statistics';

// Common Welsh words of 3 or more letters that say nothing about a dataset. English stop words are Postgres's own.
const WELSH_STOP_WORDS = new Set([
  'ble',
  'beth',
  'bod',
  'byddai',
  'dan',
  'drwy',
  'dros',
  'ein',
  'eich',
  'fel',
  'gan',
  'gyda',
  'gyfer',
  'heb',
  'hefyd',
  'hon',
  'honno',
  'hwn',
  'hyn',
  'hynny',
  'mae',
  'nad',
  'neu',
  'nid',
  'oedd',
  'oes',
  'pan',
  'rhwng',
  'roedd',
  'sef',
  'sydd',
  'tan',
  'trwy',
  'wedi',
  'ydy',
  'ydyw',
  'yma',
  'yng',
  'ynghyd'
]);

const plain = (word: string): string => word.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase();

// Each word of 3 or more letters in the text, once, lower case and without accents, with the form it first has
export const wordsOf = (text?: string | null): { word: string; text: string }[] => {
  const seen = new Map<string, string>();
  for (const found of text?.match(WORD) ?? []) {
    const word = plain(found);
    if (word.length >= MIN_LETTERS && !seen.has(word)) seen.set(word, found);
  }
  return [...seen].map(([word, original]) => ({ word, text: original }));
};

type Language = 'en-GB' | 'cy-GB';
const LANGUAGES: Language[] = ['en-GB', 'cy-GB'];

// The words of each language
type Vocabulary = Map<Language, Set<string>>;

const languageOf = (locale: string): Language => (locale.toLowerCase().includes('en') ? 'en-GB' : 'cy-GB');

// The words worth a vector in each language, leaving out stop words
const vocabulary = async (
  rows: { language: string; title: string | null; summary: string | null }[]
): Promise<Vocabulary> => {
  const english = new Set<string>();
  const welsh = new Set<string>();
  for (const row of rows) {
    const set = languageOf(row.language) === 'en-GB' ? english : welsh;
    for (const { word } of wordsOf(`${row.title ?? ''} ${row.summary ?? ''}`)) set.add(word);
  }
  for (const word of welsh) if (WELSH_STOP_WORDS.has(word)) welsh.delete(word);
  if (english.size > 0) {
    const stop = (await dbManager
      .getPublisherDataSource()
      .query(`SELECT w FROM unnest($1::text[]) AS w WHERE ts_lexize('english_stem', w) = '{}'`, [[...english]])) as {
      w: string;
    }[];
    for (const { w } of stop) english.delete(w);
  }
  return new Map([
    ['en-GB', english],
    ['cy-GB', welsh]
  ]);
};

// Embeds the given words that have no vector from the model, in batches, and stores them. Given the length of the
// model's vectors, it also embeds again the words whose vector has another length, as the model changed size under the
// same name. Returns how many it embedded and how many it could not, stopping after maxFailuresInARow failed batches,
// as the model service is then probably down.
const embedMissing = async (
  model: string,
  words: Vocabulary,
  maxFailuresInARow = DEFAULT_MAX_FAILURES_IN_A_ROW,
  length?: number
): Promise<{ embedded: number; failed: number }> => {
  const ds = dbManager.getPublisherDataSource();
  let embedded = 0;
  let failed = 0;
  let failuresInARow = 0;

  for (const language of LANGUAGES) {
    const all = [...(words.get(language) ?? [])];
    const existing = new Set(
      (
        (await ds.query(
          `SELECT word FROM search_word_vector
            WHERE language = $1 AND model = $2 AND word = ANY($3) AND ($4::int IS NULL OR array_length(vector, 1) = $4)`,
          [language, model, all, length ?? null]
        )) as { word: string }[]
      ).map((r) => r.word)
    );
    const missing = all.filter((word) => !existing.has(word));

    for (let i = 0; i < missing.length; i += EMBED_BATCH) {
      const batch = missing.slice(i, i + EMBED_BATCH);
      if (failuresInARow >= maxFailuresInARow) {
        failed += batch.length;
        continue;
      }
      try {
        const result = await embed('document', batch, WORDS_TIMEOUT_MS);
        if (result.model !== model) throw new Error(`the model service changed model to ${result.model}`);
        const values = batch.map((_, j) => `($1, $${j * 2 + 3}, $2, $${j * 2 + 4}::real[])`).join(', ');
        // another process, such as an approval during the backfill, may have stored some of these words meanwhile,
        // so only the rows stored or replaced here are counted. A stored vector is replaced only if its length differs.
        const [{ stored }] = (await ds.query(
          `WITH inserted AS (
             INSERT INTO search_word_vector AS v (language, word, model, vector) VALUES ${values}
             ON CONFLICT (language, word, model) DO UPDATE SET vector = EXCLUDED.vector
              WHERE array_length(v.vector, 1) <> array_length(EXCLUDED.vector, 1)
             RETURNING 1)
           SELECT count(*)::int AS stored FROM inserted`,
          [language, model, ...batch.flatMap((word, j) => [word, Array.from(result.vectors[j])])]
        )) as { stored: number }[];
        embedded += stored;
        failuresInARow = 0;
      } catch (err) {
        failed += batch.length;
        failuresInARow++;
        logger.error(err, `search word vectors: could not embed ${batch.length} ${language} words`);
      }
    }
  }
  return { embedded, failed };
};

// The words in the text of the revisions the site shows or will show, in each language
const shownWords = async (): Promise<Vocabulary> => {
  const rows = (await dbManager
    .getPublisherDataSource()
    .query(`SELECT language, title, summary FROM revision_metadata WHERE revision_id IN (${REVISIONS_TO_EMBED})`)) as {
    language: string;
    title: string | null;
    summary: string | null;
  }[];
  return vocabulary(rows);
};

export interface WordVectorsBackfillResult {
  model: string;
  // words in the text of the revisions the site shows or will show
  words: number;
  // words embedded in this run
  embedded: number;
  // words that could not be embedded
  failed: number;
  // vectors removed, of words no revision uses any more, or of another model
  removed: number;
}

// Brings search_word_vector up to date with the text of the revisions the site shows or will show, and the model the
// model service is running. It embeds each word with no vector from that model, or with one of another length, then
// removes the vectors of words no revision uses, and, if every word now has one, those of any other model. It skips
// words that are up to date, so it is safe to run again.
export const backfillWordVectors = async ({
  maxFailuresInARow = DEFAULT_MAX_FAILURES_IN_A_ROW
} = {}): Promise<WordVectorsBackfillResult> => {
  const check = await embed('document', [LENGTH_CHECK_WORD], WORDS_TIMEOUT_MS);
  const model = check.model;
  const length = check.vectors[0].length;
  const ds = dbManager.getPublisherDataSource();
  const words = await shownWords();
  const total = LANGUAGES.reduce((sum, language) => sum + (words.get(language)?.size ?? 0), 0);
  logger.info(`search word vectors backfill: ${total} words need vectors from ${model}`);

  const { embedded, failed } = await embedMissing(model, words, maxFailuresInARow, length);

  // the words are read again, so the vectors of a revision approved during the run are kept
  const current = await shownWords();
  const all = LANGUAGES.flatMap((language) => [...(current.get(language) ?? [])].map((word) => ({ language, word })));

  const [{ unused }] = (await ds.query(
    `WITH deleted AS (
       DELETE FROM search_word_vector v
        WHERE NOT EXISTS (
          SELECT 1 FROM unnest($1::text[], $2::text[]) AS w(language, word)
           WHERE w.language = v.language AND w.word = v.word)
       RETURNING 1)
     SELECT count(*)::int AS unused FROM deleted`,
    [all.map((w) => w.language), all.map((w) => w.word)]
  )) as { unused: number }[];

  let oldModel = 0;
  if (failed === 0) {
    const [row] = (await ds.query(
      `WITH deleted AS (DELETE FROM search_word_vector WHERE model <> $1 RETURNING 1)
       SELECT count(*)::int AS removed FROM deleted`,
      [model]
    )) as { removed: number }[];
    oldModel = row.removed;
  }

  return { model, words: total, embedded, failed, removed: unused + oldModel };
};

// Embeds the words of a revision's title and summary that have no vector from the model service's current model.
// Throws if the model service fails.
export const embedRevisionWords = async (revisionId: string): Promise<{ embedded: number; failed: number }> => {
  const model = await modelName(WORDS_TIMEOUT_MS);
  const rows = (await dbManager
    .getPublisherDataSource()
    .query('SELECT language, title, summary FROM revision_metadata WHERE revision_id = $1', [revisionId])) as {
    language: string;
    title: string | null;
    summary: string | null;
  }[];
  return embedMissing(model, await vocabulary(rows));
};

// After a revision is approved, embed its new words, if search by meaning is on. A failure is only logged, as search
// isn't worth blocking a publication for, and the backfill picks up anything missed.
export const wordVectorsOnApproval = async (revisionId: string): Promise<void> => {
  if (!modelServiceConfigured()) return;
  try {
    const { embedded, failed } = await embedRevisionWords(revisionId);
    logger.info(`search word vectors: embedded ${embedded} new words of revision ${revisionId} (${failed} failed)`);
  } catch (err) {
    logger.error(
      err,
      `search word vectors: could not embed revision ${revisionId}'s words, the backfill will try again`
    );
  }
};

const dot = (a: number[], b: number[]): number => {
  let sum = 0;
  for (let i = 0; i < a.length; i++) sum += a[i] * b[i];
  return sum;
};

// The given words that are in the title or summary of a revision the site shows, in the language. The text is
// compared without accents, as wordsOf gives words, by splitting each letter from its accents (NFKD) and dropping the
// combining accents. Words are only letters, so they are safe in a regular expression.
const inShownText = async (language: Language, words: string[]): Promise<Set<string>> => {
  if (words.length === 0) return new Set();
  const rows = (await dbManager.getPublisherDataSource().query(
    `SELECT w FROM unnest($2::text[]) AS w
      WHERE EXISTS (
        SELECT 1 FROM revision_metadata rm
         WHERE rm.revision_id IN (${SHOWN_REVISIONS})
           AND (position('en' in lower(rm.language)) > 0) = ($1 = 'en-GB')
           AND regexp_replace(normalize(concat_ws(' ', rm.title, rm.summary), NFKD), '[\\u0300-\\u036f]', '', 'g')
               ~* ('\\m' || w || '\\M'))`,
    [language, words]
  )) as { w: string }[];
  return new Set(rows.map((r) => r.w));
};

// Gives each result found by meaning alone up to 2 words of its title and summary closest in meaning to a search
// word, best first, leaving out the search's words and the words highlighted in the result. Other results get none.
// Similar words are an extra, so if the vectors can't be read it is logged and each result gets an empty list.
export const addSimilarWords = async (
  locale: Locale,
  model: string,
  keywords: string,
  results: SearchResultDTO[]
): Promise<SearchResultDTO[]> => {
  const language = languageOf(locale);
  const searchWords = wordsOf(keywords).map((w) => w.word);
  const candidates = new Map(
    results
      .filter((result) => result.found_by === 'meaning')
      .map((result) => {
        const exclude = new Set([
          ...searchWords,
          ...(result.matched_words ?? []).flatMap((m) => [plain(m.word), plain(m.searched)])
        ]);
        const words = wordsOf(`${result.title ?? ''} ${result.summary ?? ''}`).filter((w) => !exclude.has(w.word));
        return [result.id, words];
      })
  );
  const lookup = [...new Set([...searchWords, ...[...candidates.values()].flat().map((w) => w.word)])];

  let vectors: Map<string, number[]>;
  let shownSearchWords: Set<string>;
  try {
    const ds = dbManager.getPublisherDataSource();
    const rows =
      searchWords.length === 0 || candidates.size === 0
        ? []
        : ((await ds.query(
            'SELECT word, vector FROM search_word_vector WHERE language = $1 AND model = $2 AND word = ANY($3)',
            [language, model, lookup]
          )) as { word: string; vector: number[] }[]);
    vectors = new Map(rows.map((r) => [r.word, r.vector]));
    shownSearchWords = await inShownText(
      language,
      searchWords.filter((word) => vectors.has(word))
    );
  } catch (err) {
    logger.error(err, 'smart search: could not read the word vectors for similar words');
    return results.map((result) => ({ ...result, similar_words: [] }));
  }

  const searchVectors = searchWords.flatMap((word) => {
    const vector = vectors.get(word);
    return vector && shownSearchWords.has(word) ? [{ word, vector }] : [];
  });

  return results.map((result) => {
    const scored = (candidates.get(result.id) ?? []).flatMap(({ word, text }) => {
      const vector = vectors.get(word);
      if (!vector) return [];
      // a vector of another length, such as one stored before the model changed size under the same name, can't be
      // compared
      const best = searchVectors
        .filter((s) => s.vector.length === vector.length)
        .map((s) => ({ similar_to: s.word, score: dot(vector, s.vector) }))
        .sort((a, b) => b.score - a.score)[0];
      return best && best.score >= config.search.similarWordThreshold ? [{ word: text, ...best }] : [];
    });
    const similar_words: SimilarWord[] = scored
      .sort((a, b) => b.score - a.score)
      .slice(0, SIMILAR_WORDS_PER_RESULT)
      .map(({ word, similar_to }) => ({ word, similar_to }));
    return { ...result, similar_words };
  });
};
