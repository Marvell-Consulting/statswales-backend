import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import JSZip from 'jszip';
import { EntityManager } from 'typeorm';

import { dbManager } from '../db/database-manager';
import { logger } from '../utils/logger';

// The Bangor Welsh Lexicon (CC0), committed with its source and checksum in src/resources/search/README.md
export const WELSH_LEXICON_PATH = path.join(__dirname, '../resources/search/lecsicon_cc0.zip');
export const WELSH_LEXICON_SHA256 = 'd8719d81279775aad0832eb5b8a93645b7d49176250d34b648e064c06f043a0e';

// A British English word list from the English Speller Database (previously SCOWL), with its copyright notice in
// esdb_COPYRIGHT.txt. Its source and how it was made are in src/resources/search/README.md.
export const ENGLISH_WORDS_PATH = path.join(__dirname, '../resources/search/esdb_en_gb_60.txt');
export const ENGLISH_WORDS_SHA256 = '965bd9d8544dd31593a3de2d28b0a67257458b4845f9180716078a42c2ddb03e';

const LEXICON_FILE_IN_ZIP = 'lecsicon_cc0.txt';
const BYTE_ORDER_MARK = 0xfeff;

// only these parts of speech are worth matching in a search; the rest are short function words
const KEPT_PARTS_OF_SPEECH = new Set(['NOUN', 'PROPN', 'ADJ', 'VERB']);

// the 25.03 release gives about 500,000 word forms, so far fewer means the file is not what we expect
const DEFAULT_MIN_WORD_FORMS = 100_000;
// the size 60 list gives about 90,000 words
const DEFAULT_MIN_ENGLISH_WORDS = 50_000;

// Raise these when the rules for which words are kept or how they are written change, so the next run loads the
// unchanged file again under the new rules.
export const WORD_FORM_RULES_VERSION = 1;
export const ENGLISH_WORD_RULES_VERSION = 1;

// at most 3 parameters per row, well under Postgres's limit of 65,535 parameters per query
const INSERT_BATCH_SIZE = 5_000;

export interface LexiconRow {
  form: string;
  base: string;
  pos: string;
}

export interface LoadResult {
  loaded: boolean;
  rows: number;
}

const textFromZip = async (buffer: Buffer, zipPath: string): Promise<string> => {
  const zip = await JSZip.loadAsync(buffer);
  const file = zip.file(LEXICON_FILE_IN_ZIP);
  if (!file) throw new Error(`${zipPath} has no ${LEXICON_FILE_IN_ZIP} in it`);
  return file.async('string');
};

export const readWelshLexicon = async (zipPath: string): Promise<string> =>
  textFromZip(fs.readFileSync(zipPath), zipPath);

// Each line is form, base word, part of speech and features, separated by tabs.
export const parseWelshLexicon = (text: string): LexiconRow[] => {
  const rows: LexiconRow[] = [];

  const withoutByteOrderMark = text.charCodeAt(0) === BYTE_ORDER_MARK ? text.slice(1) : text;

  for (const line of withoutByteOrderMark.split(/\r?\n/)) {
    const [form, base, pos] = line.split('\t');
    if (form && base && pos && KEPT_PARTS_OF_SPEECH.has(pos)) {
      rows.push({ form, base, pos });
    }
  }

  return rows;
};

// One word a line
export const parseEnglishWords = (text: string): string[] =>
  text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);

interface SourceFile {
  // the name the load is recorded under in search_source_file
  name: string;
  path: string;
  // the table the source fills, which holds nothing else
  table: string;
  // the columns of the rows read from the file, which go into a temporary table called raw first
  rawColumns: string[];
  // the SQL that fills the table from raw
  fill: string;
  rows: (buffer: Buffer) => Promise<string[][]>;
  minRows: number;
  rulesVersion: number;
  // what the rows are, for messages
  noun: string;
}

/**
 * Loads a source file into its table. Skips the load if the same file was loaded before under the same rules
 * version and the table still holds what it gave. Otherwise replaces every row in one transaction, so searches see
 * either the old rows or the new ones, and a file with fewer than minRows usable rows changes nothing.
 */
const loadSourceFile = async (source: SourceFile): Promise<LoadResult> => {
  const buffer = fs.readFileSync(source.path);
  const sha256 = crypto.createHash('sha256').update(buffer).digest('hex');
  const dataSource = dbManager.getPublisherDataSource();

  const alreadyLoaded = async (
    query: (sql: string, params: unknown[]) => Promise<unknown>
  ): Promise<number | undefined> => {
    // loaded already only if this file was loaded under these rules and the table still holds what it gave, in
    // case it was emptied
    const [row] = (await query(
      `SELECT f.sha256, f.rules_version, f.row_count, (SELECT count(*)::int FROM ${source.table}) AS current_count
       FROM search_source_file f WHERE f.name = $1`,
      [source.name]
    )) as { sha256: string; rules_version: number; row_count: number; current_count: number }[];
    const same =
      row?.sha256 === sha256 && row.rules_version === source.rulesVersion && row.current_count === row.row_count;
    return same ? row.row_count : undefined;
  };

  const loadedRows = await alreadyLoaded((sql, params) => dataSource.query(sql, params));
  if (loadedRows !== undefined) {
    logger.info(`search words: ${source.path} is already loaded, ${loadedRows} ${source.noun}`);
    return { loaded: false, rows: loadedRows };
  }

  const rows = await source.rows(buffer);
  const width = source.rawColumns.length;

  return dataSource.transaction(async (em: EntityManager) => {
    // one load at a time, in case two replicas start together; then check again, as the other may have loaded it
    await em.query(`SELECT pg_advisory_xact_lock(hashtext($1))`, [source.table]);
    const loadedMeanwhile = await alreadyLoaded((sql, params) => em.query(sql, params));
    if (loadedMeanwhile !== undefined) return { loaded: false, rows: loadedMeanwhile };

    await em.query(`CREATE TEMP TABLE raw (${source.rawColumns.map((c) => `${c} text`).join(', ')}) ON COMMIT DROP`);

    for (let start = 0; start < rows.length; start += INSERT_BATCH_SIZE) {
      const batch = rows.slice(start, start + INSERT_BATCH_SIZE);
      const values = batch
        .map((_row, i) => `(${source.rawColumns.map((_column, j) => `$${i * width + j + 1}`).join(', ')})`)
        .join(', ');
      await em.query(`INSERT INTO raw (${source.rawColumns.join(', ')}) VALUES ${values}`, batch.flat());
    }

    await em.query(`DELETE FROM ${source.table}`);
    await em.query(source.fill);

    const [{ count }] = (await em.query(`SELECT count(*)::int AS count FROM ${source.table}`)) as { count: number }[];
    if (count < source.minRows) {
      throw new Error(
        `${source.path} gave only ${count} usable ${source.noun}, fewer than ${source.minRows}. Check the file's format`
      );
    }

    await em.query(
      `INSERT INTO search_source_file (name, sha256, rules_version, row_count, loaded_at)
       VALUES ($1, $2, $3, $4, now())
       ON CONFLICT (name) DO UPDATE SET sha256 = EXCLUDED.sha256, rules_version = EXCLUDED.rules_version,
         row_count = EXCLUDED.row_count, loaded_at = now()`,
      [source.name, sha256, source.rulesVersion, count]
    );

    logger.info(`search words: loaded ${count} ${source.noun} from ${source.path}`);
    return { loaded: true, rows: count };
  });
};

/**
 * Loads the Welsh word forms into search_word_form, lower case and without accents, as the search columns are
 * built. Forms that are not all letters after that, such as hyphenated ones, are left out.
 */
export const loadWelshWordForms = async (
  zipPath: string = WELSH_LEXICON_PATH,
  {
    minRows = DEFAULT_MIN_WORD_FORMS,
    rulesVersion = WORD_FORM_RULES_VERSION
  }: { minRows?: number; rulesVersion?: number } = {}
): Promise<LoadResult> =>
  loadSourceFile({
    name: 'welsh-word-forms',
    path: zipPath,
    table: 'search_word_form',
    rawColumns: ['form', 'base', 'pos'],
    fill: `INSERT INTO search_word_form (form, base, pos)
           SELECT DISTINCT lower(unaccent(form)), lower(unaccent(base)), pos
           FROM raw
           WHERE lower(unaccent(form)) ~ '^[[:alpha:]]+$'`,
    rows: async (buffer) =>
      parseWelshLexicon(await textFromZip(buffer, zipPath)).map((row) => [row.form, row.base, row.pos]),
    minRows,
    rulesVersion,
    noun: 'word forms'
  });

/**
 * Loads the English word list into search_english_word, lower case and without accents. Words that are not all
 * letters after that, such as possessives and abbreviations with dots, are left out. Spelling correction never
 * changes a word in the list.
 */
export const loadEnglishWords = async (
  filePath: string = ENGLISH_WORDS_PATH,
  {
    minRows = DEFAULT_MIN_ENGLISH_WORDS,
    rulesVersion = ENGLISH_WORD_RULES_VERSION
  }: { minRows?: number; rulesVersion?: number } = {}
): Promise<LoadResult> =>
  loadSourceFile({
    name: 'english-words',
    path: filePath,
    table: 'search_english_word',
    rawColumns: ['word'],
    fill: `INSERT INTO search_english_word (word)
           SELECT DISTINCT lower(unaccent(word))
           FROM raw
           WHERE lower(unaccent(word)) ~ '^[[:alpha:]]+$'`,
    rows: async (buffer) => parseEnglishWords(buffer.toString('utf8')).map((word) => [word]),
    minRows,
    rulesVersion,
    noun: 'words'
  });
