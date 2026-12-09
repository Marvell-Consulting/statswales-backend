import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import JSZip from 'jszip';

import { dbManager } from '../db/database-manager';
import { logger } from '../utils/logger';

// The Bangor Welsh Lexicon (CC0), committed with its source and checksum in src/resources/search/README.md
export const WELSH_LEXICON_PATH = path.join(__dirname, '../resources/search/lecsicon_cc0.zip');
export const WELSH_LEXICON_SHA256 = 'd8719d81279775aad0832eb5b8a93645b7d49176250d34b648e064c06f043a0e';

const LEXICON_FILE_IN_ZIP = 'lecsicon_cc0.txt';
const BYTE_ORDER_MARK = 0xfeff;
const SOURCE_NAME = 'welsh-word-forms';

// only these parts of speech are worth matching in a search; the rest are short function words
const KEPT_PARTS_OF_SPEECH = new Set(['NOUN', 'PROPN', 'ADJ', 'VERB']);

// the 25.03 release gives about 500,000 word forms, so far fewer means the file is not what we expect
const DEFAULT_MIN_ROWS = 100_000;

// Raise this when the rules for which forms are kept or how they are written change, so the next run loads the
// unchanged file again under the new rules.
export const WORD_FORM_RULES_VERSION = 1;

// 3 parameters per row, well under Postgres's limit of 65,535 parameters per query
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

/**
 * Loads the Welsh word forms into search_word_form, lower case and without accents, as the search columns are
 * built. Forms that are not all letters after that, such as hyphenated ones, are left out.
 *
 * Skips the load if the same file was loaded before under the same rules version. Otherwise replaces every row in one transaction, so searches
 * see either the old word forms or the new ones, and a file with fewer than minRows usable forms changes nothing.
 */
export const loadWelshWordForms = async (
  zipPath: string = WELSH_LEXICON_PATH,
  {
    minRows = DEFAULT_MIN_ROWS,
    rulesVersion = WORD_FORM_RULES_VERSION
  }: { minRows?: number; rulesVersion?: number } = {}
): Promise<LoadResult> => {
  const buffer = fs.readFileSync(zipPath);
  const sha256 = crypto.createHash('sha256').update(buffer).digest('hex');
  const dataSource = dbManager.getPublisherDataSource();

  const alreadyLoaded = async (
    query: (sql: string, params: unknown[]) => Promise<unknown>
  ): Promise<number | undefined> => {
    // loaded already only if this file was loaded under these rules and the table still holds what it gave, in
    // case it was emptied
    const [row] = (await query(
      `SELECT f.sha256, f.rules_version, f.row_count, (SELECT count(*)::int FROM search_word_form) AS current_count
       FROM search_source_file f WHERE f.name = $1`,
      [SOURCE_NAME]
    )) as { sha256: string; rules_version: number; row_count: number; current_count: number }[];
    const same = row?.sha256 === sha256 && row.rules_version === rulesVersion && row.current_count === row.row_count;
    return same ? row.row_count : undefined;
  };

  const loadedRows = await alreadyLoaded((sql, params) => dataSource.query(sql, params));
  if (loadedRows !== undefined) {
    logger.info(`search words: ${zipPath} is already loaded, ${loadedRows} word forms`);
    return { loaded: false, rows: loadedRows };
  }

  const rows = parseWelshLexicon(await textFromZip(buffer, zipPath));

  return dataSource.transaction(async (em) => {
    // one load at a time, in case two replicas start together; then check again, as the other may have loaded it
    await em.query(`SELECT pg_advisory_xact_lock(hashtext('search_word_form'))`);
    const loadedMeanwhile = await alreadyLoaded((sql, params) => em.query(sql, params));
    if (loadedMeanwhile !== undefined) return { loaded: false, rows: loadedMeanwhile };

    await em.query('CREATE TEMP TABLE search_word_form_raw (form text, base text, pos text) ON COMMIT DROP');

    for (let start = 0; start < rows.length; start += INSERT_BATCH_SIZE) {
      const batch = rows.slice(start, start + INSERT_BATCH_SIZE);
      const values = batch.map((_, i) => `($${i * 3 + 1}, $${i * 3 + 2}, $${i * 3 + 3})`).join(', ');
      const params = batch.flatMap((row) => [row.form, row.base, row.pos]);
      await em.query(`INSERT INTO search_word_form_raw (form, base, pos) VALUES ${values}`, params);
    }

    await em.query('DELETE FROM search_word_form');
    await em.query(`
      INSERT INTO search_word_form (form, base, pos)
      SELECT DISTINCT lower(unaccent(form)), lower(unaccent(base)), pos
      FROM search_word_form_raw
      WHERE lower(unaccent(form)) ~ '^[[:alpha:]]+$'
    `);

    const [{ count }] = (await em.query('SELECT count(*)::int AS count FROM search_word_form')) as { count: number }[];
    if (count < minRows) {
      throw new Error(
        `${zipPath} gave only ${count} usable word forms, fewer than ${minRows}. Check the file's format`
      );
    }

    await em.query(
      `INSERT INTO search_source_file (name, sha256, rules_version, row_count, loaded_at)
       VALUES ($1, $2, $3, $4, now())
       ON CONFLICT (name) DO UPDATE SET sha256 = EXCLUDED.sha256, rules_version = EXCLUDED.rules_version,
         row_count = EXCLUDED.row_count, loaded_at = now()`,
      [SOURCE_NAME, sha256, rulesVersion, count]
    );

    logger.info(`search words: loaded ${count} word forms from ${zipPath}`);
    return { loaded: true, rows: count };
  });
};
