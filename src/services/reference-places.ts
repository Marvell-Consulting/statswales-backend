import { readFile } from 'node:fs/promises';
import path from 'node:path';

import { isUUID } from 'class-validator';
import { parse } from 'csv-parse';
import { isValid, parseISO } from 'date-fns';
import { DataSource, In, Not } from 'typeorm';

import { ReferencePlace, ReferencePlaceRowType } from '../entities/reference/reference-place';
import { ReferencePlaceMapping } from '../entities/reference/reference-place-mapping';

export const REFERENCE_DATA_DIR = path.resolve(__dirname, '../resources/reference-data/local-authorities');
export const PLACES_FILE = 'local-authorities.csv';
export const MAPPING_FILE = 'local-authority-mapping.csv';

const PLACE_COLUMNS = ['sort_order', 'code', 'name_en', 'name_cy', 'row_type', 'legacy_code', 'valid_from'] as const;

const MAPPING_COLUMNS = [
  'source_code',
  'source_label_en',
  'standard_code',
  'code_family',
  'match_method',
  'confidence',
  'only_for_dataset'
] as const;

export type ReferencePlaceRow = Pick<
  ReferencePlace,
  'code' | 'nameEN' | 'nameCY' | 'sortOrder' | 'rowType' | 'legacyCode' | 'validFrom'
>;

export type ReferencePlaceMappingRow = Pick<
  ReferencePlaceMapping,
  'sourceCode' | 'sourceLabelEN' | 'onlyForDataset' | 'standardCode' | 'codeFamily' | 'matchMethod' | 'confidence'
>;

export interface ReferenceData {
  places: ReferencePlaceRow[];
  mappings: ReferencePlaceMappingRow[];
}

interface CsvRow<Column extends string> {
  values: Record<Column, string>;
  // says where the row is, to start an error message with
  at: string;
}

async function readCsv<Column extends string>(
  dir: string,
  file: string,
  columns: readonly Column[],
  optional: Column[]
): Promise<CsvRow<Column>[]> {
  const content = await readFile(path.join(dir, file));
  const records: { record: string[]; info: { lines: number } }[] = [];

  try {
    for await (const record of parse(content, { bom: true, skip_empty_lines: true, info: true })) {
      records.push(record);
    }
  } catch (err) {
    throw new Error(`${file}: ${(err as Error).message}`);
  }

  const [header, ...rows] = records;
  const found = header?.record ?? [];
  if (found.length !== columns.length || !columns.every((column) => found.includes(column))) {
    throw new Error(`${file}: expected the columns ${columns.join(', ')}, but found ${found.join(', ')}`);
  }
  // the seeder removes what the files don't list, so an emptied file must not be taken to mean "remove everything"
  if (rows.length === 0) throw new Error(`${file}: has no rows`);

  return rows.map(({ record, info }) => {
    const values = Object.fromEntries(found.map((column, i) => [column, record[i]])) as Record<Column, string>;
    const at = `${file} line ${info.lines}`;
    const empty = columns.find((column) => !optional.includes(column) && values[column].trim() === '');
    if (empty) throw new Error(`${at}: ${empty} is empty`);
    return { values, at };
  });
}

async function readPlaces(dir: string): Promise<ReferencePlaceRow[]> {
  const rows = await readCsv(dir, PLACES_FILE, PLACE_COLUMNS, ['legacy_code']);
  const codes = new Set<string>();

  return rows.map(({ values, at }) => {
    if (codes.has(values.code)) throw new Error(`${at}: code ${values.code} is listed more than once`);
    codes.add(values.code);

    if (!/^\d+$/.test(values.sort_order)) throw new Error(`${at}: sort_order must be a whole number`);
    if (!['council', 'total'].includes(values.row_type)) throw new Error(`${at}: row_type must be council or total`);
    if (!/^\d{4}-\d{2}-\d{2}$/.test(values.valid_from) || !isValid(parseISO(values.valid_from))) {
      throw new Error(`${at}: valid_from must be a date written as YYYY-MM-DD`);
    }

    return {
      code: values.code,
      nameEN: values.name_en,
      nameCY: values.name_cy,
      sortOrder: parseInt(values.sort_order, 10),
      rowType: values.row_type as ReferencePlaceRowType,
      legacyCode: values.legacy_code.trim() || null,
      validFrom: values.valid_from
    };
  });
}

// What makes a mapping row the same row from one run to the next, matching the table's unique constraint.
function mappingKey(row: ReferencePlaceMappingRow): string {
  return JSON.stringify([row.sourceCode, row.sourceLabelEN, row.onlyForDataset]);
}

async function readMappings(dir: string, codes: Set<string>): Promise<ReferencePlaceMappingRow[]> {
  const rows = await readCsv(dir, MAPPING_FILE, MAPPING_COLUMNS, ['only_for_dataset']);
  const keys = new Set<string>();

  return rows.map(({ values, at }) => {
    if (!codes.has(values.standard_code)) {
      throw new Error(`${at}: standard_code ${values.standard_code} is not in ${PLACES_FILE}`);
    }
    const dataset = values.only_for_dataset.trim();
    if (dataset && !isUUID(dataset)) {
      throw new Error(`${at}: only_for_dataset must be a dataset id or empty`);
    }

    const row: ReferencePlaceMappingRow = {
      sourceCode: values.source_code,
      sourceLabelEN: values.source_label_en,
      // lower case, as the database returns it
      onlyForDataset: dataset.toLowerCase() || null,
      standardCode: values.standard_code,
      codeFamily: values.code_family,
      matchMethod: values.match_method,
      confidence: values.confidence
    };

    if (keys.has(mappingKey(row))) {
      throw new Error(`${at}: ${row.sourceCode} "${row.sourceLabelEN}" is mapped more than once`);
    }
    keys.add(mappingKey(row));

    return row;
  });
}

/** Reads and checks both files, and throws on anything wrong with either. */
export async function readReferenceData(dir: string = REFERENCE_DATA_DIR): Promise<ReferenceData> {
  const places = await readPlaces(dir);
  const mappings = await readMappings(dir, new Set(places.map((place) => place.code)));
  return { places, mappings };
}

/**
 * Makes the two reference tables match the files: adds new rows, updates changed ones and removes those the files no
 * longer list. Both files are checked before the database is touched, and the changes are made in one transaction.
 */
export async function seedReferencePlaces(
  ds: DataSource,
  dir: string = REFERENCE_DATA_DIR
): Promise<{ places: number; mappings: number }> {
  const { places, mappings } = await readReferenceData(dir);
  const counts = { places: places.length, mappings: mappings.length };

  await ds.transaction(async (em) => {
    // mapping rows go first, as they point to places
    const wanted = new Set(mappings.map(mappingKey));
    const stale = (await em.find(ReferencePlaceMapping)).filter((row) => !wanted.has(mappingKey(row)));
    if (stale.length) await em.delete(ReferencePlaceMapping, { id: In(stale.map((row) => row.id)) });

    await em.upsert(ReferencePlace, places, { conflictPaths: ['code'], skipUpdateIfNoValuesChanged: true });
    await em.upsert(ReferencePlaceMapping, mappings, {
      conflictPaths: ['sourceCode', 'sourceLabelEN', 'onlyForDataset'],
      skipUpdateIfNoValuesChanged: true
    });

    // by now no mapping row points to a place that isn't listed
    await em.delete(ReferencePlace, { code: Not(In(places.map((place) => place.code))) });
  });

  return counts;
}
