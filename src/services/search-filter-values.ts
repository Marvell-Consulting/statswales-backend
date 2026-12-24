import { dbManager } from '../db/database-manager';
import { DateDimensionTypes, DimensionType } from '../enums/dimension-type';
import { FilterTable, FilterValues } from '../interfaces/filter-table';
import { logger } from '../utils/logger';

import { getFilters } from './consumer-view';
import { addStandardCodes, PlacePair } from './place-matching';
import { REVISIONS_TO_EMBED, shownRevision } from './search-embeddings';

// A copy of each revision's filter values, for smart search's filter value search (SW-1374): a dataset can be found
// by a value, such as "Asthma", that isn't in its title or summary. The values are copied from the revision's filter
// table when it is approved, whether or not the search is on, so they are ready when it is turned on. A failure here
// is only logged, as search isn't worth blocking a publication for, and the backfill job picks up anything missed.

// A filter with more values than this, such as a list of schools, is left out: its values are mostly names that
// would match searches by chance
export const MAX_FILTER_VALUES = 100;

// Geography, date and note filters are in almost every dataset, so matching their values would find too much
const NOT_INDEXED: DimensionType[] = [DimensionType.Geography, ...DateDimensionTypes, DimensionType.NoteCodes];

export interface FilterValueRow {
  language: string;
  fact_table_column: string;
  dimension_name: string;
  reference: string;
  description: string;
}

// The fact table columns whose values are copied: the measure's, and those of the dimensions people search for
export const columnsToIndex = (
  dimensions: { factTableColumn: string; type: DimensionType }[],
  measureColumn?: string | null
): Set<string> => {
  const columns = dimensions.filter((d) => !NOT_INDEXED.includes(d.type)).map((d) => d.factTableColumn);
  return new Set(measureColumn ? [...columns, measureColumn] : columns);
};

const flatten = (values: FilterValues[]): FilterValues[] =>
  values.flatMap((value) => [value, ...flatten(value.children ?? [])]);

// The rows to copy from a revision's filters in one language: every value, parents and children, of the given columns,
// leaving out large filters and values with no description
export const valuesToIndex = (language: string, filters: FilterTable[], columns: Set<string>): FilterValueRow[] =>
  filters
    .filter((filter) => columns.has(filter.factTableColumn))
    .map((filter) => ({ filter, values: flatten(filter.values) }))
    .filter(({ values }) => values.length <= MAX_FILTER_VALUES)
    .flatMap(({ filter, values }) =>
      values
        .filter((value) => value.description?.trim())
        .map((value) => ({
          language,
          fact_table_column: filter.factTableColumn,
          dimension_name: filter.columnName,
          reference: String(value.reference),
          description: value.description.trim()
        }))
    );

// The filter table's languages, and the languages the copies are stored in, as the titles and summaries are
const LANGUAGES = [
  { filterTable: 'en-gb', stored: 'en-GB' },
  { filterTable: 'cy-gb', stored: 'cy-GB' }
];

// The pairs of code and label that stand for a standard place. Values are still copied without them, with no standard
// code, so a mapping that is empty or can't be read is only warned about, so that it gets noticed. A dataset's own
// pairs come last, so that they win over those for every dataset.
export const readPlaceMapping = async (): Promise<PlacePair[]> => {
  try {
    const pairs = (await dbManager.getPublisherDataSource().query(
      `SELECT source_code AS "sourceCode", source_label_en AS "sourceLabelEN",
              only_for_dataset AS "onlyForDataset", standard_code AS "standardCode"
         FROM reference_place_mapping
        ORDER BY only_for_dataset NULLS FIRST`
    )) as PlacePair[];
    if (pairs.length === 0) {
      logger.warn(
        'search filter values: the mapping table is empty, so no standard codes are stored. Run the ' +
          'seed:local-authorities seeder, then the backfill'
      );
    }
    return pairs;
  } catch (err) {
    logger.warn(err as Error, 'search filter values: could not read the mapping, so no standard codes are stored');
    return [];
  }
};

// Copies a revision's filter values, replacing any it had, and returns how many it stored. A revision that has been
// unpublished is left with none. Throws if the values can't be read, leaving the revision's copies as they were. The
// mapping is read here unless the caller has read it already.
export const copyFilterValues = async (revisionId: string, mapping?: PlacePair[]): Promise<number> => {
  const ds = dbManager.getPublisherDataSource();
  const revisions = (await ds.query('SELECT dataset_id FROM revision WHERE id = $1', [revisionId])) as {
    dataset_id: string;
  }[];
  if (revisions.length === 0) return 0;

  const datasetId = revisions[0].dataset_id;
  const dimensions = (await ds.query(
    'SELECT fact_table_column AS "factTableColumn", type FROM dimension WHERE dataset_id = $1',
    [datasetId]
  )) as { factTableColumn: string; type: DimensionType }[];
  const measures = (await ds.query('SELECT fact_table_column FROM measure WHERE dataset_id = $1', [datasetId])) as {
    fact_table_column: string;
  }[];
  const columns = columnsToIndex(dimensions, measures[0]?.fact_table_column);

  const rows: FilterValueRow[] = [];
  if (columns.size > 0) {
    for (const { filterTable, stored } of LANGUAGES) {
      rows.push(...valuesToIndex(stored, await getFilters(revisionId, filterTable), columns));
    }
  }

  // the mapping is read before the transaction, as a failed query inside it would stop the whole copy
  const pairs = rows.length === 0 ? [] : (mapping ?? (await readPlaceMapping()));
  const coded = addStandardCodes(rows, pairs, datasetId);

  return ds.transaction(async (em) => {
    await em.query('DELETE FROM search_filter_value WHERE revision_id = $1', [revisionId]);
    // unpublishing marks the revision before deleting its copies, so if it is marked now its values must not be
    // stored, and if it is marked after this, they are deleted after it
    const live = (await em.query('SELECT 1 FROM revision WHERE id = $1 AND unpublished_at IS NULL', [
      revisionId
    ])) as unknown[];
    if (live.length === 0 || coded.length === 0) return 0;

    const [{ stored }] = (await em.query(
      `WITH inserted AS (
       INSERT INTO search_filter_value
         (revision_id, language, fact_table_column, dimension_name, reference, description, tsv, standard_code)
       SELECT $1, v.language, v.fact_table_column, v.dimension_name, v.reference, v.description,
              to_tsvector(CASE WHEN v.language = 'en-GB' THEN 'english' ELSE 'simple' END::regconfig,
                          unaccent(v.description)),
              -- a place removed since the mapping was read is left out, rather than failing the whole copy
              (SELECT p.code FROM reference_place p WHERE p.code = v.standard_code)
         FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[])
           AS v(language, fact_table_column, dimension_name, reference, description, standard_code)
       ON CONFLICT DO NOTHING
       RETURNING 1)
       SELECT count(*)::int AS stored FROM inserted`,
      [
        revisionId,
        coded.map((r) => r.language),
        coded.map((r) => r.fact_table_column),
        coded.map((r) => r.dimension_name),
        coded.map((r) => r.reference),
        coded.map((r) => r.description),
        coded.map((r) => r.standard_code)
      ]
    )) as { stored: number }[];
    return stored;
  });
};

export const deleteRevisionFilterValues = async (revisionId: string): Promise<void> => {
  await dbManager
    .getPublisherDataSource()
    .query('DELETE FROM search_filter_value WHERE revision_id = $1', [revisionId]);
};

// After a revision is approved, copy its filter values. A scheduled revision is copied too, so it is ready when it is
// published: searches only use the revisions the site shows.
export const filterValuesOnApproval = async (revisionId: string): Promise<void> => {
  try {
    const rows = await copyFilterValues(revisionId);
    logger.info(`search filter values: copied revision ${revisionId}'s filter values (${rows})`);
  } catch (err) {
    logger.error(err, `search filter values: could not copy revision ${revisionId}'s, the backfill will try again`);
  }
};

// After a revision is unpublished, delete its copies, and copy the values of the revision the site falls back to
export const filterValuesOnUnpublish = async (datasetId: string, unpublishedRevisionId: string): Promise<void> => {
  try {
    await deleteRevisionFilterValues(unpublishedRevisionId);
    const fallback = await shownRevision(datasetId);
    if (fallback) await copyFilterValues(fallback);
  } catch (err) {
    logger.error(err, `search filter values: could not update dataset ${datasetId}'s after unpublishing`);
  }
};

const PROGRESS_EVERY = 100;
const DEFAULT_MAX_FAILURES_IN_A_ROW = 5;

export interface FilterValuesBackfillResult {
  // revisions the site shows or will show
  revisions: number;
  // revisions copied in this run, including those with no filter values to copy
  copied: number;
  // revisions whose values could not be copied
  failed: number;
  // revisions whose copies were removed, as the site no longer shows them
  removed: number;
}

// Copies the filter values of every revision the site shows or will show, the same revisions that have embeddings,
// and removes the copies of every other revision. Copying a revision replaces what it had, so it is safe to run again.
// It carries on past a revision that fails, but stops after maxFailuresInARow, as the database is then probably
// unavailable.
export const backfillFilterValues = async ({
  maxFailuresInARow = DEFAULT_MAX_FAILURES_IN_A_ROW
} = {}): Promise<FilterValuesBackfillResult> => {
  const ds = dbManager.getPublisherDataSource();

  const [{ removed }] = (await ds.query(`
    WITH deleted AS (
      DELETE FROM search_filter_value WHERE revision_id NOT IN (${REVISIONS_TO_EMBED}) RETURNING revision_id
    )
    SELECT count(DISTINCT revision_id)::int AS removed FROM deleted
  `)) as { removed: number }[];

  const revisions = ((await ds.query(`${REVISIONS_TO_EMBED} ORDER BY id`)) as { id: string }[]).map((r) => r.id);
  logger.info(`search filter values backfill: ${revisions.length} revisions to copy, ${removed} removed`);

  // read once for the whole run, as it is the same for every revision
  const mapping = await readPlaceMapping();
  let copied = 0;
  let failed = 0;
  let failuresInARow = 0;
  for (const [i, revisionId] of revisions.entries()) {
    try {
      await copyFilterValues(revisionId, mapping);
      copied++;
      failuresInARow = 0;
    } catch (err) {
      failed++;
      failuresInARow++;
      logger.error(err, `search filter values backfill: could not copy revision ${revisionId}'s`);
      if (failuresInARow >= maxFailuresInARow) {
        throw new Error(`search filter values backfill: stopped after ${failuresInARow} failures in a row`);
      }
    }
    if ((i + 1) % PROGRESS_EVERY === 0) {
      logger.info(`search filter values backfill: ${i + 1} of ${revisions.length} done, ${failed} failed`);
    }
  }

  return { revisions: revisions.length, copied, failed, removed };
};
