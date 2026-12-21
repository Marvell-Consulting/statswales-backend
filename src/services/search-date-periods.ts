import { format as pgformat } from '@scaleleap/pg-format/lib/pg-format';

import { dbManager } from '../db/database-manager';
import { DateDimensionTypes, DimensionType } from '../enums/dimension-type';
import cy from '../resources/locales/cy.json';
import en from '../resources/locales/en.json';
import { logger } from '../utils/logger';

import { makeCubeSafeString } from './cube-builder';
import { getFilters } from './consumer-view';
import { REVISIONS_TO_EMBED, shownRevision } from './search-embeddings';

// A copy of each revision's date periods, for smart search by year (SW-1374): a search such as "population 2023" can
// be matched to the datasets that have data for 2023. There is one row for each date filter, language and year, so a
// long series, such as monthly data over fifty years, adds only fifty rows. The periods are copied from the revision's
// date lookup tables when it is approved, whether or not the search is on. A failure here is only logged, as search
// isn't worth blocking a publication for, and the backfill job picks up anything missed.

// A row of a date lookup table in the cube: dates as YYYY-MM-DD, and the language as the cube has it
export interface DatePeriodRow {
  reference: string;
  language: string;
  description: string;
  start_date: string;
  end_date: string;
  date_type: string | null;
}

export interface IndexedPeriod {
  language: string;
  year: number;
  reference: string;
  description: string;
  year_long: boolean;
}

// The languages the cube's tables use, and the languages the copies are stored in, as the titles are
const LANGUAGES = [
  { cube: 'en-gb', stored: 'en-GB' },
  { cube: 'cy-gb', stored: 'cy-GB' }
];

// The labels a cube writes in date_type for a rolling year, in each language: from a year format, and from a rolling
// period code such as YE. Read from the locale files, as i18next loads its translations in the background and may not
// have them when the backfill job runs.
const rollingYearLabels = (locale: typeof en): Set<string> =>
  new Set([locale.date_format.year.rolling, locale.date_format.rolling.year_ending.replace('{{date}}', '').trim()]);

const ROLLING_YEAR_LABELS = new Map<string, Set<string>>([
  ['en-GB', rollingYearLabels(en)],
  ['cy-GB', rollingYearLabels(cy as typeof en)]
]);

// The year column is a smallint, and a date outside these years is a mistake in the data
const MIN_YEAR = 1000;
const MAX_YEAR = 9999;

const parseDate = (value: string | null): Date | undefined => {
  const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(value ?? '');
  return match ? new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]))) : undefined;
};

// A period is year-long when it ends a day before its first anniversary
const isYearLong = (start: Date, end: Date): boolean => {
  const anniversary = new Date(start);
  anniversary.setUTCFullYear(start.getUTCFullYear() + 1);
  return end.getTime() === anniversary.getTime() - 24 * 60 * 60 * 1000;
};

// The periods to copy from the rows of one date filter. A year-long period is stored under the year it starts in, and
// a rolling year under the year it ends in, as that is the year its data is up to. A filter with any year-long periods
// stores only those, so a search for 2023 is not matched by a quarter. A filter with none, such as monthly data,
// stores its first period of each year. Each language has one row for each year.
export const periodsToIndex = (rows: DatePeriodRow[]): IndexedPeriod[] => {
  const result: IndexedPeriod[] = [];
  for (const { cube, stored } of LANGUAGES) {
    const rolling = ROLLING_YEAR_LABELS.get(stored) ?? new Set<string>();
    const periods = rows
      // a period with no description or reference can't be shown or matched, so it is left out
      .filter((row) => row.language === cube && row.description !== null && row.reference !== null)
      .map((row) => ({ row, start: parseDate(row.start_date), end: parseDate(row.end_date) }))
      .filter((p): p is { row: DatePeriodRow; start: Date; end: Date } => p.start !== undefined && p.end !== undefined)
      .map((p) => {
        const yearLong = isYearLong(p.start, p.end);
        // date_type holds the translated label the date table was built with (date-matching.ts), not a YearType code
        const isRolling = yearLong && p.row.date_type !== null && rolling.has(p.row.date_type);
        const year = (isRolling ? p.end : p.start).getUTCFullYear();
        return { ...p, yearLong, year };
      })
      .filter((p) => p.year >= MIN_YEAR && p.year <= MAX_YEAR)
      // a period that starts in its stored year comes before one that is stored under the year it ends in, so
      // calendar 2025 is kept rather than the rolling year ending in June 2025
      .sort((a, b) => {
        const startsInYear = (p: { start: Date; year: number }): number =>
          p.start.getUTCFullYear() === p.year ? 0 : 1;
        return startsInYear(a) - startsInYear(b) || a.start.getTime() - b.start.getTime();
      });

    const yearLong = periods.some((p) => p.yearLong);
    const seen = new Set<number>();
    for (const p of periods) {
      if (yearLong && !p.yearLong) continue;
      if (seen.has(p.year)) continue;
      seen.add(p.year);
      result.push({
        language: stored,
        year: p.year,
        reference: String(p.row.reference),
        description: p.row.description,
        year_long: p.yearLong
      });
    }
  }
  return result;
};

interface DatePeriodFilter {
  factTableColumn: string;
  names: Map<string, string>;
  rows: DatePeriodRow[];
}

// Reads the rows of a revision's date lookup table, or none if it has no dates, as a lookup table of an older dataset
// might not
const readDatePeriodRows = async (revisionId: string, column: string): Promise<DatePeriodRow[]> => {
  const cubeDB = dbManager.getCubeDataSource().createQueryRunner();
  try {
    const table = `${makeCubeSafeString(column)}_lookup`;
    const columns = (await cubeDB.query(
      'SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2',
      [revisionId, table]
    )) as { column_name: string }[];
    const names = new Set(columns.map((c) => c.column_name));
    if (!names.has('start_date') || !names.has('end_date') || !names.has('description') || !names.has('language')) {
      return [];
    }
    const referenceColumn = columns.find((c) => c.column_name.toLowerCase() === column.toLowerCase())?.column_name;
    if (!referenceColumn) return [];
    return (await cubeDB.query(
      pgformat(
        `SELECT %I::text AS reference, language, description, start_date::text AS start_date,
                end_date::text AS end_date, ${names.has('date_type') ? 'date_type' : 'NULL::text AS date_type'}
           FROM %I.%I
          WHERE start_date IS NOT NULL AND end_date IS NOT NULL AND description IS NOT NULL AND %I IS NOT NULL`,
        referenceColumn,
        revisionId,
        table,
        referenceColumn
      )
    )) as DatePeriodRow[];
  } finally {
    await cubeDB.release();
  }
};

// Copies a revision's date periods, replacing any it had, and returns how many it stored. A revision that has been
// unpublished is left with none. Throws if the periods can't be read, leaving the revision's copies as they were.
export const copyDatePeriods = async (revisionId: string): Promise<number> => {
  const ds = dbManager.getPublisherDataSource();
  const revisions = (await ds.query('SELECT dataset_id FROM revision WHERE id = $1', [revisionId])) as {
    dataset_id: string;
  }[];
  if (revisions.length === 0) return 0;

  const dimensions = (await ds.query(
    'SELECT fact_table_column AS "factTableColumn", type FROM dimension WHERE dataset_id = $1',
    [revisions[0].dataset_id]
  )) as { factTableColumn: string; type: DimensionType }[];
  const dateColumns = dimensions.filter((d) => DateDimensionTypes.includes(d.type)).map((d) => d.factTableColumn);

  const filters: DatePeriodFilter[] = [];
  if (dateColumns.length > 0) {
    const names = new Map<string, Map<string, string>>();
    for (const { cube, stored } of LANGUAGES) {
      for (const filter of await getFilters(revisionId, cube)) {
        const byLanguage = names.get(filter.factTableColumn) ?? new Map<string, string>();
        byLanguage.set(stored, filter.columnName);
        names.set(filter.factTableColumn, byLanguage);
      }
    }
    for (const column of dateColumns) {
      const rows = await readDatePeriodRows(revisionId, column);
      if (rows.length > 0) filters.push({ factTableColumn: column, names: names.get(column) ?? new Map(), rows });
    }
  }

  const stored = filters.flatMap((filter) =>
    periodsToIndex(filter.rows).map((p) => ({
      ...p,
      fact_table_column: filter.factTableColumn,
      dimension_name: filter.names.get(p.language) ?? filter.factTableColumn
    }))
  );

  return ds.transaction(async (em) => {
    await em.query('DELETE FROM search_date_period WHERE revision_id = $1', [revisionId]);
    // unpublishing marks the revision before deleting its copies, so if it is marked now its periods must not be
    // stored, and if it is marked after this, they are deleted after it
    const live = (await em.query('SELECT 1 FROM revision WHERE id = $1 AND unpublished_at IS NULL', [
      revisionId
    ])) as unknown[];
    if (live.length === 0 || stored.length === 0) return 0;

    const [{ inserted }] = (await em.query(
      `WITH inserted AS (
       INSERT INTO search_date_period
         (revision_id, language, fact_table_column, dimension_name, year, reference, description, year_long)
       SELECT $1, v.language, v.fact_table_column, v.dimension_name, v.year, v.reference, v.description, v.year_long
         FROM unnest($2::text[], $3::text[], $4::text[], $5::smallint[], $6::text[], $7::text[], $8::boolean[])
           AS v(language, fact_table_column, dimension_name, year, reference, description, year_long)
       ON CONFLICT DO NOTHING
       RETURNING 1)
       SELECT count(*)::int AS inserted FROM inserted`,
      [
        revisionId,
        stored.map((r) => r.language),
        stored.map((r) => r.fact_table_column),
        stored.map((r) => r.dimension_name),
        stored.map((r) => r.year),
        stored.map((r) => r.reference),
        stored.map((r) => r.description),
        stored.map((r) => r.year_long)
      ]
    )) as { inserted: number }[];
    return inserted;
  });
};

export const deleteRevisionDatePeriods = async (revisionId: string): Promise<void> => {
  await dbManager.getPublisherDataSource().query('DELETE FROM search_date_period WHERE revision_id = $1', [revisionId]);
};

// After a revision is approved, copy its date periods. A scheduled revision is copied too, so it is ready when it is
// published: searches only use the revisions the site shows.
export const datePeriodsOnApproval = async (revisionId: string): Promise<void> => {
  try {
    const rows = await copyDatePeriods(revisionId);
    logger.info(`search date periods: copied revision ${revisionId}'s date periods (${rows})`);
  } catch (err) {
    logger.error(err, `search date periods: could not copy revision ${revisionId}'s, the backfill will try again`);
  }
};

// After a revision is unpublished, delete its copies, and copy the periods of the revision the site falls back to
export const datePeriodsOnUnpublish = async (datasetId: string, unpublishedRevisionId: string): Promise<void> => {
  try {
    await deleteRevisionDatePeriods(unpublishedRevisionId);
    const fallback = await shownRevision(datasetId);
    if (fallback) await copyDatePeriods(fallback);
  } catch (err) {
    logger.error(err, `search date periods: could not update dataset ${datasetId}'s after unpublishing`);
  }
};

const PROGRESS_EVERY = 100;
const DEFAULT_MAX_FAILURES_IN_A_ROW = 5;

export interface DatePeriodsBackfillResult {
  // revisions the site shows or will show
  revisions: number;
  // revisions copied in this run, including those with no date periods to copy
  copied: number;
  // revisions whose periods could not be copied
  failed: number;
  // revisions whose copies were removed, as the site no longer shows them
  removed: number;
}

// Copies the date periods of every revision the site shows or will show, the same revisions that have embeddings, and
// removes the copies of every other revision. Copying a revision replaces what it had, so it is safe to run again. It
// carries on past a revision that fails, but stops after maxFailuresInARow, as the database is then probably
// unavailable.
export const backfillDatePeriods = async ({
  maxFailuresInARow = DEFAULT_MAX_FAILURES_IN_A_ROW
} = {}): Promise<DatePeriodsBackfillResult> => {
  const ds = dbManager.getPublisherDataSource();

  const [{ removed }] = (await ds.query(`
    WITH deleted AS (
      DELETE FROM search_date_period WHERE revision_id NOT IN (${REVISIONS_TO_EMBED}) RETURNING revision_id
    )
    SELECT count(DISTINCT revision_id)::int AS removed FROM deleted
  `)) as { removed: number }[];

  const revisions = ((await ds.query(`${REVISIONS_TO_EMBED} ORDER BY id`)) as { id: string }[]).map((r) => r.id);
  logger.info(`search date periods backfill: ${revisions.length} revisions to copy, ${removed} removed`);

  let copied = 0;
  let failed = 0;
  let failuresInARow = 0;
  for (const [i, revisionId] of revisions.entries()) {
    try {
      await copyDatePeriods(revisionId);
      copied++;
      failuresInARow = 0;
    } catch (err) {
      failed++;
      failuresInARow++;
      logger.error(err, `search date periods backfill: could not copy revision ${revisionId}'s`);
      if (failuresInARow >= maxFailuresInARow) {
        throw new Error(
          `search date periods backfill: stopped after ${failuresInARow} failures in a row, at ${i + 1} of ` +
            `${revisions.length} revisions (${copied} copied, ${failed} failed, ${removed} removed)`
        );
      }
    }
    if ((i + 1) % PROGRESS_EVERY === 0) {
      logger.info(`search date periods backfill: ${i + 1} of ${revisions.length} done, ${failed} failed`);
    }
  }

  return { revisions: revisions.length, copied, failed, removed };
};
