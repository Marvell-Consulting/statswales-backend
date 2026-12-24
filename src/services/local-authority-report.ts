// Says how well the copied filter values of the revisions the site shows map to the Welsh local authorities: which
// columns of council codes hold all the councils, which hold some, and which the disagreement check blanks. It only
// reads. The check is repeated here, as the table only shows a null code and not why.

import { dbManager } from '../db/database-manager';
import { Locale } from '../enums/locale';

import { CodedValue, matchColumn, PlacePair, placeLookup } from './place-matching';
import { SHOWN_REVISIONS } from './search-embeddings';
import { readPlaceMapping } from './search-filter-values';

// A column with this many values is a list of councils, with perhaps totals and regions. Smaller and larger columns
// that hold council codes are counted apart, so that the lists are the same ones as when the mapping was made.
const LIST_MIN_VALUES = 15;
const LIST_MAX_VALUES = 40;

// An English row of the copied filter values
export interface ReportValue extends CodedValue {
  datasetId: string;
  column: string;
  standardCode: string | null;
}

// stale means the stored codes are not what the mapping gives now
export type ColumnStatus = 'full' | 'partial' | 'blanked' | 'stale';

export interface ReportColumn {
  datasetId: string;
  column: string;
  status: ColumnStatus;
  // how many councils the column's stored codes stand for
  councils: number;
  disagreeing: CodedValue[];
}

export interface LocalAuthorityReport {
  // columns that hold council codes, with as many values as a list of councils has
  lists: ReportColumn[];
  // the other columns that hold council codes
  otherColumns: ReportColumn[];
  // columns that hold no council codes, but have a code the mapping knows under a label it doesn't, by chance
  blankedByChance: ReportColumn[];
}

export const buildReport = (
  values: ReportValue[],
  mapping: PlacePair[],
  councils: Set<string>
): LocalAuthorityReport => {
  const columns = new Map<string, ReportValue[]>();
  for (const value of values) {
    const key = JSON.stringify([value.datasetId, value.column]);
    const column = columns.get(key) ?? [];
    column.push(value);
    columns.set(key, column);
  }

  const report: LocalAuthorityReport = { lists: [], otherColumns: [], blankedByChance: [] };
  for (const column of columns.values()) {
    const { datasetId, column: name } = column[0];
    const lookup = placeLookup(mapping, datasetId);
    const { disagreeing, standardCodes } = matchColumn(column, lookup);
    const stored = new Set(column.map((v) => v.standardCode).filter((code) => code && councils.has(code)));
    const holdsCouncils =
      stored.size > 0 ||
      column.some((v) => councils.has(lookup.get(v.reference.trim())?.get(v.description.trim()) ?? ''));
    const stale = column.some((v) => v.standardCode !== (standardCodes.get(v.reference) ?? null));

    let status: ColumnStatus = stored.size === councils.size ? 'full' : 'partial';
    if (disagreeing.length) status = 'blanked';
    if (stale) status = 'stale';

    const result: ReportColumn = {
      datasetId,
      column: name,
      status,
      councils: stored.size,
      disagreeing: disagreeing.map(({ reference, description }) => ({ reference, description }))
    };
    if (holdsCouncils) {
      const isList = column.length >= LIST_MIN_VALUES && column.length <= LIST_MAX_VALUES;
      (isList ? report.lists : report.otherColumns).push(result);
    } else if (disagreeing.length) {
      report.blankedByChance.push(result);
    }
  }
  return report;
};

export interface RevisionCounts {
  // the revisions the site shows, and how many of them have copied filter values
  shown: number;
  copied: number;
}

const totals = (title: string, columns: ReportColumn[]): string[] => {
  const count = (status: ColumnStatus): number => columns.filter((c) => c.status === status).length;
  return [
    `${title}: ${columns.length}`,
    `  maps cleanly, all 22 councils: ${count('full')}`,
    `  maps some councils only: ${count('partial')}`,
    `  does not map, blanked by the disagreement check: ${count('blanked')}`,
    `  not up to date: ${count('stale')}`
  ];
};

const describeColumn = ({ datasetId, column, status, councils, disagreeing }: ReportColumn): string[] => {
  const result = {
    full: 'maps cleanly',
    partial: `maps ${councils} of 22 councils`,
    blanked: 'does not map, blanked',
    stale: 'not up to date'
  }[status];
  return [
    `${datasetId} ${column}: ${result}`,
    ...disagreeing.map(({ reference, description }) => `    ${reference} "${description}"`)
  ];
};

export const formatReport = (report: LocalAuthorityReport, { shown, copied }: RevisionCounts): string => {
  const { lists, otherColumns, blankedByChance } = report;
  // some revisions have nothing to copy, so only none at all suggests the backfill has not run
  const needsBackfill = copied === 0 || [...lists, ...otherColumns].some((c) => c.status === 'stale');

  return [
    'Welsh local authorities in the copied filter values',
    `${copied} of the ${shown} revisions the site shows have copied filter values`,
    ...(needsBackfill
      ? [
          'The copies are not filled in with the current mapping. Run npm run search:backfill-filter-values, then this ' +
            'report again.'
        ]
      : []),
    '',
    ...totals(`Council lists (hold council codes, ${LIST_MIN_VALUES} to ${LIST_MAX_VALUES} values)`, lists),
    '',
    ...totals(
      `Other columns holding council codes (fewer than ${LIST_MIN_VALUES} values or more than ${LIST_MAX_VALUES})`,
      otherColumns
    ),
    '',
    'Council lists',
    ...lists.flatMap(describeColumn),
    '',
    'Other columns holding council codes',
    ...otherColumns.flatMap(describeColumn),
    '',
    `Columns blanked that hold no council codes, not counted above: ${blankedByChance.length}`,
    ...blankedByChance.flatMap(describeColumn)
  ].join('\n');
};

// The report on the live table, or none if the mapping table is empty or can't be read, as there is then nothing to
// compare the table with
export const localAuthorityReport = async (): Promise<string | undefined> => {
  const mapping = await readPlaceMapping();
  if (mapping.length === 0) return undefined;

  const ds = dbManager.getPublisherDataSource();
  const councils = (await ds.query(`SELECT code FROM reference_place WHERE row_type = 'council'`)) as {
    code: string;
  }[];

  // the revisions the site shows, leaving out what a search leaves out: datasets not yet published, and archived ones
  // that redirect to a replacement
  const shownRevisions = `
    SELECT r.id, r.dataset_id FROM revision r JOIN dataset d ON d.id = r.dataset_id
     WHERE r.id IN (${SHOWN_REVISIONS}) AND d.first_published_at < now()
       AND NOT (d.archived_at IS NOT NULL AND d.replacement_dataset_id IS NOT NULL
                AND d.replacement_auto_redirect = TRUE)`;

  const [counts] = (await ds.query(`
    SELECT count(*)::int AS shown,
           count(*) FILTER (WHERE EXISTS (SELECT 1 FROM search_filter_value v WHERE v.revision_id = s.id))::int
             AS copied
      FROM (${shownRevisions}) s
  `)) as RevisionCounts[];

  const values = (await ds.query(
    `SELECT s.dataset_id AS "datasetId", v.fact_table_column AS "column", v.reference, v.description,
            v.standard_code AS "standardCode"
       FROM search_filter_value v
       JOIN (${shownRevisions}) s ON s.id = v.revision_id
      WHERE v.language = $1
      ORDER BY s.dataset_id, v.fact_table_column, v.reference`,
    [Locale.EnglishGb]
  )) as ReportValue[];

  return formatReport(buildReport(values, mapping, new Set(councils.map((c) => c.code))), counts);
};
