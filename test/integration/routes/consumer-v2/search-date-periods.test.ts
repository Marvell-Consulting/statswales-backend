import { dbManager } from '../../../../src/db/database-manager';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { FactTableColumnType } from '../../../../src/enums/fact-table-column-type';
import { DimensionType } from '../../../../src/enums/dimension-type';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { LookupRow, seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import {
  backfillDatePeriods,
  copyDatePeriods,
  deleteRevisionDatePeriods,
  datePeriodsOnUnpublish
} from '../../../../src/services/search-date-periods';

jest.mock('../../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

// SW-1374: smart search by year uses a copy of each revision's date periods

const user: User = getTestUser('search date periods test user');
let userGroup = getTestUserGroup('Search Date Periods Test Group');

const DS_POP = '55555555-5555-4555-8555-555555555551';
const REV_POP = '55555555-5555-4555-8555-aaaaaaaaaaa1';
const REV_POP_OLD = '55555555-5555-4555-8555-aaaaaaaaaaa0';
const DS_BUSES = '55555555-5555-4555-8555-555555555552';
const REV_BUSES = '55555555-5555-4555-8555-aaaaaaaaaaa2';

const year = (reference: string, en: string, cy: string, extra: Partial<LookupRow>): LookupRow[] => [
  { reference, description: en, language: 'en', dateType: 'Calendar Year', ...extra },
  { reference, description: cy, language: 'cy', dateType: 'Blwyddyn Galendr', ...extra }
];

const yearRows: LookupRow[] = [
  ...year('2023', '2023', '2023', { startDate: '2023-01-01', endDate: '2023-12-31', sortOrder: 1 }),
  ...year('2024', '2024', '2024', { startDate: '2024-01-01', endDate: '2024-12-31', sortOrder: 2 }),
  // a period with no description, which is left out
  ...year('2025', null as unknown as string, null as unknown as string, {
    startDate: '2025-01-01',
    endDate: '2025-12-31',
    sortOrder: 3
  })
];

const placeRows: LookupRow[] = [
  { reference: 'N', description: 'North', language: 'en', sortOrder: 1 },
  { reference: 'N', description: 'Gogledd', language: 'cy', sortOrder: 1 },
  { reference: 'S', description: 'South', language: 'en', sortOrder: 2 },
  { reference: 'S', description: 'De', language: 'cy', sortOrder: 2 }
];

const factColumns = [
  { name: 'PlaceCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension },
  { name: 'YearCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension },
  { name: 'MeasureCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Measure },
  { name: 'Data', datatype: 'DOUBLE PRECISION', columnType: FactTableColumnType.DataValues },
  { name: 'NoteCode', datatype: 'VARCHAR', columnType: FactTableColumnType.NoteCodes }
];
const rowBuilder = (i: number): unknown[] => [i % 2 ? 'S' : 'N', i < 2 ? '2023' : '2024', 'count', i + 1, null];

const storedPeriods = async (revisionId: string): Promise<string[]> => {
  const rows = (await dbManager
    .getPublisherDataSource()
    .query(
      'SELECT language, dimension_name, year, reference, year_long FROM search_date_period WHERE revision_id = $1 ORDER BY language, year',
      [revisionId]
    )) as { language: string; dimension_name: string; year: number; reference: string; year_long: boolean }[];
  return rows.map((r) => `${r.language} ${r.dimension_name} ${r.year} ${r.reference} ${r.year_long}`);
};

describe('Copying date periods for smart search', () => {
  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();

    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    await seedPublishedDataset({
      user,
      datasetId: DS_POP,
      revisionId: REV_POP,
      dataTableId: '55555555-5555-4555-8555-bbbbbbbbbbb1',
      title: { en: 'Population', cy: 'Poblogaeth' },
      factColumns,
      rowBuilder,
      rowCount: 4,
      dimensions: [
        {
          factTableColumn: 'PlaceCode',
          lookupTableId: 'b1b1b1b1-0000-4000-8000-000000000001',
          name: { en: 'Place', cy: 'Lle' },
          lookupRows: placeRows
        },
        {
          factTableColumn: 'YearCode',
          type: DimensionType.DatePeriod,
          lookupTableId: 'b1b1b1b1-0000-4000-8000-000000000002',
          name: { en: 'Year', cy: 'Blwyddyn' },
          lookupRows: yearRows
        }
      ]
    });
    await seedPublishedDataset({
      user,
      datasetId: DS_BUSES,
      revisionId: REV_BUSES,
      dataTableId: '55555555-5555-4555-8555-bbbbbbbbbbb2',
      title: { en: 'Bus journeys', cy: 'Teithiau bws' },
      factColumns,
      rowBuilder,
      rowCount: 4,
      dimensions: [
        {
          factTableColumn: 'PlaceCode',
          lookupTableId: 'b2b2b2b2-0000-4000-8000-000000000001',
          name: { en: 'Place', cy: 'Lle' },
          lookupRows: placeRows
        },
        {
          // a date filter whose lookup table has no start and end dates
          factTableColumn: 'YearCode',
          type: DimensionType.DatePeriod,
          lookupTableId: 'b2b2b2b2-0000-4000-8000-000000000002',
          name: { en: 'Year', cy: 'Blwyddyn' },
          lookupRows: yearRows.map(({ startDate: _s, endDate: _e, dateType: _t, ...row }) => row)
        }
      ]
    });
  }, 120_000);

  it("copies a revision's year-long date periods in each language, with the filter's name", async () => {
    expect(await copyDatePeriods(REV_POP)).toBe(4);

    const rows = await dbManager
      .getPublisherDataSource()
      .query(
        'SELECT language, dimension_name, year, reference FROM search_date_period WHERE revision_id = $1 ORDER BY language, year',
        [REV_POP]
      );
    expect(rows).toEqual([
      { language: 'cy-GB', dimension_name: 'Blwyddyn', year: 2023, reference: '2023' },
      { language: 'cy-GB', dimension_name: 'Blwyddyn', year: 2024, reference: '2024' },
      { language: 'en-GB', dimension_name: 'Year', year: 2023, reference: '2023' },
      { language: 'en-GB', dimension_name: 'Year', year: 2024, reference: '2024' }
    ]);
  });

  it('copies nothing from a lookup table with no start and end dates', async () => {
    expect(await copyDatePeriods(REV_BUSES)).toBe(0);
    expect(await storedPeriods(REV_BUSES)).toEqual([]);
  });

  it('replaces what was copied before, and deletes the periods when asked', async () => {
    await copyDatePeriods(REV_POP);
    expect(await copyDatePeriods(REV_POP)).toBe(4);
    expect(await storedPeriods(REV_POP)).toHaveLength(4);

    await deleteRevisionDatePeriods(REV_POP);
    expect(await storedPeriods(REV_POP)).toEqual([]);

    expect(await copyDatePeriods(REV_POP)).toBe(4);
  });

  it('copies nothing for a revision that has been unpublished', async () => {
    const ds = dbManager.getPublisherDataSource();
    await ds.query('UPDATE revision SET unpublished_at = now() WHERE id = $1', [REV_POP]);
    try {
      expect(await copyDatePeriods(REV_POP)).toBe(0);
      expect(await storedPeriods(REV_POP)).toEqual([]);
    } finally {
      await ds.query('UPDATE revision SET unpublished_at = NULL WHERE id = $1', [REV_POP]);
      await copyDatePeriods(REV_POP);
    }
  });

  it("on unpublish, deletes the revision's periods and copies those of the revision the site falls back to", async () => {
    const ds = dbManager.getPublisherDataSource();
    // the dataset's revision becomes an older, published one by pointing a second revision at its cube
    await ds.query(
      `INSERT INTO revision (id, dataset_id, revision_index, created_by, approved_at, publish_at, unpublished_at)
       SELECT $2, dataset_id, 0, created_by, approved_at - interval '1 day', publish_at - interval '1 day', NULL
         FROM revision WHERE id = $1`,
      [REV_POP, REV_POP_OLD]
    );
    await ds.query(`ALTER SCHEMA "${REV_POP}" RENAME TO "${REV_POP_OLD}"`);
    await ds.query('UPDATE revision SET unpublished_at = now() WHERE id = $1', [REV_POP]);
    try {
      await datePeriodsOnUnpublish(DS_POP, REV_POP);

      expect(await storedPeriods(REV_POP)).toEqual([]);
      expect(await storedPeriods(REV_POP_OLD)).toContain('en-GB Year 2023 2023 true');
    } finally {
      await ds.query('UPDATE revision SET unpublished_at = NULL WHERE id = $1', [REV_POP]);
      await ds.query(`ALTER SCHEMA "${REV_POP_OLD}" RENAME TO "${REV_POP}"`);
      await ds.query('DELETE FROM revision WHERE id = $1', [REV_POP_OLD]);
      await copyDatePeriods(REV_POP);
    }
  });

  describe('the backfill', () => {
    it('copies the periods of every revision the site shows or will show, and removes the rest', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query('DELETE FROM search_date_period');
      // a stale copy, of a revision that is no longer shown
      await ds.query(
        `INSERT INTO revision (id, dataset_id, revision_index, created_by, approved_at, publish_at, unpublished_at)
         SELECT $2, dataset_id, 0, created_by, approved_at, publish_at - interval '1 day', now()
           FROM revision WHERE id = $1`,
        [REV_POP, REV_POP_OLD]
      );
      await ds.query(
        `INSERT INTO search_date_period (revision_id, language, fact_table_column, dimension_name, year, reference, description, year_long)
         VALUES ($1, 'en-GB', 'YearCode', 'Year', 2000, '2000', '2000', true)`,
        [REV_POP_OLD]
      );
      try {
        const result = await backfillDatePeriods();

        expect(result).toEqual({ revisions: 2, copied: 2, failed: 0, removed: 1 });
        expect(await storedPeriods(REV_POP)).toHaveLength(4);
        expect(await storedPeriods(REV_BUSES)).toEqual([]);
        expect(await storedPeriods(REV_POP_OLD)).toEqual([]);
      } finally {
        await ds.query('DELETE FROM search_date_period WHERE revision_id = $1', [REV_POP_OLD]);
        await ds.query('DELETE FROM revision WHERE id = $1', [REV_POP_OLD]);
      }
    });

    it('stops after the given number of failures in a row', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query(`ALTER SCHEMA "${REV_POP}" RENAME TO "moved-away-pop"`);
      await ds.query(`ALTER SCHEMA "${REV_BUSES}" RENAME TO "moved-away-buses"`);
      try {
        await expect(backfillDatePeriods({ maxFailuresInARow: 2 })).rejects.toThrow(
          'stopped after 2 failures in a row, at 2 of 2 revisions (0 copied, 2 failed, 0 removed)'
        );
      } finally {
        await ds.query(`ALTER SCHEMA "moved-away-pop" RENAME TO "${REV_POP}"`);
        await ds.query(`ALTER SCHEMA "moved-away-buses" RENAME TO "${REV_BUSES}"`);
        await copyDatePeriods(REV_POP);
      }
    });

    it('carries on past a revision whose periods cannot be read, and counts it', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query(`ALTER SCHEMA "${REV_BUSES}" RENAME TO "moved-away"`);
      try {
        const result = await backfillDatePeriods();

        expect(result).toEqual({ revisions: 2, copied: 1, failed: 1, removed: 0 });
        expect(await storedPeriods(REV_POP)).toHaveLength(4);
      } finally {
        await ds.query(`ALTER SCHEMA "moved-away" RENAME TO "${REV_BUSES}"`);
        await copyDatePeriods(REV_BUSES);
      }
    });
  });
});
