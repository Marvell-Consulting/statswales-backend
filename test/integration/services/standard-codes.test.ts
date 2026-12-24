import { dbManager } from '../../../src/db/database-manager';
import { User } from '../../../src/entities/user/user';
import { UserGroup } from '../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../src/entities/user/user-group-role';
import { FactTableColumnType } from '../../../src/enums/fact-table-column-type';
import { GroupRole } from '../../../src/enums/group-role';
import { SearchFilterValueStandardCode1797800000000 } from '../../../src/migrations/1797800000000-search-filter-value-standard-code';
import BlobStorage from '../../../src/services/blob-storage';
import { localAuthorityReport } from '../../../src/services/local-authority-report';
import { seedReferencePlaces } from '../../../src/services/reference-places';
import {
  backfillFilterValues,
  copyFilterValues,
  filterValuesOnApproval
} from '../../../src/services/search-filter-values';
import { logger } from '../../../src/utils/logger';
import { getTestUser, getTestUserGroup } from '../../helpers/get-test-user';
import { ensureWorkerDataSources, resetDatabase } from '../../helpers/reset-database';
import { LookupRow, seedPublishedDataset } from '../../helpers/seed-published-dataset';

jest.mock('../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

const DS_AREAS = '55555555-5555-4555-8555-555555555551';
const REV_AREAS = '55555555-5555-4555-8555-aaaaaaaaaaa1';
// the one dataset the mapping's 1 to 22 codes are for
const DS_SCOPED = '81346d4c-3fb7-4cc1-ab17-f20be07c9b89';
const REV_SCOPED = '55555555-5555-4555-8555-aaaaaaaaaaa2';
const DS_ELSEWHERE = '55555555-5555-4555-8555-555555555553';
const REV_ELSEWHERE = '55555555-5555-4555-8555-aaaaaaaaaaa3';

type Value = [reference: string, en: string, cy: string];

const lookupRows = (values: Value[]): LookupRow[] =>
  values.flatMap(([reference, en, cy], i) => [
    { reference, description: en, language: 'en' as const, sortOrder: i },
    { reference, description: cy, language: 'cy' as const, sortOrder: i }
  ]);

// Seeds a dataset with one lookup dimension for each column given, and facts that use every value
const seedDataset = async (user: User, datasetId: string, revisionId: string, columns: Record<string, Value[]>) => {
  const names = Object.keys(columns);
  const suffix = revisionId.slice(-1);
  await seedPublishedDataset({
    user,
    datasetId,
    revisionId,
    dataTableId: `55555555-5555-4555-8555-bbbbbbbbbbb${suffix}`,
    factColumns: [
      ...names.map((name) => ({ name, datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension })),
      // the cube builder needs these three
      { name: 'MeasureCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Measure },
      { name: 'Data', datatype: 'DOUBLE PRECISION', columnType: FactTableColumnType.DataValues },
      { name: 'NoteCode', datatype: 'VARCHAR', columnType: FactTableColumnType.NoteCodes }
    ],
    rowBuilder: (i) => [...names.map((name) => columns[name][i % columns[name].length][0]), 'count', i, null],
    rowCount: Math.max(...names.map((name) => columns[name].length)),
    dimensions: names.map((name, i) => ({
      factTableColumn: name,
      lookupTableId: `55555555-5555-4555-8555-cccccccccc${suffix}${i}`,
      lookupRows: lookupRows(columns[name])
    }))
  });
};

describe('standard codes on the copied filter values', () => {
  const ds = () => dbManager.getPublisherDataSource();

  const standardCodes = async (revisionId: string): Promise<string[]> => {
    const rows: { language: string; fact_table_column: string; reference: string; standard_code: string | null }[] =
      await ds().query(
        `SELECT language, fact_table_column, reference, standard_code FROM search_filter_value
         WHERE revision_id = $1 ORDER BY language, fact_table_column, reference`,
        [revisionId]
      );
    return rows.map((r) => `${r.language} ${r.fact_table_column} ${r.reference} ${r.standard_code}`);
  };

  const AREA_CODES = [
    'cy-GB Area  681  W06000015',
    'cy-GB Area 512 W06000001',
    'cy-GB Board W06000014 null',
    'cy-GB Board W06000023 null',
    'cy-GB MeasureCode count null',
    'en-GB Area  681  W06000015',
    'en-GB Area 512 W06000001',
    'en-GB Board W06000014 null',
    'en-GB Board W06000023 null',
    'en-GB MeasureCode count null'
  ];
  const NO_CODES = AREA_CODES.map((line) => line.replace(/W06000001$|W06000015$/, 'null'));

  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();

    const group = await ds().getRepository(UserGroup).save(getTestUserGroup('Standard Codes Test Group'));
    const user = getTestUser('standard codes test user');
    user.groupRoles = [UserGroupRole.create({ group, roles: [GroupRole.Editor] })];
    await user.save();

    await seedDataset(user, DS_AREAS, REV_AREAS, {
      Area: [
        ['512', 'Isle of Anglesey', 'Sir Ynys Môn'],
        [' 681 ', ' Cardiff ', 'Caerdydd']
      ],
      // health boards under council codes, one of which shares its name with its council
      Board: [
        ['W06000014', 'Cardiff and Vale', 'Caerdydd a’r Fro'],
        ['W06000023', 'Powys', 'Powys']
      ]
    });
    for (const [datasetId, revisionId] of [
      [DS_SCOPED, REV_SCOPED],
      [DS_ELSEWHERE, REV_ELSEWHERE]
    ]) {
      await seedDataset(user, datasetId, revisionId, { Area: [['12', 'Bridgend', 'Pen-y-bont ar Ogwr']] });
    }
  }, 120_000);

  beforeEach(async () => {
    await seedReferencePlaces(ds());
    await ds().query('DELETE FROM search_filter_value');
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('stores the standard code of each value in both languages, and none for a column that disagrees', async () => {
    await copyFilterValues(REV_AREAS);

    expect(await standardCodes(REV_AREAS)).toEqual(AREA_CODES);
  });

  it('leaves the reference and description as they were published', async () => {
    await copyFilterValues(REV_AREAS);

    const [row] = await ds().query(
      `SELECT reference, description FROM search_filter_value
       WHERE revision_id = $1 AND language = 'en-GB' AND standard_code = 'W06000015'`,
      [REV_AREAS]
    );
    expect(row).toEqual({ reference: ' 681 ', description: 'Cardiff' });
  });

  it("uses a dataset's own pairs in that dataset only", async () => {
    await copyFilterValues(REV_SCOPED);
    await copyFilterValues(REV_ELSEWHERE);

    expect(await standardCodes(REV_SCOPED)).toContain('cy-GB Area 12 W06000013');
    expect(await standardCodes(REV_SCOPED)).toContain('en-GB Area 12 W06000013');
    expect(await standardCodes(REV_ELSEWHERE)).toContain('cy-GB Area 12 null');
    expect(await standardCodes(REV_ELSEWHERE)).toContain('en-GB Area 12 null');
  });

  it('copies the values with no codes, and warns, when the mapping is empty', async () => {
    const warn = jest.spyOn(logger, 'warn');
    await ds().query('DELETE FROM reference_place_mapping');

    await expect(copyFilterValues(REV_AREAS)).resolves.toBe(NO_CODES.length);

    expect(await standardCodes(REV_AREAS)).toEqual(NO_CODES);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('the mapping table is empty'));
  });

  it('copies the values with no codes, and warns, when the mapping cannot be read', async () => {
    const warn = jest.spyOn(logger, 'warn');
    await ds().query('ALTER TABLE reference_place_mapping RENAME TO reference_place_mapping_moved');

    try {
      await expect(copyFilterValues(REV_AREAS)).resolves.toBe(NO_CODES.length);
      expect(await standardCodes(REV_AREAS)).toEqual(NO_CODES);
      expect(warn).toHaveBeenCalledWith(expect.any(Error), expect.stringContaining('could not read the mapping'));
    } finally {
      await ds().query('ALTER TABLE reference_place_mapping_moved RENAME TO reference_place_mapping');
    }
  });

  it('copies on approval even when the mapping cannot be read', async () => {
    const error = jest.spyOn(logger, 'error');
    await ds().query('ALTER TABLE reference_place_mapping RENAME TO reference_place_mapping_moved');

    try {
      await filterValuesOnApproval(REV_AREAS);
      expect(await standardCodes(REV_AREAS)).toEqual(NO_CODES);
      expect(error).not.toHaveBeenCalled();
    } finally {
      await ds().query('ALTER TABLE reference_place_mapping_moved RENAME TO reference_place_mapping');
    }
  });

  it('updates the codes when a revision is copied again', async () => {
    await copyFilterValues(REV_AREAS);
    await ds().query(`UPDATE reference_place_mapping SET standard_code = 'W06000022' WHERE source_code = '681'`);

    await copyFilterValues(REV_AREAS);

    expect(await standardCodes(REV_AREAS)).toContain('en-GB Area  681  W06000022');
    expect(await standardCodes(REV_AREAS)).toContain('cy-GB Area  681  W06000022');
  });

  it('stores no code for a place removed since the mapping was read', async () => {
    const gone = { sourceCode: '512', sourceLabelEN: 'Isle of Anglesey', onlyForDataset: null };

    await expect(copyFilterValues(REV_AREAS, [{ ...gone, standardCode: 'W06000099' }])).resolves.toBe(NO_CODES.length);

    expect(await standardCodes(REV_AREAS)).toEqual(NO_CODES);
  });

  it("sets a value's code to null when its place is deleted", async () => {
    await copyFilterValues(REV_AREAS);
    await ds().query(`DELETE FROM reference_place_mapping WHERE standard_code = 'W06000015'`);

    await ds().query(`DELETE FROM reference_place WHERE code = 'W06000015'`);

    expect(await standardCodes(REV_AREAS)).toContain('en-GB Area  681  null');
    expect(await standardCodes(REV_AREAS)).toContain('en-GB Area 512 W06000001');
  });

  it('fills in the codes of every shown revision in a backfill', async () => {
    await backfillFilterValues();

    expect(await standardCodes(REV_AREAS)).toEqual(AREA_CODES);
    expect(await standardCodes(REV_SCOPED)).toContain('en-GB Area 12 W06000013');
  });

  it('reads the mapping once in a backfill', async () => {
    const warn = jest.spyOn(logger, 'warn');
    await ds().query('DELETE FROM reference_place_mapping');

    await expect(backfillFilterValues()).resolves.toMatchObject({ copied: 3, failed: 0 });

    expect(warn).toHaveBeenCalledTimes(1);
  });

  describe('the report', () => {
    it('counts the columns of the revisions the site shows, as the table has them', async () => {
      await backfillFilterValues();

      const report = await localAuthorityReport();

      expect(report).toContain('3 of the 3 revisions the site shows have copied filter values');
      expect(report).toContain(`${DS_AREAS} Area: maps 2 of 22 councils`);
      expect(report).toContain(`${DS_AREAS} Board: does not map, blanked\n    W06000014 "Cardiff and Vale"`);
      expect(report).toContain(`${DS_SCOPED} Area: maps 1 of 22 councils`);
      expect(report).not.toContain(DS_ELSEWHERE);
      expect(report).not.toContain('MeasureCode');
    });

    it('leaves out scheduled revisions and datasets the site redirects', async () => {
      await backfillFilterValues();
      await ds().query(`UPDATE revision SET publish_at = now() + interval '7 days' WHERE id = $1`, [REV_AREAS]);
      await ds().query(
        `UPDATE dataset SET archived_at = now(), replacement_dataset_id = $2, replacement_auto_redirect = TRUE
         WHERE id = $1`,
        [DS_SCOPED, DS_ELSEWHERE]
      );

      try {
        const report = await localAuthorityReport();

        expect(report).toContain('1 of the 1 revisions the site shows have copied filter values');
        expect(report).not.toContain(DS_AREAS);
        expect(report).not.toContain(DS_SCOPED);
      } finally {
        await ds().query(`UPDATE revision SET publish_at = now() - interval '1 day' WHERE id = $1`, [REV_AREAS]);
        await ds().query(
          `UPDATE dataset SET archived_at = NULL, replacement_dataset_id = NULL, replacement_auto_redirect = FALSE
           WHERE id = $1`,
          [DS_SCOPED]
        );
      }
    });

    it('changes nothing', async () => {
      await copyFilterValues(REV_AREAS);
      await ds().query('UPDATE search_filter_value SET standard_code = NULL');

      await expect(localAuthorityReport()).resolves.toContain(`${DS_AREAS} Area: not up to date`);

      expect(await standardCodes(REV_AREAS)).toEqual(NO_CODES);
    });

    it('gives none when the mapping table is empty', async () => {
      await ds().query('DELETE FROM reference_place_mapping');

      await expect(localAuthorityReport()).resolves.toBeUndefined();
    });
  });

  it('has a migration that can be reverted and run again', async () => {
    const migration = new SearchFilterValueStandardCode1797800000000();
    const queryRunner = ds().createQueryRunner();
    const column = () =>
      queryRunner.query(
        `SELECT is_nullable FROM information_schema.columns
         WHERE table_name = 'search_filter_value' AND column_name = 'standard_code'`
      );
    const onDelete = () =>
      queryRunner.query(
        `SELECT confdeltype, confrelid::regclass::text AS target FROM pg_constraint
         WHERE conname = 'FK_search_filter_value_standard_code'`
      );

    // all inside a transaction that is rolled back, so the other tests keep the column whatever happens
    await queryRunner.startTransaction();
    try {
      await migration.down(queryRunner);
      expect(await column()).toEqual([]);
      expect(await onDelete()).toEqual([]);
      await migration.up(queryRunner);
      expect(await column()).toEqual([{ is_nullable: 'YES' }]);
      // n is SET NULL
      expect(await onDelete()).toEqual([{ confdeltype: 'n', target: 'reference_place' }]);
    } finally {
      await queryRunner.rollbackTransaction();
      await queryRunner.release();
    }
  });
});
