import { ensureWorkerDataSources } from '../../helpers/reset-database';
import { copyReferenceData, removeReferenceDataCopies, replaceLine } from '../../helpers/reference-data-files';
import { dbManager } from '../../../src/db/database-manager';
import { ReferencePlace1797700000000 } from '../../../src/migrations/1797700000000-reference-place';
import { SearchFilterValueStandardCode1797800000000 } from '../../../src/migrations/1797800000000-search-filter-value-standard-code';
import { seedReferencePlaces } from '../../../src/services/reference-places';
import { uuidV4 } from '../../../src/utils/uuid';

const CARDIFF_PLACE = '22,W06000015,Cardiff,Caerdydd,council,552,2009-01-01';
const CARDIFF_PAIR = '552,Cardiff,W06000015,legacy 512-552,code and label,high,';
// CASCADE because copied filter values point to places
const TRUNCATE = 'TRUNCATE TABLE reference_place_mapping, reference_place RESTART IDENTITY CASCADE';

describe('seedReferencePlaces', () => {
  const ds = () => dbManager.getPublisherDataSource();

  const places = () => ds().query('SELECT * FROM reference_place ORDER BY code');
  const mappings = () => ds().query('SELECT * FROM reference_place_mapping ORDER BY id');
  const bothTables = async () => ({ places: await places(), mappings: await mappings() });

  const standardCode = async (code: string, label: string): Promise<string | undefined> => {
    const rows: { standard_code: string }[] = await ds().query(
      `SELECT standard_code FROM reference_place_mapping
       WHERE source_code = $1 AND source_label_en = $2 AND only_for_dataset IS NULL`,
      [code, label]
    );
    return rows[0]?.standard_code;
  };

  const insertMapping = (code: string, dataset: string | null, standard: string) =>
    ds().query(
      `INSERT INTO reference_place_mapping
         (source_code, source_label_en, only_for_dataset, standard_code, code_family, match_method, confidence)
       VALUES ($1, 'Cardiff', $2, $3, 'test', 'test', 'high')`,
      [code, dataset, standard]
    );

  beforeAll(async () => {
    await ensureWorkerDataSources();
  });

  beforeEach(async () => {
    await ds().query(TRUNCATE);
  });

  afterAll(async () => {
    removeReferenceDataCopies();
    await ds().query(TRUNCATE);
  });

  it('fills both tables from the shipped files', async () => {
    await expect(seedReferencePlaces(ds())).resolves.toEqual({ places: 23, mappings: 139 });

    expect(await places()).toHaveLength(23);
    expect(await mappings()).toHaveLength(139);
    expect(await standardCode('552', 'Cardiff')).toBe('W06000015');
    expect(await standardCode('681', 'Cardiff')).toBe('W06000015');
    expect(await standardCode('W06000015', 'W06000015')).toBe('W06000015');
    expect(await standardCode('538', 'The Vale Of Glamorgan')).toBe('W06000014');
    expect(await standardCode('W06000014', 'Cardiff and Vale')).toBeUndefined();
    expect(await standardCode('7A7', 'Powys')).toBeUndefined();
    expect(await standardCode('12', 'Bridgend')).toBeUndefined();

    const [cardiff] = await ds().query(
      `SELECT name_en, name_cy, sort_order, row_type, legacy_code, valid_from::text AS valid_from
       FROM reference_place WHERE code = 'W06000015'`
    );
    expect(cardiff).toEqual({
      name_en: 'Cardiff',
      name_cy: 'Caerdydd',
      sort_order: 22,
      row_type: 'council',
      legacy_code: '552',
      valid_from: '2009-01-01'
    });
  });

  it('leaves identical rows when run twice', async () => {
    await seedReferencePlaces(ds());
    const before = await bothTables();

    await seedReferencePlaces(ds());

    expect(await bothTables()).toEqual(before);
  });

  it('updates a changed row where it is', async () => {
    await seedReferencePlaces(ds());
    const before = await mappings();

    await seedReferencePlaces(
      ds(),
      copyReferenceData({
        places: replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd newydd,council,,2010-01-01'),
        mappings: replaceLine(CARDIFF_PAIR, '552,Cardiff,W06000022,legacy 512-552,code and label,medium,')
      })
    );

    const [cardiff] = await ds().query(`SELECT name_cy, legacy_code FROM reference_place WHERE code = 'W06000015'`);
    expect(cardiff).toEqual({ name_cy: 'Caerdydd newydd', legacy_code: null });
    expect(await standardCode('552', 'Cardiff')).toBe('W06000022');
    expect((await mappings()).map((m: { id: number }) => m.id)).toEqual(before.map((m: { id: number }) => m.id));
  });

  it('removes a mapping row that is no longer in the file', async () => {
    await seedReferencePlaces(ds());

    await seedReferencePlaces(
      ds(),
      copyReferenceData({ mappings: (lines) => lines.filter((line) => line !== CARDIFF_PAIR) })
    );

    expect(await mappings()).toHaveLength(138);
    expect(await standardCode('552', 'Cardiff')).toBeUndefined();
    expect(await places()).toHaveLength(23);
  });

  it('removes a place together with the mapping rows that pointed to it', async () => {
    await seedReferencePlaces(ds());

    await seedReferencePlaces(
      ds(),
      copyReferenceData({
        places: (lines) => lines.filter((line) => line !== CARDIFF_PLACE),
        mappings: (lines) => lines.filter((line) => !line.includes(',W06000015,'))
      })
    );

    expect(await places()).toHaveLength(22);
    const [{ count }] = await ds().query(
      `SELECT count(*)::int AS count FROM reference_place_mapping WHERE standard_code = 'W06000015'`
    );
    expect(count).toBe(0);
  });

  it('changes nothing when a mapping row points to an unknown code', async () => {
    await seedReferencePlaces(ds());
    const before = await bothTables();
    const dir = copyReferenceData({
      places: replaceLine(CARDIFF_PLACE, '22,W06000015,Caerdydd,Caerdydd,council,552,2009-01-01'),
      mappings: replaceLine(CARDIFF_PAIR, '552,Cardiff,W06000099,legacy 512-552,code and label,high,')
    });

    await expect(seedReferencePlaces(ds(), dir)).rejects.toThrow('standard_code W06000099');

    expect(await bothTables()).toEqual(before);
  });

  it('rolls everything back when the database refuses a row part way through', async () => {
    await seedReferencePlaces(ds());
    const before = await bothTables();
    // a removal and a change that would have been made before the refused mapping row
    const dir = copyReferenceData({
      places: replaceLine(CARDIFF_PLACE, '22,W06000015,Caerdydd,Caerdydd,council,552,2009-01-01'),
      mappings: (lines) => [...lines.filter((line) => line !== CARDIFF_PAIR), '999,Cardiff,W06000015,test,test,high,']
    });
    await ds().query(`ALTER TABLE reference_place_mapping ADD CONSTRAINT refuse_999 CHECK (source_code <> '999')`);

    try {
      await expect(seedReferencePlaces(ds(), dir)).rejects.toThrow('refuse_999');
      expect(await bothTables()).toEqual(before);
    } finally {
      await ds().query('ALTER TABLE reference_place_mapping DROP CONSTRAINT refuse_999');
    }
  });

  describe('tables', () => {
    beforeEach(async () => {
      await seedReferencePlaces(ds());
    });

    it('refuse a second row for a pair that has no dataset scope', async () => {
      await expect(insertMapping('552', null, 'W06000015')).rejects.toThrow('UQ_reference_place_mapping_source');
    });

    it('allow the same pair again for one dataset, but only once', async () => {
      const dataset = uuidV4();
      await insertMapping('552', dataset, 'W06000015');
      await expect(insertMapping('552', dataset, 'W06000015')).rejects.toThrow('UQ_reference_place_mapping_source');
    });

    it('refuse a mapping to a code that is not in the list', async () => {
      await expect(insertMapping('999', null, 'W06000099')).rejects.toThrow('FK_reference_place_mapping_standard_code');
    });
  });

  it('has a migration that can be reverted and run again', async () => {
    const migration = new ReferencePlace1797700000000();
    const queryRunner = ds().createQueryRunner();
    const tables = async (): Promise<string[]> => {
      const rows: { tablename: string }[] = await queryRunner.query(
        `SELECT tablename FROM pg_tables
         WHERE schemaname = 'public' AND tablename LIKE 'reference_place%' ORDER BY tablename`
      );
      return rows.map((row) => row.tablename);
    };

    // all inside a transaction that is rolled back, so the other tests keep their tables whatever happens
    await queryRunner.startTransaction();
    try {
      // the later migration that points to these tables is reverted first, as it would be
      await new SearchFilterValueStandardCode1797800000000().down(queryRunner);
      await migration.down(queryRunner);
      expect(await tables()).toEqual([]);
      await migration.up(queryRunner);
      expect(await tables()).toEqual(['reference_place', 'reference_place_mapping']);
    } finally {
      await queryRunner.rollbackTransaction();
      await queryRunner.release();
    }
  });

  it('has entities that match the migration', async () => {
    const pending = await ds().driver.createSchemaBuilder().log();
    const differences = pending.upQueries.map((q) => q.query).filter((q) => q.includes('reference_place'));
    expect(differences).toEqual([]);
  });
});
