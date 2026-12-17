import request from 'supertest';

import app from '../../../../src/app';
import { dbManager } from '../../../../src/db/database-manager';
import { initPassport } from '../../../../src/middleware/passport-auth';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { SearchMode } from '../../../../src/enums/search-mode';
import { FactTableColumnType } from '../../../../src/enums/fact-table-column-type';
import { DimensionType } from '../../../../src/enums/dimension-type';
import { config } from '../../../../src/config';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { LookupRow, seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { embed } from '../../../../src/services/model-service';
import { clearMeaningCache } from '../../../../src/services/search-meaning';
import {
  backfillFilterValues,
  copyFilterValues,
  deleteRevisionFilterValues,
  filterValuesOnUnpublish
} from '../../../../src/services/search-filter-values';

jest.mock('../../../../src/services/blob-storage');
jest.mock('../../../../src/services/model-service', () => ({
  ...jest.requireActual('../../../../src/services/model-service'),
  embed: jest.fn()
}));
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

// SW-1374: smart search finds a dataset by a filter value, such as "Asthma", that isn't in its title or summary

const user: User = getTestUser('search filter values test user');
let userGroup = getTestUserGroup('Search Filter Values Test Group');

const DS_ADMISSIONS = '44444444-4444-4444-8444-444444444441';
const REV_ADMISSIONS = '44444444-4444-4444-8444-aaaaaaaaaaa1';
const REV_ADMISSIONS_OLD = '44444444-4444-4444-8444-aaaaaaaaaaa0';
const DS_PRESCRIPTIONS = '44444444-4444-4444-8444-444444444442';
const REV_PRESCRIPTIONS = '44444444-4444-4444-8444-aaaaaaaaaaa2';
const DS_SCHEDULED = '44444444-4444-4444-8444-444444444443';
const REV_SCHEDULED = '44444444-4444-4444-8444-aaaaaaaaaaa3';
const DS_BUSES = '44444444-4444-4444-8444-444444444444';
const REV_BUSES = '44444444-4444-4444-8444-aaaaaaaaaaa4';

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

const bilingual = (reference: string, en: string, cy: string, extra: Partial<LookupRow> = {}): LookupRow[] => [
  { reference, description: en, language: 'en', ...extra },
  { reference, description: cy, language: 'cy', ...extra }
];

const conditionRows: LookupRow[] = [
  ...bilingual('RESP', 'Respiratory conditions', 'Cyflyrau anadlol', { sortOrder: 1, hierarchy: null }),
  ...bilingual('AST', 'Asthma', 'Asthma', { sortOrder: 1, hierarchy: 'RESP' }),
  ...bilingual('DIAB', 'Diabetes', 'Clefyd y siwgr', { sortOrder: 2, hierarchy: null })
];

// a date filter's values aren't copied, even one that has a word people search for
const periodRows: LookupRow[] = [
  ...bilingual('2025', 'Asthma awareness year 2025', 'Blwyddyn 2025', { sortOrder: 1 }),
  ...bilingual('2026', 'Eczema awareness year 2026', 'Blwyddyn 2026', { sortOrder: 2 })
];

const factColumns = [
  { name: 'ConditionCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension },
  { name: 'PeriodCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension },
  { name: 'MeasureCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Measure },
  { name: 'Data', datatype: 'DOUBLE PRECISION', columnType: FactTableColumnType.DataValues },
  { name: 'NoteCode', datatype: 'VARCHAR', columnType: FactTableColumnType.NoteCodes }
];
const conditionsInData = ['AST', 'DIAB'];
const rowBuilder = (i: number): unknown[] => [conditionsInData[i % 2], i < 2 ? '2025' : '2026', 'count', i + 1, null];

const dimensions = (prefix: string, rows: LookupRow[] = conditionRows) => [
  {
    factTableColumn: 'ConditionCode',
    lookupTableId: `${prefix}-0000-4000-8000-000000000001`,
    name: { en: 'Condition', cy: 'Cyflwr' },
    lookupRows: rows
  },
  {
    factTableColumn: 'PeriodCode',
    type: DimensionType.DatePeriod,
    lookupTableId: `${prefix}-0000-4000-8000-000000000002`,
    name: { en: 'Period', cy: 'Cyfnod' },
    lookupRows: periodRows
  }
];

type FilterMatch = { dimension: string; column: string; reference: string; value: string };
type SearchBody = {
  data: { id: string; found_by?: string; filter_matches?: FilterMatch[] }[];
  count: number;
  searched?: string;
  confidence?: string;
  match_count?: number;
  related_count?: number;
};

const SEARCH_FLAGS = [
  'wordForms',
  'bothLanguages',
  'spelling',
  'languageNotice',
  'filterValues',
  'meaning',
  'matchDetails'
] as const;

const search = async (keywords: string, lang = 'en'): Promise<SearchBody> => {
  const res = await request(app).get('/v2/search').query({ keywords, lang, mode: SearchMode.Smart });
  expect(res.status).toBe(200);
  return res.body as SearchBody;
};

const idsOf = (body: SearchBody): string[] => body.data.map((d) => d.id);

const storedValues = async (revisionId: string): Promise<string[]> => {
  const rows = (await dbManager
    .getPublisherDataSource()
    .query(
      'SELECT language, fact_table_column, reference, description FROM search_filter_value WHERE revision_id = $1 ORDER BY 1, 2, 3',
      [revisionId]
    )) as { language: string; fact_table_column: string; reference: string; description: string }[];
  return rows.map((r) => `${r.language} ${r.fact_table_column} ${r.reference} ${r.description}`);
};

describe('Smart search by filter values', () => {
  let savedSearchConfig: typeof config.search;

  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    await initPassport();

    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    await seedPublishedDataset({
      user,
      datasetId: DS_ADMISSIONS,
      revisionId: REV_ADMISSIONS,
      dataTableId: '44444444-4444-4444-8444-bbbbbbbbbbb1',
      title: { en: 'Hospital admissions by condition', cy: "Derbyniadau i'r ysbyty yn ôl cyflwr" },
      summary: { en: 'Admissions to hospital in Wales', cy: "Derbyniadau i'r ysbyty yng Nghymru" },
      factColumns,
      rowBuilder,
      rowCount: 4,
      dimensions: dimensions('a1a1a1a1')
    });
    await seedPublishedDataset({
      user,
      datasetId: DS_PRESCRIPTIONS,
      revisionId: REV_PRESCRIPTIONS,
      dataTableId: '44444444-4444-4444-8444-bbbbbbbbbbb2',
      title: { en: 'Asthma prescriptions', cy: 'Presgripsiynau asthma' },
      summary: { en: 'Prescriptions dispensed in Wales', cy: 'Presgripsiynau a roddwyd yng Nghymru' }
    });
    await seedPublishedDataset({
      user,
      datasetId: DS_SCHEDULED,
      revisionId: REV_SCHEDULED,
      dataTableId: '44444444-4444-4444-8444-bbbbbbbbbbb3',
      title: { en: 'Clinic visits', cy: 'Ymweliadau clinig' },
      summary: { en: 'Visits to clinics', cy: 'Ymweliadau â chlinigau' },
      publishAt: new Date(Date.now() + 7 * ONE_DAY_MS),
      factColumns,
      rowBuilder,
      rowCount: 4,
      dimensions: dimensions('a3a3a3a3', [
        ...bilingual('AST', 'Eczema', 'Ecsema', { sortOrder: 1 }),
        ...bilingual('DIAB', 'Diabetes', 'Clefyd y siwgr', { sortOrder: 2 })
      ])
    });
    await seedPublishedDataset({
      user,
      datasetId: DS_BUSES,
      revisionId: REV_BUSES,
      dataTableId: '44444444-4444-4444-8444-bbbbbbbbbbb4',
      title: { en: 'Bus journeys', cy: 'Teithiau bws' },
      summary: { en: 'Journeys by bus', cy: 'Teithiau ar fws' }
    });

    for (const revisionId of [REV_ADMISSIONS, REV_PRESCRIPTIONS, REV_SCHEDULED, REV_BUSES]) {
      await copyFilterValues(revisionId);
    }

    savedSearchConfig = { ...config.search };
    for (const flag of SEARCH_FLAGS) config.search[flag] = false;
    config.search.filterValues = true;
    config.search.matchDetails = true;
  }, 120_000);

  afterAll(() => {
    Object.assign(config.search, savedSearchConfig);
  });

  describe('copying the filter values', () => {
    it("copies every value of the measure and of the dimensions people search for, in each language, but not a date filter's", async () => {
      expect(await storedValues(REV_ADMISSIONS)).toEqual([
        'cy-GB ConditionCode AST Asthma',
        'cy-GB ConditionCode DIAB Clefyd y siwgr',
        'cy-GB ConditionCode RESP Cyflyrau anadlol',
        'cy-GB MeasureCode count count',
        'en-GB ConditionCode AST Asthma',
        'en-GB ConditionCode DIAB Diabetes',
        'en-GB ConditionCode RESP Respiratory conditions',
        'en-GB MeasureCode count count'
      ]);
    });

    it('copies the values of a scheduled revision, so they are ready when it is published', async () => {
      expect(await storedValues(REV_SCHEDULED)).toContain('en-GB ConditionCode AST Eczema');
    });

    it('copies nothing for a dataset with no filters people search for', async () => {
      expect(await storedValues(REV_PRESCRIPTIONS)).toEqual([]);
    });

    it('replaces what was copied before, and deletes the values when asked', async () => {
      await copyFilterValues(REV_ADMISSIONS);
      expect(await storedValues(REV_ADMISSIONS)).toHaveLength(8);

      await deleteRevisionFilterValues(REV_ADMISSIONS);
      expect(await storedValues(REV_ADMISSIONS)).toEqual([]);

      await copyFilterValues(REV_ADMISSIONS);
      expect(await storedValues(REV_ADMISSIONS)).toHaveLength(8);
    });

    it('copies nothing for a revision that has been unpublished', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query('UPDATE revision SET unpublished_at = now() WHERE id = $1', [REV_ADMISSIONS]);
      try {
        await copyFilterValues(REV_ADMISSIONS);
        expect(await storedValues(REV_ADMISSIONS)).toEqual([]);
      } finally {
        await ds.query('UPDATE revision SET unpublished_at = NULL WHERE id = $1', [REV_ADMISSIONS]);
        await copyFilterValues(REV_ADMISSIONS);
      }
    });

    it("on unpublish, deletes the revision's values and copies those of the revision the site falls back to", async () => {
      const ds = dbManager.getPublisherDataSource();
      // the admissions dataset's revision becomes an older, published one by pointing a second revision at its cube
      await ds.query(
        `INSERT INTO revision (id, dataset_id, revision_index, created_by, approved_at, publish_at, unpublished_at)
         SELECT $2, dataset_id, 0, created_by, approved_at - interval '1 day', publish_at - interval '1 day', NULL
           FROM revision WHERE id = $1`,
        [REV_ADMISSIONS, REV_ADMISSIONS_OLD]
      );
      await ds.query(`ALTER SCHEMA "${REV_ADMISSIONS}" RENAME TO "${REV_ADMISSIONS_OLD}"`);
      await ds.query('UPDATE revision SET unpublished_at = now() WHERE id = $1', [REV_ADMISSIONS]);
      try {
        await filterValuesOnUnpublish(DS_ADMISSIONS, REV_ADMISSIONS);

        expect(await storedValues(REV_ADMISSIONS)).toEqual([]);
        expect(await storedValues(REV_ADMISSIONS_OLD)).toContain('en-GB ConditionCode AST Asthma');
      } finally {
        await ds.query('UPDATE revision SET unpublished_at = NULL WHERE id = $1', [REV_ADMISSIONS]);
        await ds.query(`ALTER SCHEMA "${REV_ADMISSIONS_OLD}" RENAME TO "${REV_ADMISSIONS}"`);
        await ds.query('DELETE FROM revision WHERE id = $1', [REV_ADMISSIONS_OLD]);
        await copyFilterValues(REV_ADMISSIONS);
      }
    });
  });

  describe('the backfill', () => {
    it('copies the values of every revision the site shows or will show, and removes the rest', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query('DELETE FROM search_filter_value');
      // a stale copy, of a revision that is no longer shown
      await ds.query(
        `INSERT INTO revision (id, dataset_id, revision_index, created_by, approved_at, publish_at, unpublished_at)
         SELECT $2, dataset_id, 0, created_by, approved_at, publish_at - interval '1 day', now()
           FROM revision WHERE id = $1`,
        [REV_ADMISSIONS, REV_ADMISSIONS_OLD]
      );
      await ds.query(
        `INSERT INTO search_filter_value (revision_id, language, fact_table_column, dimension_name, reference, description, tsv)
         VALUES ($1, 'en-GB', 'ConditionCode', 'Condition', 'OLD', 'Old value', to_tsvector('english', 'Old value'))`,
        [REV_ADMISSIONS_OLD]
      );
      try {
        const result = await backfillFilterValues();

        expect(result).toEqual({ revisions: 4, copied: 4, failed: 0, removed: 1 });
        expect(await storedValues(REV_ADMISSIONS)).toHaveLength(8);
        expect(await storedValues(REV_SCHEDULED)).toContain('en-GB ConditionCode AST Eczema');
        expect(await storedValues(REV_ADMISSIONS_OLD)).toEqual([]);
      } finally {
        await ds.query('DELETE FROM search_filter_value WHERE revision_id = $1', [REV_ADMISSIONS_OLD]);
        await ds.query('DELETE FROM revision WHERE id = $1', [REV_ADMISSIONS_OLD]);
      }
    });

    it('stops after the given number of failures in a row', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query(`ALTER SCHEMA "${REV_ADMISSIONS}" RENAME TO "moved-away"`);
      try {
        await expect(backfillFilterValues({ maxFailuresInARow: 1 })).rejects.toThrow(
          'stopped after 1 failures in a row'
        );
      } finally {
        await ds.query(`ALTER SCHEMA "moved-away" RENAME TO "${REV_ADMISSIONS}"`);
        await copyFilterValues(REV_ADMISSIONS);
      }
    });

    it('carries on past a revision whose values cannot be read, and counts it', async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query(`ALTER SCHEMA "${REV_SCHEDULED}" RENAME TO "moved-away"`);
      try {
        const result = await backfillFilterValues();

        expect(result).toEqual({ revisions: 4, copied: 3, failed: 1, removed: 0 });
        expect(await storedValues(REV_ADMISSIONS)).toHaveLength(8);
      } finally {
        await ds.query(`ALTER SCHEMA "moved-away" RENAME TO "${REV_SCHEDULED}"`);
        await copyFilterValues(REV_SCHEDULED);
      }
    });
  });

  describe('searching', () => {
    it('finds a dataset by a filter value, after the datasets that have the words, and gives the value', async () => {
      const body = await search('asthma');

      expect(idsOf(body)).toEqual([DS_PRESCRIPTIONS, DS_ADMISSIONS]);
      expect(body.data.map((d) => d.found_by)).toEqual(['words', 'filter']);
      expect(body.data[1].filter_matches).toEqual([
        { dimension: 'Condition', column: 'ConditionCode', reference: 'AST', value: 'Asthma' }
      ]);
      expect(body.count).toBe(2);
      expect(body.match_count).toBe(2);
      expect(body.related_count).toBe(0);
      expect(body.confidence).toBeUndefined();
    });

    it('finds nothing by filter value when filter values are off', async () => {
      config.search.filterValues = false;
      try {
        expect(idsOf(await search('asthma'))).toEqual([DS_PRESCRIPTIONS]);
      } finally {
        config.search.filterValues = true;
      }
    });

    it('matches a value by its stem', async () => {
      expect(idsOf(await search('respiratory condition'))).toEqual([DS_ADMISSIONS]);
    });

    it('does not match a value that has only some of the words', async () => {
      expect(idsOf(await search('asthma diabetes'))).toEqual([]);
    });

    it('does not find a dataset by the values of its date filter', async () => {
      expect(idsOf(await search('awareness'))).toEqual([]);
    });

    it('does not find a dataset by the values of a revision the site does not show yet', async () => {
      expect(idsOf(await search('eczema'))).toEqual([]);
    });

    it('finds a dataset by a Welsh filter value in Welsh', async () => {
      const body = await search('siwgr', 'cy');

      expect(idsOf(body)).toEqual([DS_ADMISSIONS]);
      expect(body.data[0].filter_matches).toEqual([
        { dimension: 'Cyflwr', column: 'ConditionCode', reference: 'DIAB', value: 'Clefyd y siwgr' }
      ]);
    });

    it('does not match an English value in Welsh', async () => {
      expect(idsOf(await search('diabetes', 'cy'))).toEqual([]);
    });

    it('gives a dataset that has the words its matching filter values too', async () => {
      // the title has "condition", and so does a filter value
      const body = await search('conditions');

      expect(idsOf(body)).toEqual([DS_ADMISSIONS]);
      expect(body.data[0].found_by).toBe('words');
      expect(body.data[0].filter_matches).toEqual([
        { dimension: 'Condition', column: 'ConditionCode', reference: 'RESP', value: 'Respiratory conditions' }
      ]);
    });

    it('gives no filter matches to the results of a search in quotes, as it does not search filter values', async () => {
      const body = await search('"asthma"');

      expect(idsOf(body)).toEqual([DS_PRESCRIPTIONS]);
      expect(body.data[0]).not.toHaveProperty('filter_matches');
    });

    it('says how many values it stored', async () => {
      expect(await copyFilterValues(REV_ADMISSIONS)).toBe((await storedValues(REV_ADMISSIONS)).length);
    });

    it('gives a dataset with no matching filter values none', async () => {
      const body = await search('asthma');

      expect(body.data[0].filter_matches).toEqual([]);
    });

    it('does not correct the spelling of a search a filter value matches', async () => {
      config.search.spelling = true;
      try {
        const body = await search('diabetes');

        expect(idsOf(body)).toEqual([DS_ADMISSIONS]);
        expect(body.searched).toBeUndefined();
      } finally {
        config.search.spelling = false;
      }
    });

    describe('with search by meaning on', () => {
      beforeAll(async () => {
        config.search.meaning = true;
        config.search.modelServiceUrl = 'https://model.test';
        // the made-up vectors score far below a real model's, so these tests need no minimum score or margin
        config.search.relatedMinScoreEnglish = 0;
        config.search.relatedMinMarginEnglish = -Infinity;
        jest.mocked(embed).mockResolvedValue({ model: 'model-a', vectors: [Float32Array.from([1, 0])] });
        const ds = dbManager.getPublisherDataSource();
        for (const [revisionId, vector] of [
          [REV_ADMISSIONS, [1, 0]],
          [REV_BUSES, [0.5, 0.5]]
        ] as const) {
          await ds.query(
            `INSERT INTO search_embedding (revision_id, language, model, text_hash, vector) VALUES ($1, 'en-GB', 'model-a', 'h', $2)`,
            [revisionId, vector]
          );
        }
      });

      afterAll(async () => {
        config.search.meaning = false;
        config.search.modelServiceUrl = savedSearchConfig.modelServiceUrl;
        config.search.relatedMinScoreEnglish = savedSearchConfig.relatedMinScoreEnglish;
        config.search.relatedMinMarginEnglish = savedSearchConfig.relatedMinMarginEnglish;
        await dbManager.getPublisherDataSource().query('DELETE FROM search_embedding');
        clearMeaningCache();
      });

      it('puts the word matches first, then the filter matches, then the datasets found by meaning', async () => {
        const body = await search('asthma');

        expect(idsOf(body)).toEqual([DS_PRESCRIPTIONS, DS_ADMISSIONS, DS_BUSES]);
        expect(body.data.map((d) => d.found_by)).toEqual(['words', 'filter', 'meaning']);
        expect(body.match_count).toBe(2);
        expect(body.related_count).toBe(1);
        expect(body.confidence).toBe('match');
      });

      it('says a search that only filter values match is a match, not only related', async () => {
        const body = await search('diabetes');

        expect(idsOf(body)).toEqual([DS_ADMISSIONS, DS_BUSES]);
        expect(body.confidence).toBe('match');
        expect(body.match_count).toBe(1);
      });
    });
  });
});
