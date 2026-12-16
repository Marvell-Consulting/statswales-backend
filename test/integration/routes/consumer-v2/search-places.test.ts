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
import { config } from '../../../../src/config';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { LookupRow, seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { copyFilterValues } from '../../../../src/services/search-filter-values';
import { PublishedDatasetRepository } from '../../../../src/repositories/published-dataset';

jest.mock('../../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

// SW-1374: a search for a subject in a place, such as "Annual Population Survey Powys", also matches the datasets with
// the subject in their title or summary and the place as a filter value

const user: User = getTestUser('search places test user');
let userGroup = getTestUserGroup('Search Places Test Group');

const DS_ACTIVITY = '55555555-5555-4555-8555-555555555551';
const DS_METHODS = '55555555-5555-4555-8555-555555555552';
const DS_HEALTH = '55555555-5555-4555-8555-555555555553';
const DS_POWYS = '55555555-5555-4555-8555-555555555554';
const DS_BUSES = '55555555-5555-4555-8555-555555555555';

const bilingual = (reference: string, en: string, cy: string, sortOrder: number): LookupRow[] => [
  { reference, description: en, language: 'en', sortOrder },
  { reference, description: cy, language: 'cy', sortOrder }
];

const councilRows: LookupRow[] = [
  ...bilingual('W92', 'Wales', 'Cymru', 1),
  ...bilingual('W23', 'Powys', 'Powys', 2),
  ...bilingual('W15', 'Cardiff', 'Caerdydd', 3)
];
// Powys is only part of this filter's value, so a search for Powys doesn't find it through it
const healthBoardRows: LookupRow[] = [
  ...bilingual('W7B', 'Powys Teaching Health Board', 'Bwrdd Iechyd Addysgu Powys', 1),
  ...bilingual('W7C', 'Hywel Dda University Health Board', 'Bwrdd Iechyd Prifysgol Hywel Dda', 2)
];

const factColumns = [
  { name: 'AreaCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Dimension },
  { name: 'MeasureCode', datatype: 'VARCHAR', columnType: FactTableColumnType.Measure },
  { name: 'Data', datatype: 'DOUBLE PRECISION', columnType: FactTableColumnType.DataValues },
  { name: 'NoteCode', datatype: 'VARCHAR', columnType: FactTableColumnType.NoteCodes }
];

const withAreas = (prefix: string, name: { en: string; cy: string }, rows: LookupRow[]) => {
  const codes = [...new Set(rows.map((row) => String(row.reference)))];
  return {
    factColumns,
    rowBuilder: (i: number): unknown[] => [codes[i], 'count', i + 1, null],
    rowCount: codes.length,
    dimensions: [
      { factTableColumn: 'AreaCode', lookupTableId: `${prefix}-0000-4000-8000-000000000001`, name, lookupRows: rows }
    ]
  };
};

type FilterMatch = { dimension: string; value: string };
type SearchBody = {
  data: { id: string; found_by?: string; filter_matches?: FilterMatch[]; matched_words?: { word: string }[] }[];
  count: number;
  match_count?: number;
};

const SEARCH_FLAGS = [
  'wordForms',
  'bothLanguages',
  'spelling',
  'languageNotice',
  'filterValues',
  'meaning',
  'matchDetails',
  'places'
] as const;

const search = async (keywords: string, lang = 'en'): Promise<SearchBody> => {
  const res = await request(app).get('/v2/search').query({ keywords, lang, mode: SearchMode.Smart });
  expect(res.status).toBe(200);
  return res.body as SearchBody;
};

const idsOf = (body: SearchBody): string[] => body.data.map((d) => d.id);
const resultFor = (body: SearchBody, id: string) => body.data.find((d) => d.id === id);

describe('Smart search for a subject in a place', () => {
  let savedSearchConfig: typeof config.search;

  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    await initPassport();
    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    const seeds = [
      {
        datasetId: DS_ACTIVITY,
        title: {
          en: 'Annual Population Survey: economic activity',
          cy: "Arolwg Blynyddol o'r Boblogaeth: gweithgarwch"
        },
        summary: { en: 'People in work', cy: 'Pobl mewn gwaith' },
        ...withAreas('b1b1b1b1', { en: 'Area', cy: 'Ardal' }, councilRows)
      },
      {
        datasetId: DS_METHODS,
        title: { en: 'Annual Population Survey: methods', cy: "Arolwg Blynyddol o'r Boblogaeth: dulliau" },
        summary: { en: 'How the survey is run', cy: "Sut mae'r arolwg yn cael ei gynnal" }
      },
      {
        datasetId: DS_HEALTH,
        title: { en: 'Annual Population Survey: health', cy: "Arolwg Blynyddol o'r Boblogaeth: iechyd" },
        summary: { en: 'Health of people in work', cy: 'Iechyd pobl mewn gwaith' },
        ...withAreas('b3b3b3b3', { en: 'Health board', cy: 'Bwrdd iechyd' }, healthBoardRows)
      },
      {
        datasetId: DS_POWYS,
        title: { en: 'Annual Population Survey for Powys', cy: "Arolwg Blynyddol o'r Boblogaeth ar gyfer Powys" },
        summary: { en: 'Results for Powys', cy: 'Canlyniadau ar gyfer Powys' },
        ...withAreas('b4b4b4b4', { en: 'Geography', cy: 'Daearyddiaeth' }, councilRows)
      },
      {
        datasetId: DS_BUSES,
        title: { en: 'Bus journeys', cy: 'Teithiau bws' },
        summary: { en: 'Journeys by bus', cy: 'Teithiau ar fws' },
        ...withAreas('b5b5b5b5', { en: 'Area', cy: 'Ardal' }, councilRows)
      }
    ];
    for (const [i, seed] of seeds.entries()) {
      const revisionId = `55555555-5555-4555-8555-aaaaaaaaaaa${i + 1}`;
      await seedPublishedDataset({
        user,
        revisionId,
        dataTableId: `55555555-5555-4555-8555-bbbbbbbbbbb${i + 1}`,
        ...seed
      });
      await copyFilterValues(revisionId);
    }

    savedSearchConfig = { ...config.search };
    for (const flag of SEARCH_FLAGS) config.search[flag] = false;
    config.search.filterValues = true;
    config.search.matchDetails = true;
    config.search.places = true;
  }, 120_000);

  afterAll(() => {
    Object.assign(config.search, savedSearchConfig);
  });

  it('matches a dataset with the subject in its title and the place as a filter value, after those with every word', async () => {
    const body = await search('Annual Population Survey Powys');

    expect(idsOf(body)).toEqual([DS_POWYS, DS_ACTIVITY]);
    expect(body.match_count).toBe(2);
    expect(resultFor(body, DS_ACTIVITY)?.found_by).toBe('words');
    expect(resultFor(body, DS_ACTIVITY)?.filter_matches).toEqual([
      expect.objectContaining({ dimension: 'Area', value: 'Powys' })
    ]);
  });

  it('gives the words of the subject that a dataset matched by its place contains', async () => {
    const body = await search('Annual Population Survey Powys');

    expect(resultFor(body, DS_ACTIVITY)?.matched_words?.map((m) => m.word)).toEqual(['annual', 'population', 'survey']);
  });

  it('also says which filter has the place for a dataset that has every word in its title', async () => {
    const body = await search('Annual Population Survey Powys');

    expect(resultFor(body, DS_POWYS)?.found_by).toBe('words');
    expect(resultFor(body, DS_POWYS)?.filter_matches).toEqual([
      expect.objectContaining({ dimension: 'Geography', value: 'Powys' })
    ]);
  });

  it('does not match a dataset without the place as a whole filter value, or without the subject', async () => {
    const ids = idsOf(await search('Annual Population Survey Powys'));

    expect(ids).not.toContain(DS_METHODS);
    expect(ids).not.toContain(DS_HEALTH);
    expect(ids).not.toContain(DS_BUSES);
  });

  it('finds the place in a Welsh search after "ym", and gives the Welsh filter name', async () => {
    const body = await search('Arolwg Blynyddol ym Mhowys', 'cy');

    expect(idsOf(body)).toContain(DS_ACTIVITY);
    expect(resultFor(body, DS_ACTIVITY)?.filter_matches).toEqual([
      expect.objectContaining({ dimension: 'Ardal', value: 'Powys' })
    ]);
  });

  it('matches a place by its name in the other language', async () => {
    const body = await search('Arolwg Blynyddol Cardiff', 'cy');

    expect(resultFor(body, DS_ACTIVITY)?.filter_matches).toEqual([
      expect.objectContaining({ dimension: 'Ardal', value: 'Caerdydd' })
    ]);
  });

  it('leaves a search for a place alone as it was', async () => {
    const withPlaces = await search('Powys');
    config.search.places = false;
    try {
      expect(await search('Powys')).toEqual(withPlaces);
    } finally {
      config.search.places = true;
    }
  });

  it('matches nothing new with the place rule off', async () => {
    config.search.places = false;
    try {
      expect(idsOf(await search('Annual Population Survey Powys'))).toEqual([DS_POWYS]);
    } finally {
      config.search.places = true;
    }
  });

  it('returns the other matches if looking for the place fails, as the place rule is an extra', async () => {
    const lookup = jest
      .spyOn(PublishedDatasetRepository, 'placeValueMatches')
      .mockRejectedValueOnce(new Error('connection lost'));
    try {
      expect(idsOf(await search('Annual Population Survey Powys'))).toEqual([DS_POWYS]);
    } finally {
      lookup.mockRestore();
    }
  });

  it('matches nothing new with filter value search off, as the place rule uses its copies of the values', async () => {
    config.search.filterValues = false;
    try {
      expect(idsOf(await search('Annual Population Survey Powys'))).toEqual([DS_POWYS]);
    } finally {
      config.search.filterValues = true;
    }
  });
});
