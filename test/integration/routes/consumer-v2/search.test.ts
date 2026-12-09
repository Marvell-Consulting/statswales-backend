import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import request from 'supertest';

import app from '../../../../src/app';
import { dbManager } from '../../../../src/db/database-manager';
import { initPassport } from '../../../../src/middleware/passport-auth';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { SearchLog } from '../../../../src/entities/search-log';
import { SearchMode } from '../../../../src/enums/search-mode';
import { config } from '../../../../src/config';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { loadWelshWordForms } from '../../../../src/services/search-words';
import { LEXICON_FIXTURE, zipLexicon } from '../../../helpers/zip-lexicon';

jest.mock('../../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

const user: User = getTestUser('v2 search test user');
let userGroup = getTestUserGroup('V2 Search Test Group');

const SEARCH_FLAGS = ['wordForms', 'bothLanguages', 'spelling', 'languageNotice', 'filterValues', 'meaning'] as const;

const DS_DENTAL = '11111111-1111-4111-8311-111111111111';
const REV_DENTAL = '11111111-1111-4111-8311-aaaaaaaaaaaa';
const DT_DENTAL = '11111111-1111-4111-8311-bbbbbbbbbbbb';

const DS_BUSES = '22222222-2222-4222-8322-222222222222';
const REV_BUSES = '22222222-2222-4222-8322-aaaaaaaaaaaa';
const DT_BUSES = '22222222-2222-4222-8322-bbbbbbbbbbbb';

const DS_WELSH_ONLY = '33333333-3333-4333-8333-333333331113';
const REV_WELSH_ONLY = '33333333-3333-4333-8333-aaaaaaaaaa13';
const DT_WELSH_ONLY = '33333333-3333-4333-8333-bbbbbbbbbb13';

type SearchBody = { data: { id: string; match_title: string; match_summary: string }[]; count: number };
const idsOf = (body: SearchBody): string[] => body.data.map((d) => d.id);

describe('Consumer V2 — GET /v2/search', () => {
  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    await initPassport();

    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    await seedPublishedDataset({
      user,
      datasetId: DS_DENTAL,
      revisionId: REV_DENTAL,
      dataTableId: DT_DENTAL,
      title: { en: 'Dental appointments in Cardiff', cy: 'Apwyntiadau deintyddol yng Nghaerdydd' },
      summary: { en: 'Monthly dental activity across Wales', cy: 'Gweithgarwch deintyddol misol ledled Cymru' }
    });

    await seedPublishedDataset({
      user,
      datasetId: DS_BUSES,
      revisionId: REV_BUSES,
      dataTableId: DT_BUSES,
      title: { en: 'Bus journeys by local authority', cy: 'Teithiau bws fesul awdurdod lleol' },
      summary: { en: 'Quarterly bus passenger numbers', cy: 'Nifer y teithwyr bws chwarterol' }
    });

    // A dataset whose English title has no distinguishing word but whose Welsh title does —
    // lets us verify the search hits the correct language columns.
    await seedPublishedDataset({
      user,
      datasetId: DS_WELSH_ONLY,
      revisionId: REV_WELSH_ONLY,
      dataTableId: DT_WELSH_ONLY,
      title: { en: 'Generic population data', cy: 'Ffwlbriwlsyn poblogaeth' },
      summary: { en: 'Population counts by year', cy: 'Cyfrifon poblogaeth yn ôl blwyddyn' }
    });

    // the word forms smart search uses, from a small fixture loaded the same way as the full lexicon
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'search-test-'));
    try {
      const zip = await zipLexicon(dir, 'lexicon.zip', fs.readFileSync(LEXICON_FIXTURE));
      await loadWelshWordForms(zip, { minRows: 10 });
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }, 120_000);

  describe('validation', () => {
    it('missing keywords → 400', async () => {
      const res = await request(app).get('/v2/search');
      expect(res.status).toBe(400);
    });

    it('empty keywords → 400', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: '' });
      expect(res.status).toBe(400);
    });

    it('invalid mode → 400', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: 'dental', mode: 'not-a-mode' });
      expect(res.status).toBe(400);
    });
  });

  describe('happy path across SearchMode variants', () => {
    const modes = [SearchMode.Basic, SearchMode.BasicSplit, SearchMode.FTS, SearchMode.FTSSimple, SearchMode.Fuzzy];

    for (const mode of modes) {
      it(`mode=${mode} returns SearchResultsWithCount shape and matches "dental"`, async () => {
        const res = await request(app).get('/v2/search').query({ keywords: 'dental', mode });
        expect(res.status).toBe(200);
        expect(res.body).toHaveProperty('data');
        expect(res.body).toHaveProperty('count');
        expect(Array.isArray(res.body.data)).toBe(true);
        const ids = res.body.data.map((d: { id: string }) => d.id);
        expect(ids).toContain(DS_DENTAL);
      });
    }

    it('defaults to basic mode when mode omitted', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: 'dental' });
      expect(res.status).toBe(200);
      const ids = res.body.data.map((d: { id: string }) => d.id);
      expect(ids).toContain(DS_DENTAL);
    });

    it('items carry the documented SearchResultDTO fields', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: 'dental' });
      const item = res.body.data.find((d: { id: string }) => d.id === DS_DENTAL);
      expect(item).toBeDefined();
      expect(typeof item.id).toBe('string');
      expect(typeof item.title).toBe('string');
    });
  });

  describe('bilingual search', () => {
    it('a Welsh-only distinctive word is found with lang=cy', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: 'Ffwlbriwlsyn', lang: 'cy' });
      expect(res.status).toBe(200);
      const ids = res.body.data.map((d: { id: string }) => d.id);
      expect(ids).toContain(DS_WELSH_ONLY);
    });

    it('the same Welsh word is NOT found with lang=en (English title has no match)', async () => {
      const res = await request(app).get('/v2/search').query({ keywords: 'Ffwlbriwlsyn', lang: 'en' });
      expect(res.status).toBe(200);
      const ids = res.body.data.map((d: { id: string }) => d.id);
      expect(ids).not.toContain(DS_WELSH_ONLY);
    });
  });

  describe('smart mode with every feature flag off', () => {
    let savedSearchConfig: typeof config.search;

    beforeAll(() => {
      savedSearchConfig = { ...config.search };
      for (const flag of SEARCH_FLAGS) config.search[flag] = false;
    });

    afterAll(() => {
      Object.assign(config.search, savedSearchConfig);
    });

    it.each([
      ['dental', 'en'],
      ['bus', 'en'],
      ['Ffwlbriwlsyn', 'cy'],
      ['deintyddol', 'cy'],
      ['nghymru', 'cy'],
      ['nothing-matches-this', 'en']
    ])('returns the same results as fts for "%s" in %s', async (keywords, lang) => {
      const fts = await request(app).get('/v2/search').query({ keywords, lang, mode: SearchMode.FTS });
      const smart = await request(app).get('/v2/search').query({ keywords, lang, mode: SearchMode.Smart });

      expect(smart.status).toBe(200);
      expect(smart.body).toEqual(fts.body);
    });

    it('records the search as smart in the search log', async () => {
      await request(app).get('/v2/search').query({ keywords: 'smart-log-keyword', mode: SearchMode.Smart });
      const [log] = await SearchLog.find({ where: { keywords: 'smart-log-keyword' } });
      expect(log?.mode).toBe(SearchMode.Smart);
    });
  });

  describe('smart mode with word forms on', () => {
    let savedSearchConfig: typeof config.search;

    const search = async (keywords: string, lang: string, mode = SearchMode.Smart): Promise<SearchBody> => {
      const res = await request(app).get('/v2/search').query({ keywords, lang, mode });
      expect(res.status).toBe(200);
      return res.body as SearchBody;
    };

    beforeAll(() => {
      savedSearchConfig = { ...config.search };
      for (const flag of SEARCH_FLAGS) config.search[flag] = false;
      config.search.wordForms = true;
    });

    afterAll(() => {
      Object.assign(config.search, savedSearchConfig);
    });

    it('finds "Cymru" when the search is "nghymru", which fts does not', async () => {
      expect(idsOf(await search('nghymru', 'cy', SearchMode.FTS))).toEqual([]);

      const body = await search('nghymru', 'cy');
      expect(idsOf(body)).toEqual([DS_DENTAL]);
      expect(body.count).toBe(1);
    });

    it('finds a word from its mutated form', async () => {
      expect(idsOf(await search('ddeintyddol', 'cy'))).toEqual([DS_DENTAL]);
    });

    it('highlights the form the text uses', async () => {
      const [result] = (await search('nghymru', 'cy')).data;
      expect(result.match_summary).toContain('<mark>Cymru</mark>');
    });

    it('finds and highlights a word written with an accent, however it is typed', async () => {
      for (const keywords of ['ôl', 'ol']) {
        const body = await search(keywords, 'cy');
        expect(idsOf(body)).toEqual([DS_WELSH_ONLY]);
        expect(body.data[0].match_summary).toContain('<mark>ôl</mark>');
      }
    });

    it('keeps phrases', async () => {
      expect(idsOf(await search('"ledled nghymru"', 'cy'))).toEqual([DS_DENTAL]);
      expect(idsOf(await search('"misol nghymru"', 'cy'))).toEqual([]);
    });

    it('leaves out every form of an excluded word', async () => {
      expect(idsOf(await search('nghymru -bws', 'cy'))).toEqual([DS_DENTAL]);
      expect(idsOf(await search('nghymru -ddeintyddol', 'cy'))).toEqual([]);
    });

    it('finds nothing, without an error, for a search with no words in it', async () => {
      expect(await search('!!!', 'cy')).toEqual({ data: [], count: 0 });
    });

    it.each(['dental', 'nghymru', 'bus'])(
      'returns the same results as fts on the English site for "%s"',
      async (keywords) => {
        expect(await search(keywords, 'en')).toEqual(await search(keywords, 'en', SearchMode.FTS));
      }
    );
  });

  describe('SearchLog telemetry', () => {
    it('every successful search writes a SearchLog row with mode, keywords and result count', async () => {
      const before = await SearchLog.count();
      const res = await request(app).get('/v2/search').query({ keywords: 'bus-unique-keyword-xyz' });
      expect(res.status).toBe(200);
      const after = await SearchLog.count();
      expect(after).toBe(before + 1);

      const [log] = await SearchLog.find({ where: { keywords: 'bus-unique-keyword-xyz' } });
      expect(log).toBeDefined();
      expect(log.mode).toBe(SearchMode.Basic);
      expect(log.resultCount).toBe(res.body.count);
    });

    it('mode is recorded on the log when provided', async () => {
      await request(app).get('/v2/search').query({ keywords: 'fts-log-keyword', mode: SearchMode.FTS });
      const [log] = await SearchLog.find({ where: { keywords: 'fts-log-keyword' } });
      expect(log?.mode).toBe(SearchMode.FTS);
    });
  });
});
