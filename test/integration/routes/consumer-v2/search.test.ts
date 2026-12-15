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
import { PublishedDatasetRepository } from '../../../../src/repositories/published-dataset';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { loadEnglishWords, loadWelshWordForms } from '../../../../src/services/search-words';
import { ENGLISH_WORDS_FIXTURE, LEXICON_FIXTURE, zipLexicon } from '../../../helpers/zip-lexicon';
import { embed } from '../../../../src/services/model-service';
import { clearMeaningCache } from '../../../../src/services/search-meaning';

jest.mock('../../../../src/services/blob-storage');
jest.mock('../../../../src/services/model-service', () => ({
  ...jest.requireActual('../../../../src/services/model-service'),
  embed: jest.fn()
}));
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

// archived with an automatic redirect to its replacement, so hidden from search
const DS_REDIRECTED = '55555555-5555-4555-8555-555555555555';
const REV_REDIRECTED = '55555555-5555-4555-8555-aaaaaaaaaaaa';
const DT_REDIRECTED = '55555555-5555-4555-8555-bbbbbbbbbbbb';

// scheduled to publish tomorrow, so not yet on the site
const DS_SCHEDULED = '44444444-4444-4444-8444-444444444444';
const REV_SCHEDULED = '44444444-4444-4444-8444-aaaaaaaaaaaa';
const DT_SCHEDULED = '44444444-4444-4444-8444-bbbbbbbbbbbb';

const DS_WELSH_ONLY = '33333333-3333-4333-8333-333333331113';
const REV_WELSH_ONLY = '33333333-3333-4333-8333-aaaaaaaaaa13';
const DT_WELSH_ONLY = '33333333-3333-4333-8333-bbbbbbbbbb13';

type SearchBody = {
  data: { id: string; match_title: string; match_summary: string }[];
  count: number;
  searched?: string;
  corrected?: Record<string, string>;
  confidence?: string;
};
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

    await seedPublishedDataset({
      user,
      datasetId: DS_SCHEDULED,
      revisionId: REV_SCHEDULED,
      dataTableId: DT_SCHEDULED,
      publishAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
      title: { en: 'Hedgehog sightings', cy: 'Gweld draenogod' },
      summary: { en: 'Hedgehogs seen in gardens', cy: 'Draenogod a welwyd mewn gerddi' }
    });

    await seedPublishedDataset({
      user,
      datasetId: DS_REDIRECTED,
      revisionId: REV_REDIRECTED,
      dataTableId: DT_REDIRECTED,
      title: { en: 'Otter surveys', cy: 'Arolygon dyfrgwn' },
      summary: { en: 'Otters counted on rivers', cy: 'Dyfrgwn a gyfrifwyd ar afonydd' }
    });
    await dbManager
      .getPublisherDataSource()
      .query(
        `UPDATE dataset SET archived_at = now(), replacement_dataset_id = $1, replacement_auto_redirect = true WHERE id = $2`,
        [DS_BUSES, DS_REDIRECTED]
      );

    // the word lists smart search uses, from small fixtures loaded the same way as the full lists
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'search-test-'));
    try {
      const zip = await zipLexicon(dir, 'lexicon.zip', fs.readFileSync(LEXICON_FIXTURE));
      await loadWelshWordForms(zip, { minRows: 10 });
      await loadEnglishWords(ENGLISH_WORDS_FIXTURE, { minRows: 5 });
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
      ['appointmnets', 'en'],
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

  describe('smart mode with spelling on', () => {
    let savedSearchConfig: typeof config.search;

    const search = async (keywords: string, lang: string, mode = SearchMode.Smart): Promise<SearchBody> => {
      const res = await request(app).get('/v2/search').query({ keywords, lang, mode });
      expect(res.status).toBe(200);
      return res.body as SearchBody;
    };

    beforeAll(() => {
      savedSearchConfig = { ...config.search };
      for (const flag of SEARCH_FLAGS) config.search[flag] = false;
      config.search.spelling = true;
    });

    afterAll(() => {
      Object.assign(config.search, savedSearchConfig);
    });

    it('corrects a misspelt word when nothing matches, and says what it searched for', async () => {
      const body = await search('appointmnets', 'en');

      expect(idsOf(body)).toEqual([DS_DENTAL]);
      expect(body.count).toBe(1);
      expect(body.searched).toBe('appointments');
      expect(body.corrected).toEqual({ appointmnets: 'appointments' });
      expect(body.data[0].match_title).toContain('<mark>appointments</mark>');
    });

    it('does not correct a search in double quotes, straight or curly', async () => {
      for (const keywords of ['"appointmnets"', '“appointmnets”']) {
        const body = await search(keywords, 'en');

        expect(body).toEqual({ data: [], count: 0 });
      }
    });

    it('corrects a Welsh word on the Welsh site', async () => {
      const body = await search('deintydol', 'cy');

      expect(idsOf(body)).toEqual([DS_DENTAL]);
      expect(body.searched).toBe('deintyddol');
    });

    it('keeps the rest of the search as typed', async () => {
      const body = await search('bus journys', 'en');

      expect(idsOf(body)).toEqual([DS_BUSES]);
      expect(body.searched).toBe('bus journeys');
      expect(body.corrected).toEqual({ journys: 'journeys' });
    });

    it.each([
      ['dental', 'en'],
      ['deintyddol', 'cy']
    ])('changes nothing when "%s" finds something', async (keywords, lang) => {
      expect(await search(keywords, lang)).toEqual(await search(keywords, lang, SearchMode.FTS));
    });

    it('does not correct a real word that finds nothing', async () => {
      expect(await search('told', 'en')).toEqual({ data: [], count: 0 });
    });

    it('corrects a word of 4 letters or fewer only when 2 neighbouring letters were swapped', async () => {
      expect(idsOf(await search('bsu', 'en'))).toEqual([DS_BUSES]);
      expect(await search('bux', 'en')).toEqual({ data: [], count: 0 });
    });

    it('corrects a word 2 letters out only to a word the published datasets use', async () => {
      const body = await search('jurneis', 'en');
      expect(idsOf(body)).toEqual([DS_BUSES]);
      expect(body.searched).toBe('journeys');

      // "wombat" is in the word list, but no dataset uses it
      expect(await search('wobmatt', 'en')).toEqual({ data: [], count: 0 });
    });

    it('does not suggest a word used only by a dataset that is not published yet', async () => {
      expect(await search('hedgehgo', 'en')).toEqual({ data: [], count: 0 });
    });

    it('does not suggest a word used only by a dataset archived with a redirect to its replacement', async () => {
      expect(await search('ottre', 'en')).toEqual({ data: [], count: 0 });
    });

    it('returns the search as typed when the corrected search also finds nothing', async () => {
      const spy = jest.spyOn(PublishedDatasetRepository, 'searchFTS');
      try {
        expect(await search('fudns', 'en')).toEqual({ data: [], count: 0 });
        // "funds" was searched for, so the correction was found and found nothing
        expect(spy.mock.calls.map((call) => call[1])).toEqual(['fudns', 'funds']);
      } finally {
        spy.mockRestore();
      }
    });

    it('finds nothing, without an error, for a search with no words in it', async () => {
      expect(await search('!!!', 'en')).toEqual({ data: [], count: 0 });
    });

    it('returns the search as typed when looking for a correction fails', async () => {
      const spy = jest
        .spyOn(PublishedDatasetRepository, 'spellingCandidates')
        .mockRejectedValueOnce(new Error('spelling lookup failed'));
      try {
        expect(await search('appointmnets', 'en')).toEqual({ data: [], count: 0 });
      } finally {
        spy.mockRestore();
      }
    });

    it('does not look for corrections in a search with more than 6 words to check', async () => {
      const spy = jest.spyOn(PublishedDatasetRepository, 'spellingCandidates');
      try {
        expect(await search('bus journys one two three four five', 'en')).toEqual({ data: [], count: 0 });
        expect(spy).not.toHaveBeenCalled();
      } finally {
        spy.mockRestore();
      }
    });

    it('returns the search as typed when the corrected search fails', async () => {
      const searchFTS = PublishedDatasetRepository.searchFTS;
      const spy = jest
        .spyOn(PublishedDatasetRepository, 'searchFTS')
        .mockImplementationOnce(searchFTS)
        .mockRejectedValueOnce(new Error('corrected search failed'));
      try {
        expect(await search('appointmnets', 'en')).toEqual({ data: [], count: 0 });
        expect(spy).toHaveBeenCalledTimes(2);
      } finally {
        spy.mockRestore();
      }
    });

    it('searches the corrected word with its Welsh word forms when word forms are on', async () => {
      config.search.wordForms = true;
      try {
        const body = await search('ddeintydol', 'cy');
        expect(idsOf(body)).toEqual([DS_DENTAL]);
        expect(body.searched).toBe('ddeintyddol');
      } finally {
        config.search.wordForms = false;
      }
    });
  });

  describe('smart mode with search by meaning on', () => {
    let savedSearchConfig: typeof config.search;

    // 3 made-up dimensions of meaning: health, transport and population
    const HEALTH = [1, 0, 0];
    const embeddings: [string, string, number[]][] = [
      [REV_DENTAL, 'en-GB', [1, 0, 0]],
      [REV_BUSES, 'en-GB', [0, 1, 0]],
      [REV_WELSH_ONLY, 'en-GB', [0.1, 0, 1]],
      // these 2 would be the best matches for health, but the site doesn't show them
      [REV_SCHEDULED, 'en-GB', [1, 0, 0]],
      [REV_REDIRECTED, 'en-GB', [1, 0, 0]],
      [REV_WELSH_ONLY, 'cy-GB', [1, 0, 0]],
      [REV_DENTAL, 'cy-GB', [0, 0, 1]]
    ];

    const search = async (query: Record<string, string | number>): Promise<SearchBody> => {
      const res = await request(app)
        .get('/v2/search')
        .query({ mode: SearchMode.Smart, lang: 'en', ...query });
      expect(res.status).toBe(200);
      return res.body as SearchBody;
    };

    const searchVector = (vector: number[], model = 'model-a') =>
      jest.mocked(embed).mockResolvedValue({ model, vectors: [Float32Array.from(vector)] });

    beforeAll(async () => {
      savedSearchConfig = { ...config.search };
      for (const flag of SEARCH_FLAGS) config.search[flag] = false;
      config.search.meaning = true;
      config.search.modelServiceUrl = 'https://model.test';

      const ds = dbManager.getPublisherDataSource();
      for (const [revisionId, language, vector] of embeddings) {
        await ds.query(
          `INSERT INTO search_embedding (revision_id, language, model, text_hash, vector) VALUES ($1, $2, 'model-a', 'h', $3)`,
          [revisionId, language, vector]
        );
      }
    });

    afterAll(async () => {
      Object.assign(config.search, savedSearchConfig);
      await dbManager.getPublisherDataSource().query('DELETE FROM search_embedding');
      clearMeaningCache();
    });

    beforeEach(() => {
      clearMeaningCache();
      jest.mocked(embed).mockReset();
      searchVector(HEALTH);
    });

    it('finds datasets by meaning when none has the words, best first, and says they are only related', async () => {
      const body = await search({ keywords: 'teeth' });

      expect(embed).toHaveBeenCalledWith('query', ['teeth']);
      expect(idsOf(body)).toEqual([DS_DENTAL, DS_WELSH_ONLY, DS_BUSES]);
      expect(body.count).toBe(3);
      expect(body.confidence).toBe('related');
      expect(body.data[0].match_title).toBe('Dental appointments in Cardiff');
    });

    it('merges what it finds by meaning with the keyword results by reciprocal rank fusion', async () => {
      const body = await search({ keywords: 'bus' });

      // bus: 1/61 for its keyword rank + 1/63 for its meaning rank; dental 1/61; Welsh-only 1/62
      expect(idsOf(body)).toEqual([DS_BUSES, DS_DENTAL, DS_WELSH_ONLY]);
      expect(body.count).toBe(3);
      expect(body.confidence).toBe('match');
      expect(body.data[0].match_title).toContain('<mark>');
    });

    it('searches exactly, without search by meaning, when the search has double quotes', async () => {
      const body = await search({ keywords: '"bus"' });

      expect(idsOf(body)).toEqual([DS_BUSES]);
      expect(body.count).toBe(1);
      expect(body.confidence).toBeUndefined();
      expect(embed).not.toHaveBeenCalled();
    });

    it('still searches by meaning when the search has a lone double quote or quotes with no words in them', async () => {
      for (const keywords of ['teeth 6"', 'teeth ""', 'teeth “ ”']) {
        jest.mocked(embed).mockClear();
        const body = await search({ keywords });

        expect(embed).toHaveBeenCalledTimes(1);
        expect(body.confidence).toBe('related');
      }
    });

    it('treats curly double quotes as straight ones, keeping the phrase', async () => {
      expect(idsOf(await search({ keywords: '“dental appointments”' }))).toEqual([DS_DENTAL]);
      expect(await search({ keywords: '“appointments dental”' })).toEqual({ data: [], count: 0 });
      expect(embed).not.toHaveBeenCalled();
    });

    it('pages the merged results', async () => {
      const body = await search({ keywords: 'teeth', page_number: 2, page_size: 1 });

      expect(idsOf(body)).toEqual([DS_WELSH_ONLY]);
      expect(body.count).toBe(3);
    });

    it("uses the embeddings of the site's language", async () => {
      const body = await search({ keywords: 'dannedd', lang: 'cy' });

      expect(idsOf(body)).toEqual([DS_WELSH_ONLY, DS_DENTAL]);
    });

    it('ignores embeddings from another model', async () => {
      searchVector(HEALTH, 'model-b');

      const body = await search({ keywords: 'teeth' });

      expect(body.data).toEqual([]);
      expect(body.count).toBe(0);
      expect(body.confidence).toBeUndefined();
    });

    it('returns the keyword results alone, without confidence, when search by meaning finds nothing', async () => {
      searchVector(HEALTH, 'model-b');

      const body = await search({ keywords: 'bus' });

      expect(idsOf(body)).toEqual([DS_BUSES]);
      expect(body.confidence).toBeUndefined();
    });

    it('leaves out an embedding of the wrong length rather than the rest', async () => {
      const ds = dbManager.getPublisherDataSource();
      const update = `UPDATE search_embedding SET vector = $2 WHERE revision_id = $1 AND language = 'en-GB'`;
      await ds.query(update, [REV_DENTAL, [1, 0]]);
      try {
        const body = await search({ keywords: 'teeth' });

        expect(idsOf(body)).toEqual([DS_WELSH_ONLY, DS_BUSES]);
      } finally {
        await ds.query(update, [REV_DENTAL, [1, 0, 0]]);
      }
    });

    it('does not find a dataset the site stopped showing after the embeddings were loaded', async () => {
      await search({ keywords: 'teeth' });
      const ds = dbManager.getPublisherDataSource();
      await ds.query('UPDATE revision SET unpublished_at = now() WHERE id = $1', [REV_DENTAL]);
      try {
        const body = await search({ keywords: 'teeth' });

        expect(idsOf(body)).toEqual([DS_WELSH_ONLY, DS_BUSES]);
        expect(body.count).toBe(2);
      } finally {
        await ds.query('UPDATE revision SET unpublished_at = NULL WHERE id = $1', [REV_DENTAL]);
      }
    });

    it('returns the keyword results alone when the model service fails', async () => {
      jest.mocked(embed).mockRejectedValue(new Error('down'));
      const withMeaning = await search({ keywords: 'bus' });

      config.search.meaning = false;
      try {
        const withoutMeaning = await search({ keywords: 'bus' });
        expect(withMeaning).toEqual(withoutMeaning);
        expect(idsOf(withMeaning)).toEqual([DS_BUSES]);
      } finally {
        config.search.meaning = true;
      }
    });

    it('does not call the model service when search by meaning is off or has no URL', async () => {
      config.search.meaning = false;
      await search({ keywords: 'bus' });
      config.search.meaning = true;
      config.search.modelServiceUrl = '';
      await search({ keywords: 'bus' });
      config.search.modelServiceUrl = 'https://model.test';

      expect(embed).not.toHaveBeenCalled();
    });

    it('searches by meaning for the corrected search when spelling corrects it', async () => {
      config.search.spelling = true;
      try {
        const body = await search({ keywords: 'appointmnets' });

        expect(body.searched).toBe('appointments');
        expect(embed).toHaveBeenLastCalledWith('query', ['appointments']);
        expect(idsOf(body)[0]).toBe(DS_DENTAL);
        expect(body.confidence).toBe('match');
      } finally {
        config.search.spelling = false;
      }
    });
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
