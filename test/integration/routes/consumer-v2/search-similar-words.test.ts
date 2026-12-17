import request from 'supertest';

import app from '../../../../src/app';
import { dbManager } from '../../../../src/db/database-manager';
import { initPassport } from '../../../../src/middleware/passport-auth';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { SearchMode } from '../../../../src/enums/search-mode';
import { config } from '../../../../src/config';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { embed, modelName } from '../../../../src/services/model-service';
import { clearMeaningCache } from '../../../../src/services/search-meaning';
import {
  backfillWordVectors,
  embedRevisionWords,
  wordVectorsOnApproval
} from '../../../../src/services/search-word-vectors';

jest.mock('../../../../src/services/blob-storage');
jest.mock('../../../../src/services/model-service', () => ({
  ...jest.requireActual('../../../../src/services/model-service'),
  embed: jest.fn(),
  modelName: jest.fn()
}));
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

// SW-1374: a dataset found by meaning alone shows the words in its text closest in meaning to the search's words

const user: User = getTestUser('search similar words test user');
let userGroup = getTestUserGroup('Search Similar Words Test Group');

const DS_TEETH = '55555555-5555-4555-8555-555555555551';
const REV_TEETH = '55555555-5555-4555-8555-aaaaaaaaaaa1';
const DS_DENTAL = '55555555-5555-4555-8555-555555555552';
const REV_DENTAL = '55555555-5555-4555-8555-aaaaaaaaaaa2';
const DS_BUSES = '55555555-5555-4555-8555-555555555553';
const REV_BUSES = '55555555-5555-4555-8555-aaaaaaaaaaa3';
const DS_SCHEDULED = '55555555-5555-4555-8555-555555555554';
const REV_SCHEDULED = '55555555-5555-4555-8555-aaaaaaaaaaa4';

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

// 3 made-up dimensions of meaning: teeth, appointments and transport. Each vector has length 1.
const WORD_VECTORS: Record<string, number[]> = {
  teeth: [1, 0, 0],
  dental: [0.96, 0.28, 0],
  orthodontist: [0.93, 0.3676, 0],
  dentist: [0.92, 0.3919, 0],
  checks: [0.6, 0.8, 0],
  appointments: [0, 1, 0]
};
const vectorOf = (word: string): Float32Array => Float32Array.from(WORD_VECTORS[word] ?? [0, 0, 1]);

const embedWords = () =>
  jest.mocked(embed).mockImplementation(async (kind, texts) => ({
    model: 'model-a',
    vectors: kind === 'query' ? [Float32Array.from([1, 0, 0])] : texts.map(vectorOf)
  }));

const documentCalls = (): string[][] =>
  jest
    .mocked(embed)
    .mock.calls.filter(([kind]) => kind === 'document')
    .map(([, texts]) => texts);

type SearchBody = {
  data: {
    id: string;
    found_by?: string;
    matched_words?: { word: string; searched: string }[];
    similar_words?: { word: string; similar_to: string }[];
  }[];
};

const search = async (keywords: string): Promise<SearchBody> => {
  const res = await request(app).get('/v2/search').query({ keywords, lang: 'en', mode: SearchMode.Smart });
  expect(res.status).toBe(200);
  return res.body as SearchBody;
};

const storedWords = async (language: string, model = 'model-a'): Promise<string[]> => {
  const rows = (await dbManager
    .getPublisherDataSource()
    .query('SELECT word FROM search_word_vector WHERE language = $1 AND model = $2 ORDER BY word', [
      language,
      model
    ])) as { word: string }[];
  return rows.map((r) => r.word);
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

describe('Smart search similar words', () => {
  let savedSearchConfig: typeof config.search;

  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    await initPassport();

    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    const seed = async (
      datasetId: string,
      revisionId: string,
      n: number,
      en: [string, string],
      cy: [string, string],
      publishAt?: Date
    ) =>
      seedPublishedDataset({
        user,
        datasetId,
        revisionId,
        dataTableId: `55555555-5555-4555-8555-bbbbbbbbbbb${n}`,
        title: { en: en[0], cy: cy[0] },
        summary: { en: en[1], cy: cy[1] },
        publishAt
      });
    await seed(
      DS_TEETH,
      REV_TEETH,
      1,
      ['Teeth checks', 'Checks of the teeth of children'],
      ['Gwiriadau dannedd', 'Dannedd plant']
    );
    await seed(
      DS_DENTAL,
      REV_DENTAL,
      2,
      ['Dental appointments in Cardiff', 'Appointments with a dentist or orthodontist'],
      ['Apwyntiadau deintyddol', 'Apwyntiadau gyda deintydd']
    );
    await seed(DS_BUSES, REV_BUSES, 3, ['Bus journeys', 'Journeys by bus'], ['Teithiau bws', 'Teithiau ar fws']);
    await seed(
      DS_SCHEDULED,
      REV_SCHEDULED,
      4,
      ['Orthodontic waiting times', 'Waiting times for treatment'],
      ['Amseroedd aros', 'Amseroedd aros am driniaeth'],
      new Date(Date.now() + 7 * ONE_DAY_MS)
    );

    savedSearchConfig = { ...config.search };
    for (const flag of SEARCH_FLAGS) config.search[flag] = false;
    config.search.meaning = true;
    config.search.matchDetails = true;
    config.search.modelServiceUrl = 'https://model.test';
    // the made-up vectors score far below a real model's, so these tests need no minimum score or margin
    config.search.relatedMinScoreEnglish = 0;
    config.search.relatedMinMarginEnglish = -Infinity;

    const ds = dbManager.getPublisherDataSource();
    for (const [revisionId, vector] of [
      [REV_TEETH, [1, 0, 0]],
      [REV_DENTAL, [0.9, 0.4359, 0]],
      [REV_BUSES, [0, 0, 1]]
    ] as const) {
      await ds.query(
        `INSERT INTO search_embedding (revision_id, language, model, text_hash, vector) VALUES ($1, 'en-GB', 'model-a', 'h', $2)`,
        [revisionId, vector]
      );
    }
  }, 120_000);

  beforeEach(() => {
    jest.mocked(embed).mockReset();
    jest.mocked(modelName).mockReset().mockResolvedValue('model-a');
    embedWords();
  });

  afterAll(async () => {
    Object.assign(config.search, savedSearchConfig);
    await dbManager.getPublisherDataSource().query('DELETE FROM search_embedding');
    clearMeaningCache();
  });

  describe('the word vectors', () => {
    it("embeds each word of 3 or more letters, but not stop words, of the shown and scheduled revisions' text", async () => {
      const result = await backfillWordVectors();

      const english = await storedWords('en-GB');
      expect(english).toEqual(
        expect.arrayContaining(['teeth', 'dental', 'orthodontist', 'orthodontic', 'waiting', 'bus', 'journeys'])
      );
      expect(english).not.toContain('the');
      expect(english).not.toContain('with');
      expect(english).not.toContain('by');
      expect(await storedWords('cy-GB')).toEqual(expect.arrayContaining(['dannedd', 'deintydd', 'teithiau']));
      expect(result).toEqual(expect.objectContaining({ model: 'model-a', failed: 0, removed: 0 }));
      expect(result.embedded).toBe(result.words);
    });

    it('embeds nothing when every word already has a vector from the current model', async () => {
      await backfillWordVectors();
      jest.mocked(embed).mockClear();

      const result = await backfillWordVectors();

      // the one call is the check of the length of the model's vectors
      expect(documentCalls()).toHaveLength(1);
      expect(documentCalls()[0]).toHaveLength(1);
      expect(result.embedded).toBe(0);
    });

    it("replaces a word's vector when the model gives vectors of a different length under the same name", async () => {
      await backfillWordVectors();
      const ds = dbManager.getPublisherDataSource();
      await ds.query("UPDATE search_word_vector SET vector = '{1,0}' WHERE language = 'en-GB' AND word = 'teeth'");

      const result = await backfillWordVectors();

      const [{ length }] = (await ds.query(
        "SELECT array_length(vector, 1) AS length FROM search_word_vector WHERE language = 'en-GB' AND word = 'teeth'"
      )) as { length: number }[];
      expect(length).toBe(3);
      expect(result.embedded).toBe(1);
    });

    it('removes the vectors of words no revision uses, and those of another model', async () => {
      await backfillWordVectors();
      const ds = dbManager.getPublisherDataSource();
      await ds.query(
        `INSERT INTO search_word_vector (language, word, model, vector) VALUES
           ('en-GB', 'forgotten', 'model-a', '{0,0,1}'), ('en-GB', 'teeth', 'model-old', '{1,0}')`
      );

      const result = await backfillWordVectors();

      expect(result.removed).toBe(2);
      expect(await storedWords('en-GB')).not.toContain('forgotten');
      expect(await storedWords('en-GB', 'model-old')).toEqual([]);
    });

    it('counts only the vectors it stored, not those stored by another process in the meantime', async () => {
      await backfillWordVectors();
      const ds = dbManager.getPublisherDataSource();
      await ds.query("DELETE FROM search_word_vector WHERE word = 'orthodontic'");
      jest.mocked(embed).mockImplementation(async (kind, texts) => {
        await ds.query(
          "INSERT INTO search_word_vector (language, word, model, vector) VALUES ('en-GB', 'orthodontic', 'model-a', '{0,0,1}')"
        );
        return { model: 'model-a', vectors: texts.map(vectorOf) };
      });

      const result = await backfillWordVectors();

      expect(result.embedded).toBe(0);
      expect(await storedWords('en-GB')).toContain('orthodontic');
    });

    it('keeps the vectors of words that a revision approved during the backfill uses', async () => {
      await backfillWordVectors();
      const ds = dbManager.getPublisherDataSource();
      await ds.query("DELETE FROM search_word_vector WHERE word = 'orthodontic'");
      let approved = false;
      jest.mocked(embed).mockImplementation(async (kind, texts) => {
        if (!approved) {
          approved = true;
          await ds.query(
            "UPDATE revision_metadata SET summary = summary || ' zygomatic' WHERE revision_id = $1 AND language = 'en-GB'",
            [REV_SCHEDULED]
          );
          await ds.query(
            "INSERT INTO search_word_vector (language, word, model, vector) VALUES ('en-GB', 'zygomatic', 'model-a', '{0,0,1}')"
          );
        }
        return { model: 'model-a', vectors: texts.map(vectorOf) };
      });

      try {
        await backfillWordVectors();

        expect(await storedWords('en-GB')).toContain('zygomatic');
      } finally {
        await ds.query(
          "UPDATE revision_metadata SET summary = replace(summary, ' zygomatic', '') WHERE revision_id = $1 AND language = 'en-GB'",
          [REV_SCHEDULED]
        );
        await ds.query("DELETE FROM search_word_vector WHERE word = 'zygomatic'");
      }
    });

    it("embeds an approved revision's words that have no vector yet", async () => {
      await dbManager
        .getPublisherDataSource()
        .query("DELETE FROM search_word_vector WHERE word IN ('orthodontic', 'waiting')");
      jest.mocked(embed).mockClear();

      await embedRevisionWords(REV_SCHEDULED);

      expect(documentCalls().flat().sort()).toEqual(expect.arrayContaining(['orthodontic', 'waiting']));
      expect(documentCalls().flat()).not.toContain('teeth');
      expect(await storedWords('en-GB')).toEqual(expect.arrayContaining(['orthodontic', 'waiting']));
    });
  });

  describe('on approval', () => {
    it("embeds the revision's new words when search by meaning is on", async () => {
      await dbManager.getPublisherDataSource().query("DELETE FROM search_word_vector WHERE word = 'orthodontic'");

      await wordVectorsOnApproval(REV_SCHEDULED);

      expect(await storedWords('en-GB')).toContain('orthodontic');
    });

    it('does nothing when search by meaning is off', async () => {
      config.search.meaning = false;
      try {
        jest.mocked(embed).mockClear();
        await wordVectorsOnApproval(REV_SCHEDULED);
        expect(embed).not.toHaveBeenCalled();
      } finally {
        config.search.meaning = true;
      }
    });

    it('logs rather than throws when the model service fails', async () => {
      await dbManager.getPublisherDataSource().query("DELETE FROM search_word_vector WHERE word = 'orthodontic'");
      jest.mocked(modelName).mockRejectedValue(new Error('model service down'));

      await expect(wordVectorsOnApproval(REV_SCHEDULED)).resolves.toBeUndefined();
    });
  });

  describe('searching', () => {
    beforeAll(async () => {
      jest.mocked(modelName).mockResolvedValue('model-a');
      embedWords();
      await backfillWordVectors();
    });

    it('gives a dataset found by meaning alone the 2 words in its text closest to the search words, best first', async () => {
      const body = await search('teeth');
      const dental = body.data.find((d) => d.id === DS_DENTAL);

      expect(dental?.found_by).toBe('meaning');
      expect(dental?.similar_words).toEqual([
        { word: 'Dental', similar_to: 'teeth' },
        { word: 'orthodontist', similar_to: 'teeth' }
      ]);
    });

    it('gives no similar words to a dataset whose words are not close enough, or to one that matches the words', async () => {
      const body = await search('teeth');

      expect(body.data.find((d) => d.id === DS_BUSES)?.similar_words).toEqual([]);
      expect(body.data.find((d) => d.id === DS_TEETH)?.similar_words).toEqual([]);
    });

    it("gives no similar word whose vector has a different number of dimensions from the search word's", async () => {
      const ds = dbManager.getPublisherDataSource();
      await ds.query(
        "UPDATE search_word_vector SET vector = '{0.96,0.28}' WHERE word = 'dental' AND model = 'model-a'"
      );

      try {
        const body = await search('teeth');

        const words = body.data.find((d) => d.id === DS_DENTAL)?.similar_words?.map((w) => w.word);
        expect(words).toEqual(expect.arrayContaining(['orthodontist']));
        expect(words).not.toContain('Dental');
      } finally {
        await ds.query(
          "UPDATE search_word_vector SET vector = '{0.96,0.28,0}' WHERE word = 'dental' AND model = 'model-a'"
        );
      }
    });

    it('keeps only words at or above the threshold', async () => {
      config.search.similarWordThreshold = 0.95;
      try {
        const body = await search('teeth');

        expect(body.data.find((d) => d.id === DS_DENTAL)?.similar_words).toEqual([
          { word: 'Dental', similar_to: 'teeth' }
        ]);
      } finally {
        config.search.similarWordThreshold = savedSearchConfig.similarWordThreshold;
      }
    });

    it('never gives a word the result has from the search', async () => {
      const body = await search('teeth dental');
      const dental = body.data.find((d) => d.id === DS_DENTAL);

      expect(dental?.found_by).toBe('meaning');
      expect(dental?.similar_words?.map((s) => s.word.toLowerCase())).not.toContain('dental');
    });

    describe('a search word only in the text of a revision the site does not show yet', () => {
      // "orthodontic" is only in the scheduled revision's title. Its vector is stored ahead of publication, and here is
      // made close to "dental" and "orthodontist", which are in a shown revision's text.
      const ds = () => dbManager.getPublisherDataSource();

      beforeAll(async () => {
        await ds().query("UPDATE search_word_vector SET vector = '{1,0,0}' WHERE word = 'orthodontic'");
      });

      afterAll(async () => {
        await ds().query("UPDATE search_word_vector SET vector = '{0,0,1}' WHERE word = 'orthodontic'");
      });

      it('finds no similar words before the revision is published', async () => {
        const body = await search('orthodontic');
        const dental = body.data.find((d) => d.id === DS_DENTAL);

        expect(dental?.found_by).toBe('meaning');
        expect(dental?.similar_words).toEqual([]);
      });

      it('finds similar words once the revision is published', async () => {
        await ds().query(
          "UPDATE revision SET publish_at = now() - interval '1 minute', approved_at = now() - interval '1 minute' WHERE id = $1",
          [REV_SCHEDULED]
        );
        try {
          const body = await search('orthodontic');

          expect(body.data.find((d) => d.id === DS_DENTAL)?.similar_words).toEqual(
            expect.arrayContaining([{ word: 'Dental', similar_to: 'orthodontic' }])
          );
        } finally {
          await ds().query(
            "UPDATE revision SET publish_at = now() + interval '7 days', approved_at = now() + interval '7 days' WHERE id = $1",
            [REV_SCHEDULED]
          );
        }
      });

      it('finds similar words for a word with accents in the published text', async () => {
        await ds().query(
          "UPDATE revision SET publish_at = now() - interval '1 minute', approved_at = now() - interval '1 minute' WHERE id = $1",
          [REV_SCHEDULED]
        );
        await ds().query(
          "UPDATE revision_metadata SET title = 'Orthodóntic waiting times' WHERE revision_id = $1 AND language = 'en-GB'",
          [REV_SCHEDULED]
        );
        try {
          const body = await search('orthodontic');

          expect(body.data.find((d) => d.id === DS_DENTAL)?.similar_words).toEqual(
            expect.arrayContaining([{ word: 'Dental', similar_to: 'orthodontic' }])
          );
        } finally {
          await ds().query(
            "UPDATE revision_metadata SET title = 'Orthodontic waiting times' WHERE revision_id = $1 AND language = 'en-GB'",
            [REV_SCHEDULED]
          );
          await ds().query(
            "UPDATE revision SET publish_at = now() + interval '7 days', approved_at = now() + interval '7 days' WHERE id = $1",
            [REV_SCHEDULED]
          );
        }
      });
    });

    it('gives nothing when no search word has a vector', async () => {
      const body = await search('molars');

      for (const result of body.data) expect(result.similar_words).toEqual([]);
    });

    it('gives an empty list of similar words when the word vectors cannot be read', async () => {
      const ds = dbManager.getPublisherDataSource();
      const query = ds.query.bind(ds);
      const spy = jest.spyOn(ds, 'query').mockImplementation((sql: string, ...rest: unknown[]) => {
        if (sql.includes('FROM search_word_vector')) return Promise.reject(new Error('read failed'));
        return (query as (...args: unknown[]) => Promise<unknown>)(sql, ...rest);
      });
      try {
        const body = await search('teeth');

        expect(body.data.find((d) => d.id === DS_DENTAL)?.found_by).toBe('meaning');
        for (const result of body.data) expect(result.similar_words).toEqual([]);
      } finally {
        spy.mockRestore();
      }
    });

    it('makes no call to the model service beyond the one for the search', async () => {
      jest.mocked(embed).mockClear();

      await search('teeth');

      expect(jest.mocked(embed).mock.calls.map(([kind]) => kind)).toEqual(['query']);
    });

    it('gives no similar words when match details are off', async () => {
      config.search.matchDetails = false;
      try {
        const body = await search('teeth');

        for (const result of body.data) expect(result).not.toHaveProperty('similar_words');
      } finally {
        config.search.matchDetails = true;
      }
    });
  });
});
