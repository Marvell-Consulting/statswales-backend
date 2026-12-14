import { dbManager } from '../../../src/db/database-manager';
import { Revision } from '../../../src/entities/dataset/revision';
import { User } from '../../../src/entities/user/user';
import { UserGroup } from '../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../src/enums/group-role';
import BlobStorage from '../../../src/services/blob-storage';
import { embed, modelName, modelServiceConfigured } from '../../../src/services/model-service';
import {
  backfillEmbeddings,
  deleteRevisionEmbeddings,
  documentText,
  embedRevision,
  indexOnApproval,
  indexOnUnpublish
} from '../../../src/services/search-embeddings';
import { logger } from '../../../src/utils/logger';
import { getTestUser, getTestUserGroup } from '../../helpers/get-test-user';
import { ensureWorkerDataSources, resetDatabase } from '../../helpers/reset-database';
import { addPublishedRevision, seedPublishedDataset } from '../../helpers/seed-published-dataset';

jest.mock('../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

jest.mock('../../../src/services/model-service', () => ({
  embed: jest.fn(),
  modelName: jest.fn(),
  modelServiceConfigured: jest.fn()
}));

const user: User = getTestUser('search embeddings test user');
let userGroup = getTestUserGroup('Search Embeddings Test Group');

const DS = '66666666-6666-4666-8666-666666666666';
const REV_1 = '66666666-6666-4666-8666-aaaaaaaaaaa1';
const DT_1 = '66666666-6666-4666-8666-bbbbbbbbbbb1';
const REV_2 = '66666666-6666-4666-8666-aaaaaaaaaaa2';
const DT_2 = '66666666-6666-4666-8666-bbbbbbbbbbb2';
// scheduled to publish tomorrow
const REV_3 = '66666666-6666-4666-8666-aaaaaaaaaaa3';
const DT_3 = '66666666-6666-4666-8666-bbbbbbbbbbb3';

type EmbeddingRow = { revision_id: string; language: string; model: string; text_hash: string; vector: number[] };

const rows = async (revisionId?: string): Promise<EmbeddingRow[]> =>
  dbManager.getPublisherDataSource().query(
    `SELECT revision_id, language, model, text_hash, vector FROM search_embedding
        WHERE $1::uuid IS NULL OR revision_id = $1::uuid ORDER BY revision_id, language, model`,
    [revisionId ?? null]
  ) as Promise<EmbeddingRow[]>;

// each text's vector is [its length, 1], so the tests can tell which text made which vector
const embedByLength = (model: string) => async (_kind: string, texts: string[]) => ({
  model,
  vectors: texts.map((t) => Float32Array.from([t.length, 1]))
});

const waitFor = async (check: () => Promise<boolean>): Promise<void> => {
  for (let i = 0; i < 50; i++) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error('timed out waiting');
};

describe('search embeddings', () => {
  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    await seedPublishedDataset({
      user,
      datasetId: DS,
      revisionId: REV_1,
      dataTableId: DT_1,
      publishAt: new Date(Date.now() - 2 * 24 * 60 * 60 * 1000),
      title: { en: 'Bus journeys', cy: 'Teithiau bws' },
      summary: { en: 'Passengers by quarter', cy: 'Teithwyr fesul chwarter' }
    });
    await addPublishedRevision({
      user,
      datasetId: DS,
      revisionId: REV_2,
      dataTableId: DT_2,
      previousRevisionId: REV_1,
      revisionIndex: 2,
      title: { en: 'Bus journeys, updated', cy: 'Teithiau bws, wedi diweddaru' },
      summary: { en: 'Passengers by month', cy: 'Teithwyr fesul mis' }
    });
    await addPublishedRevision({
      user,
      datasetId: DS,
      revisionId: REV_3,
      dataTableId: DT_3,
      previousRevisionId: REV_2,
      revisionIndex: 3,
      publishAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
      title: { en: 'Bus journeys, next', cy: 'Teithiau bws, nesaf' },
      summary: { en: 'Passengers by week', cy: 'Teithwyr fesul wythnos' }
    });
  });

  beforeEach(async () => {
    await dbManager.getPublisherDataSource().query('DELETE FROM search_embedding');
    await Revision.update(REV_2, { unpublishedAt: null });
    jest.mocked(embed).mockReset().mockImplementation(embedByLength('model-a'));
    jest.mocked(modelServiceConfigured).mockReset().mockReturnValue(true);
    jest.mocked(modelName).mockReset().mockResolvedValue('model-a');
  });

  it('joins a title and summary as the model was tested with', () => {
    expect(documentText('Bus journeys', 'Passengers by quarter')).toBe('Bus journeys. Passengers by quarter');
    expect(documentText('Bus journeys', null)).toBe('Bus journeys.');
    expect(documentText(null, 'Passengers by quarter')).toBe('Passengers by quarter');
    expect(documentText('  ', ' ')).toBe('');
    expect(documentText(null, null)).toBe('');
  });

  describe('embedRevision', () => {
    it("stores an embedding of each language's title and summary, with the model's name and the text's hash", async () => {
      const result = await embedRevision(REV_1);

      expect(result).toEqual({ model: 'model-a', rows: 2 });
      expect(embed).toHaveBeenCalledTimes(1);
      const [kind, texts] = jest.mocked(embed).mock.calls[0];
      expect(kind).toBe('document');
      expect(texts).toEqual(['Teithiau bws. Teithwyr fesul chwarter', 'Bus journeys. Passengers by quarter']);

      const stored = await rows(REV_1);
      expect(stored.map((r) => [r.language, r.model, r.vector])).toEqual([
        ['cy-GB', 'model-a', ['Teithiau bws. Teithwyr fesul chwarter'.length, 1]],
        ['en-GB', 'model-a', ['Bus journeys. Passengers by quarter'.length, 1]]
      ]);
      expect(stored[0].text_hash).toMatch(/^[0-9a-f]{64}$/);
      expect(stored[0].text_hash).not.toBe(stored[1].text_hash);
    });

    it("replaces the revision's embeddings, including those from another model", async () => {
      await embedRevision(REV_1);
      jest.mocked(embed).mockImplementation(embedByLength('model-b'));

      await embedRevision(REV_1);

      expect((await rows(REV_1)).map((r) => r.model)).toEqual(['model-b', 'model-b']);
    });

    it("removes the revision's embeddings when it has no text left to embed", async () => {
      await embedRevision(REV_1);
      const ds = dbManager.getPublisherDataSource();
      const saved = (await ds.query('SELECT language, title, summary FROM revision_metadata WHERE revision_id = $1', [
        REV_1
      ])) as { language: string; title: string; summary: string }[];
      try {
        await ds.query('UPDATE revision_metadata SET title = NULL, summary = NULL WHERE revision_id = $1', [REV_1]);

        expect(await embedRevision(REV_1)).toEqual({ model: '', rows: 0 });

        expect(await rows(REV_1)).toEqual([]);
      } finally {
        for (const m of saved) {
          await ds.query(
            'UPDATE revision_metadata SET title = $3, summary = $4 WHERE revision_id = $1 AND language = $2',
            [REV_1, m.language, m.title, m.summary]
          );
        }
      }
    });

    it('stores nothing for a revision unpublished while it was being embedded', async () => {
      await embedRevision(REV_2);
      jest.mocked(embed).mockImplementation(async (kind, texts) => {
        await Revision.update(REV_2, { unpublishedAt: new Date() });
        return embedByLength('model-a')(kind, texts);
      });

      expect(await embedRevision(REV_2)).toEqual({ model: 'model-a', rows: 0 });

      expect(await rows(REV_2)).toEqual([]);
    });

    it("leaves the revision's embeddings as they were if the model service fails", async () => {
      await embedRevision(REV_1);
      jest.mocked(embed).mockRejectedValue(new Error('down'));

      await expect(embedRevision(REV_1)).rejects.toThrow('down');

      expect(await rows(REV_1)).toHaveLength(2);
    });
  });

  it("deleteRevisionEmbeddings deletes only that revision's embeddings", async () => {
    await embedRevision(REV_1);
    await embedRevision(REV_2);

    await deleteRevisionEmbeddings(REV_2);

    expect((await rows()).map((r) => r.revision_id)).toEqual([REV_1, REV_1]);
  });

  describe('indexOnApproval', () => {
    it('embeds the approved revision', async () => {
      await indexOnApproval(REV_2);
      expect(await rows(REV_2)).toHaveLength(2);
    });

    it('does nothing when search by meaning is off or has no model service', async () => {
      jest.mocked(modelServiceConfigured).mockReturnValue(false);

      await indexOnApproval(REV_2);

      expect(embed).not.toHaveBeenCalled();
      expect(await rows()).toEqual([]);
    });

    it('logs a failure rather than throwing, so approval goes ahead', async () => {
      const error = jest.spyOn(logger, 'error').mockImplementation(() => logger);
      jest.mocked(embed).mockRejectedValue(new Error('down'));

      await expect(indexOnApproval(REV_2)).resolves.toBeUndefined();

      expect(error).toHaveBeenCalledWith(expect.any(Error), expect.stringContaining(REV_2));
      error.mockRestore();
    });
  });

  describe('indexOnUnpublish', () => {
    it("deletes the unpublished revision's embeddings, and embeds the revision the site falls back to", async () => {
      await embedRevision(REV_2);
      await Revision.update(REV_2, { unpublishedAt: new Date() });

      await indexOnUnpublish(DS, REV_2);

      expect(await rows(REV_2)).toEqual([]);
      await waitFor(async () => (await rows(REV_1)).length === 2);
    });

    it('embeds the fallback revision again even when it has embeddings, as they may be from an older model', async () => {
      await embedRevision(REV_1);
      await embedRevision(REV_2);
      jest.mocked(embed).mockImplementation(embedByLength('model-b'));
      await Revision.update(REV_2, { unpublishedAt: new Date() });

      await indexOnUnpublish(DS, REV_2);

      await waitFor(async () => {
        const stored = await rows(REV_1);
        return stored.length === 2 && stored.every((r) => r.model === 'model-b');
      });
    });

    it("deletes the unpublished revision's embeddings even when search by meaning is off, without embedding anything", async () => {
      await embedRevision(REV_2);
      jest.mocked(embed).mockClear();
      jest.mocked(modelServiceConfigured).mockReturnValue(false);
      await Revision.update(REV_2, { unpublishedAt: new Date() });

      await indexOnUnpublish(DS, REV_2);
      await new Promise((resolve) => setTimeout(resolve, 100));

      expect(await rows()).toEqual([]);
      expect(embed).not.toHaveBeenCalled();
    });

    it('logs a failure to embed the fallback rather than throwing', async () => {
      const error = jest.spyOn(logger, 'error').mockImplementation(() => logger);
      jest.mocked(embed).mockRejectedValue(new Error('down'));
      await Revision.update(REV_2, { unpublishedAt: new Date() });

      await expect(indexOnUnpublish(DS, REV_2)).resolves.toBeUndefined();

      await waitFor(async () => error.mock.calls.length > 0);
      expect(error).toHaveBeenCalledWith(expect.any(Error), expect.stringContaining(REV_1));
      error.mockRestore();
    });
  });

  describe('backfillEmbeddings', () => {
    const embeddedRevisions = async (): Promise<string[]> => [...new Set((await rows()).map((r) => r.revision_id))];

    it('embeds the revision each dataset shows and any scheduled revision, but not older ones', async () => {
      const result = await backfillEmbeddings();

      expect(result).toEqual({ model: 'model-a', revisions: 2, embedded: 2, failed: 0, removed: 0 });
      expect(await embeddedRevisions()).toEqual([REV_2, REV_3]);
    });

    it('embeds a revision the site will show once its approval time passes', async () => {
      const ds = dbManager.getPublisherDataSource();
      const [saved] = (await ds.query('SELECT approved_at, publish_at FROM revision WHERE id = $1', [REV_3])) as {
        approved_at: Date;
        publish_at: Date;
      }[];
      try {
        await ds.query(
          `UPDATE revision SET approved_at = now() + interval '1 hour', publish_at = now() - interval '1 hour' WHERE id = $1`,
          [REV_3]
        );

        await backfillEmbeddings();

        expect(await embeddedRevisions()).toEqual([REV_2, REV_3]);
      } finally {
        await ds.query('UPDATE revision SET approved_at = $2, publish_at = $3 WHERE id = $1', [
          REV_3,
          saved.approved_at,
          saved.publish_at
        ]);
      }
    });

    it('leaves revisions alone when their embeddings are from the same model and text', async () => {
      await backfillEmbeddings();
      jest.mocked(embed).mockClear();

      const result = await backfillEmbeddings();

      expect(embed).not.toHaveBeenCalled();
      expect(result).toEqual({ model: 'model-a', revisions: 2, embedded: 0, failed: 0, removed: 0 });
    });

    it('embeds a revision again when its text has changed', async () => {
      await backfillEmbeddings();
      const ds = dbManager.getPublisherDataSource();
      const [{ title }] = (await ds.query(
        `SELECT title FROM revision_metadata WHERE revision_id = $1 AND language = 'en-GB'`,
        [REV_2]
      )) as { title: string }[];
      try {
        await ds.query(
          `UPDATE revision_metadata SET title = 'Bus trips' WHERE revision_id = $1 AND language = 'en-GB'`,
          [REV_2]
        );

        const result = await backfillEmbeddings();

        expect(result.embedded).toBe(1);
        expect(jest.mocked(embed).mock.calls.at(-1)?.[1]).toContain('Bus trips. Passengers by month');
      } finally {
        await ds.query(`UPDATE revision_metadata SET title = $2 WHERE revision_id = $1 AND language = 'en-GB'`, [
          REV_2,
          title
        ]);
      }
    });

    it('replaces embeddings from another model', async () => {
      await backfillEmbeddings();
      jest.mocked(modelName).mockResolvedValue('model-b');
      jest.mocked(embed).mockImplementation(embedByLength('model-b'));

      const result = await backfillEmbeddings();

      expect(result.embedded).toBe(2);
      expect(new Set((await rows()).map((r) => r.model))).toEqual(new Set(['model-b']));
    });

    it('removes the embeddings of revisions the site no longer shows or will show', async () => {
      await embedRevision(REV_1);
      await embedRevision(REV_2);
      await Revision.update(REV_2, { unpublishedAt: new Date() });

      const result = await backfillEmbeddings();

      expect(result.removed).toBe(2);
      // with REV_2 unpublished, the site falls back to REV_1
      expect(await embeddedRevisions()).toEqual([REV_1, REV_3]);
    });

    it('carries on past a revision that fails, and counts it', async () => {
      jest.mocked(embed).mockRejectedValueOnce(new Error('down'));
      const error = jest.spyOn(logger, 'error').mockImplementation(() => logger);

      const result = await backfillEmbeddings();

      expect(result).toMatchObject({ embedded: 1, failed: 1 });
      expect(error).toHaveBeenCalledTimes(1);
      error.mockRestore();
    });

    it('stops after too many failures in a row', async () => {
      jest.mocked(embed).mockRejectedValue(new Error('down'));
      const error = jest.spyOn(logger, 'error').mockImplementation(() => logger);

      await expect(backfillEmbeddings({ maxFailuresInARow: 1 })).rejects.toThrow('stopped after 1 failures in a row');

      expect(embed).toHaveBeenCalledTimes(1);
      error.mockRestore();
    });

    it('fails before changing anything when the model service cannot be reached', async () => {
      await embedRevision(REV_1);
      jest.mocked(modelName).mockRejectedValue(new Error('down'));

      await expect(backfillEmbeddings()).rejects.toThrow('down');

      expect(await embeddedRevisions()).toEqual([REV_1]);
    });
  });
});
