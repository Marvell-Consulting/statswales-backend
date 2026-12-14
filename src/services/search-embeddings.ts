import crypto from 'node:crypto';

import { dbManager } from '../db/database-manager';
import { logger } from '../utils/logger';

import { embed, modelServiceConfigured } from './model-service';

// Embeddings of each revision's title and summary for smart search's search by meaning (SW-1374). They are stored in
// search_embedding when a revision is approved, and removed when it is unpublished. A failure here is only logged:
// search isn't worth blocking a publication for, and the backfill job picks up anything missed.

// Dataset text is longer than a search, so embedding a revision's languages is given longer than a search's limit.
const REVISION_TIMEOUT_MS = 20_000;

// The title and summary joined as the search trial and prototype embedded them.
export const documentText = (title?: string | null, summary?: string | null): string =>
  `${title ?? ''}. ${summary ?? ''}`.trim().replace(/^\.$/, '');

const sha256 = (text: string): string => crypto.createHash('sha256').update(text).digest('hex');

// Embeds a revision's title and summary in each language it has, and replaces any embeddings it had, from any model.
// Throws if the model service fails, leaving the revision's embeddings as they were.
export const embedRevision = async (revisionId: string): Promise<{ model: string; rows: number }> => {
  const ds = dbManager.getPublisherDataSource();
  const metadata = (await ds.query(
    'SELECT language, title, summary FROM revision_metadata WHERE revision_id = $1 ORDER BY language',
    [revisionId]
  )) as { language: string; title: string | null; summary: string | null }[];

  const texts = metadata
    .map((m) => ({ language: m.language, text: documentText(m.title, m.summary) }))
    .filter((t) => t.text !== '');
  if (texts.length === 0) return { model: '', rows: 0 };

  const { model, vectors } = await embed(
    'document',
    texts.map((t) => t.text),
    REVISION_TIMEOUT_MS
  );

  await ds.transaction(async (em) => {
    await em.query('DELETE FROM search_embedding WHERE revision_id = $1', [revisionId]);
    for (const [i, t] of texts.entries()) {
      await em.query(
        `INSERT INTO search_embedding (revision_id, language, model, text_hash, vector)
         VALUES ($1, $2, $3, $4, $5::real[])`,
        [revisionId, t.language, model, sha256(t.text), Array.from(vectors[i])]
      );
    }
  });

  return { model, rows: texts.length };
};

export const deleteRevisionEmbeddings = async (revisionId: string): Promise<void> => {
  await dbManager.getPublisherDataSource().query('DELETE FROM search_embedding WHERE revision_id = $1', [revisionId]);
};

// After a revision is approved, embed it, if search by meaning is on. A scheduled revision is embedded too, so it is
// ready when it is published: searches only use the revisions the site shows.
export const indexOnApproval = async (revisionId: string): Promise<void> => {
  if (!modelServiceConfigured()) return;
  try {
    const { model, rows } = await embedRevision(revisionId);
    logger.info(`search embeddings: embedded revision ${revisionId} with ${model} (${rows})`);
  } catch (err) {
    logger.error(err, `search embeddings: could not embed revision ${revisionId}, the backfill will try again`);
  }
};

// The revision the site shows for a dataset: the latest approved, published and not unpublished, as in the
// published-revision query searches use (getBaseSearchQuery in repositories/published-dataset.ts).
const shownRevision = async (datasetId: string): Promise<string | undefined> => {
  const found = (await dbManager.getPublisherDataSource().query(
    `SELECT id FROM revision
      WHERE dataset_id = $1 AND publish_at < now() AND approved_at < now() AND unpublished_at IS NULL
      ORDER BY publish_at DESC LIMIT 1`,
    [datasetId]
  )) as { id: string }[];
  return found[0]?.id;
};

const hasEmbeddings = async (revisionId: string): Promise<boolean> => {
  const found = (await dbManager
    .getPublisherDataSource()
    .query('SELECT 1 FROM search_embedding WHERE revision_id = $1 LIMIT 1', [revisionId])) as unknown[];
  return found.length > 0;
};

// After a revision is unpublished, remove its embeddings, whether or not search by meaning is on, as it may have been
// before. The site falls back to the dataset's previous published revision. If that has no embeddings and search by
// meaning is on, embed it in the background, so unpublishing doesn't wait for the model service. Until then it is
// found by keywords only.
export const indexOnUnpublish = async (datasetId: string, unpublishedRevisionId: string): Promise<void> => {
  try {
    await deleteRevisionEmbeddings(unpublishedRevisionId);
  } catch (err) {
    logger.error(err, `search embeddings: could not delete revision ${unpublishedRevisionId}'s embeddings`);
  }
  if (!modelServiceConfigured()) return;

  let fallback: string | undefined;
  try {
    fallback = await shownRevision(datasetId);
    if (!fallback || (await hasEmbeddings(fallback))) return;
  } catch (err) {
    logger.error(err, `search embeddings: could not find the revision dataset ${datasetId} falls back to`);
    return;
  }

  const revisionId = fallback;
  embedRevision(revisionId)
    .then(({ model, rows }) =>
      logger.info(`search embeddings: embedded revision ${revisionId} with ${model} (${rows})`)
    )
    .catch((err) =>
      logger.error(err, `search embeddings: could not embed revision ${revisionId}, the backfill will try again`)
    );
};
