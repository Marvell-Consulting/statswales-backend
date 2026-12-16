import crypto from 'node:crypto';

import { dbManager } from '../db/database-manager';
import { logger } from '../utils/logger';

import { embed, modelName, modelServiceConfigured } from './model-service';

// Embeddings of each revision's title and summary for smart search's search by meaning (SW-1374). They are stored in
// search_embedding when a revision is approved, and removed when it is unpublished. A failure here is only logged:
// search isn't worth blocking a publication for, and the backfill job picks up anything missed.

// Dataset text is longer than a search, so embedding a revision's languages is given longer than a search's limit.
const REVISION_TIMEOUT_MS = 20_000;

// The title and summary joined as the search trial and prototype embedded them: "title. summary", or "title." when
// there is no summary.
export const documentText = (title?: string | null, summary?: string | null): string => {
  const t = title?.trim() ?? '';
  const s = summary?.trim() ?? '';
  if (!t) return s;
  return `${t}. ${s}`.trim();
};

const sha256 = (text: string): string => crypto.createHash('sha256').update(text).digest('hex');

// Embeds a revision's title and summary in each language it has, and replaces any embeddings it had, from any model.
// A revision with no text, or one unpublished while it was being embedded, is left with none. Throws if the model
// service fails, leaving the revision's embeddings as they were.
export const embedRevision = async (revisionId: string): Promise<{ model: string; rows: number }> => {
  const ds = dbManager.getPublisherDataSource();
  const metadata = (await ds.query(
    'SELECT language, title, summary FROM revision_metadata WHERE revision_id = $1 ORDER BY language',
    [revisionId]
  )) as { language: string; title: string | null; summary: string | null }[];

  const texts = metadata
    .map((m) => ({ language: m.language, text: documentText(m.title, m.summary) }))
    .filter((t) => t.text !== '');
  if (texts.length === 0) {
    await deleteRevisionEmbeddings(revisionId);
    return { model: '', rows: 0 };
  }

  const { model, vectors } = await embed(
    'document',
    texts.map((t) => t.text),
    REVISION_TIMEOUT_MS
  );

  return ds.transaction(async (em) => {
    await em.query('DELETE FROM search_embedding WHERE revision_id = $1', [revisionId]);
    // unpublishing marks the revision before deleting its embeddings, so if it is marked now its embeddings must not
    // be stored, and if it is marked after this, they are deleted after it
    const live = (await em.query('SELECT 1 FROM revision WHERE id = $1 AND unpublished_at IS NULL', [
      revisionId
    ])) as unknown[];
    if (live.length === 0) return { model, rows: 0 };

    for (const [i, t] of texts.entries()) {
      await em.query(
        `INSERT INTO search_embedding (revision_id, language, model, text_hash, vector)
         VALUES ($1, $2, $3, $4, $5::real[])`,
        [revisionId, t.language, model, sha256(t.text), Array.from(vectors[i])]
      );
    }
    return { model, rows: texts.length };
  });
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

// The dataset's latest approved, published and not unpublished revision, which the site shows. This checks only the
// revision, not the dataset: a search also leaves out datasets that are archived with a redirect, and applies that when
// it runs, so the embeddings stay ready if that changes.
export const shownRevision = async (datasetId: string): Promise<string | undefined> => {
  const found = (await dbManager.getPublisherDataSource().query(
    `SELECT id FROM revision
      WHERE dataset_id = $1 AND publish_at < now() AND approved_at < now() AND unpublished_at IS NULL
      ORDER BY publish_at DESC LIMIT 1`,
    [datasetId]
  )) as { id: string }[];
  return found[0]?.id;
};

// After a revision is unpublished, remove its embeddings, whether or not search by meaning is on, as it may have been
// before. The site falls back to the dataset's previous published revision. If search by meaning is on, embed that
// again in the background, so unpublishing doesn't wait for the model service. It is embedded again even if it has
// embeddings, as they may be from an older model; unpublishing is rare, and this is 1 call to the model service.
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
    if (!fallback) return;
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

// The revision each dataset shows, as in shownRevision
export const SHOWN_REVISIONS = `
  SELECT id FROM (
    SELECT DISTINCT ON (dataset_id) id FROM revision
     WHERE publish_at < now() AND approved_at < now() AND unpublished_at IS NULL
     ORDER BY dataset_id, publish_at DESC
  ) shown`;

// The revisions that need embeddings: the one each dataset shows, and any approved revision the site will show later,
// once its publish or approval time passes, so its embeddings are ready.
export const REVISIONS_TO_EMBED = `${SHOWN_REVISIONS}
  UNION
  SELECT id FROM revision
   WHERE approved_at IS NOT NULL AND unpublished_at IS NULL AND (publish_at >= now() OR approved_at >= now())`;

const DEFAULT_MAX_FAILURES_IN_A_ROW = 5;
const PROGRESS_EVERY = 50;

export interface BackfillResult {
  model: string;
  // revisions that need embeddings, whether or not they are up to date
  revisions: number;
  // revisions embedded in this run
  embedded: number;
  // revisions that could not be embedded
  failed: number;
  // embeddings removed, of revisions that no longer need them
  removed: number;
}

// Brings search_embedding up to date with the model the model service is running. It removes the embeddings of
// revisions that no longer need them, then embeds each revision that needs embeddings and has none from this model of
// its current text. It skips revisions that are up to date, so it is safe to run again, and picks up where a run that
// stopped left off. It carries on past a revision that fails, but stops after maxFailuresInARow, as the model service
// is then probably down.
export const backfillEmbeddings = async ({
  maxFailuresInARow = DEFAULT_MAX_FAILURES_IN_A_ROW
} = {}): Promise<BackfillResult> => {
  const model = await modelName(REVISION_TIMEOUT_MS);
  const ds = dbManager.getPublisherDataSource();

  const [{ removed }] = (await ds.query(`
    WITH deleted AS (DELETE FROM search_embedding WHERE revision_id NOT IN (${REVISIONS_TO_EMBED}) RETURNING 1)
    SELECT count(*)::int AS removed FROM deleted
  `)) as { removed: number }[];

  const languages = (await ds.query(
    `SELECT rm.revision_id, rm.title, rm.summary, se.text_hash
       FROM revision_metadata rm
       LEFT JOIN search_embedding se
         ON se.revision_id = rm.revision_id AND se.language = rm.language AND se.model = $1
      WHERE rm.revision_id IN (${REVISIONS_TO_EMBED})
      ORDER BY rm.revision_id, rm.language`,
    [model]
  )) as { revision_id: string; title: string | null; summary: string | null; text_hash: string | null }[];

  const upToDate = new Map<string, boolean>();
  for (const l of languages) {
    const text = documentText(l.title, l.summary);
    const current = text ? l.text_hash === sha256(text) : l.text_hash === null;
    upToDate.set(l.revision_id, (upToDate.get(l.revision_id) ?? true) && current);
  }
  const toEmbed = [...upToDate].filter(([, current]) => !current).map(([revisionId]) => revisionId);
  logger.info(
    `search embeddings backfill: ${upToDate.size} revisions need embeddings from ${model}, ${toEmbed.length} to embed, ` +
      `${removed} old embeddings removed`
  );

  let embedded = 0;
  let failed = 0;
  let failuresInARow = 0;
  for (const [i, revisionId] of toEmbed.entries()) {
    try {
      await embedRevision(revisionId);
      embedded++;
      failuresInARow = 0;
    } catch (err) {
      failed++;
      failuresInARow++;
      logger.error(err, `search embeddings backfill: could not embed revision ${revisionId}`);
      if (failuresInARow >= maxFailuresInARow) {
        throw new Error(`search embeddings backfill: stopped after ${failuresInARow} failures in a row`);
      }
    }
    if ((i + 1) % PROGRESS_EVERY === 0) {
      logger.info(`search embeddings backfill: ${i + 1} of ${toEmbed.length} done, ${failed} failed`);
    }
  }

  return { model, revisions: upToDate.size, embedded, failed, removed };
};
