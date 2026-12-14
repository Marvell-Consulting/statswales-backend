import 'dotenv/config';
import 'reflect-metadata';

import { config } from '../config';
import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { backfillEmbeddings } from '../services/search-embeddings';

// Standalone entry point that brings the embeddings for smart search's search by meaning up to date (SW-1374). Run it
// once search by meaning is set up, and again after the model service changes model. Approving and unpublishing keep
// the embeddings up to date between runs. It skips revisions that are up to date, so it is safe to run at any time.
// It needs the model service's URL, but not search by meaning to be on.
export async function backfillSearchEmbeddings(): Promise<void> {
  if (!config.search.modelServiceUrl) {
    logger.error('backfill-search-embeddings: the model service has no URL, set SEARCH_MODEL_SERVICE_URL');
    process.exitCode = 1;
    return;
  }

  try {
    await dbManager.initDataSources();
    logger.info('backfill-search-embeddings: starting');

    const result = await backfillEmbeddings();
    logger.info(`backfill-search-embeddings: complete ${JSON.stringify(result)}`);
    if (result.failed > 0) process.exitCode = 1;
  } catch (err) {
    logger.error(err, 'backfill-search-embeddings: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'backfill-search-embeddings: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void backfillSearchEmbeddings();
