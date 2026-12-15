import 'dotenv/config';
import 'reflect-metadata';

import { config } from '../config';
import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { backfillWordVectors } from '../services/search-word-vectors';

// Standalone entry point that brings the word vectors for smart search's similar words up to date (SW-1374). Run it
// once search by meaning is set up, again after the model service changes model, and now and then to remove the
// vectors of words no revision uses. Approving a revision embeds its new words between runs. It skips words that are
// up to date, so it is safe to run at any time. It needs the model service's URL, but not search by meaning to be on.
export async function backfillSearchWordVectors(): Promise<void> {
  if (!config.search.modelServiceUrl) {
    logger.error('backfill-search-word-vectors: the model service has no URL, set SEARCH_MODEL_SERVICE_URL');
    process.exitCode = 1;
    return;
  }

  try {
    await dbManager.initDataSources();
    logger.info('backfill-search-word-vectors: starting');

    const result = await backfillWordVectors();
    logger.info(`backfill-search-word-vectors: complete ${JSON.stringify(result)}`);
    if (result.failed > 0) process.exitCode = 1;
  } catch (err) {
    logger.error(err, 'backfill-search-word-vectors: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'backfill-search-word-vectors: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void backfillSearchWordVectors();
