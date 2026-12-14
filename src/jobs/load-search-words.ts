import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { loadWordLists } from '../services/search-word-lists';

// Standalone entry point that loads the word lists smart search uses (SW-1374). The server also loads them as it
// starts when a feature that uses them is on, so this is for loading them without a restart. It skips any file it
// has already loaded, so it is safe to run at any time. Run the migrations first: it needs the search tables.
export async function loadSearchWords(): Promise<void> {
  try {
    await dbManager.initDataSources();
    logger.info('load-search-words: starting');

    if (await loadWordLists()) {
      logger.info('load-search-words: complete');
    } else {
      process.exitCode = 1;
    }
  } catch (err) {
    logger.error(err, 'load-search-words: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'load-search-words: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void loadSearchWords();
