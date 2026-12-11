import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { LoadResult, loadEnglishWords, loadWelshWordForms } from '../services/search-words';

// Loads one word list and logs the outcome. Returns false if it failed.
const load = async (name: string, loader: () => Promise<LoadResult>): Promise<boolean> => {
  try {
    const result = await loader();
    logger.info(`load-search-words: ${name} ${result.loaded ? 'loaded' : 'already loaded'} (${result.rows})`);
    return true;
  } catch (err) {
    logger.error(err, `load-search-words: loading the ${name} failed`);
    return false;
  }
};

// Standalone entry point that loads the word lists smart search uses (SW-1374). It skips any file it has already
// loaded, so it is safe to run on every deploy. Run the migrations first: it needs the search tables.
export async function loadSearchWords(): Promise<void> {
  try {
    await dbManager.initDataSources();
    logger.info('load-search-words: starting');

    // the lists do not depend on each other, so a failure loading one does not stop the other loading
    const welsh = await load('Welsh word forms', () => loadWelshWordForms());
    const english = await load('English words', () => loadEnglishWords());

    if (welsh && english) {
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
