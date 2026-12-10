import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { loadEnglishWords, loadWelshWordForms } from '../services/search-words';

// Standalone entry point that loads the word lists smart search uses (SW-1374). It skips any file it has already
// loaded, so it is safe to run on every deploy. Run the migrations first: it needs the search tables.
async function main(): Promise<void> {
  try {
    await dbManager.initDataSources();
    logger.info('load-search-words: starting');
    const welsh = await loadWelshWordForms();
    const english = await loadEnglishWords();
    logger.info(
      `load-search-words: complete, Welsh word forms ${welsh.loaded ? 'loaded' : 'already loaded'} (${welsh.rows}), ` +
        `English words ${english.loaded ? 'loaded' : 'already loaded'} (${english.rows})`
    );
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

void main();
