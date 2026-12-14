import { config } from '../config';
import { logger } from '../utils/logger';
import { isConnectionError, RetryOptions, retryWhileDatabaseUnreachable } from '../utils/startup';

import { LoadResult, loadEnglishWords, loadWelshWordForms } from './search-words';

// Loads one word list and logs the outcome. Returns false if it failed, or throws if the database could not be
// reached, so the caller can try again.
const load = async (name: string, loader: () => Promise<LoadResult>): Promise<boolean> => {
  try {
    const result = await loader();
    logger.info(`search words: ${name} ${result.loaded ? 'loaded' : 'already loaded'} (${result.rows})`);
    return true;
  } catch (err) {
    if (isConnectionError(err)) throw err;
    logger.error(err, `search words: loading the ${name} failed`);
    return false;
  }
};

/**
 * Loads the word lists smart search uses (SW-1374), skipping any already loaded. The lists do not depend on each
 * other, so a failure loading one does not stop the other loading, and it returns false if either failed. The
 * exception is a failure to reach the database, which would stop the other list loading too: it throws at once, so
 * the caller can try both again. Run the migrations first: it needs the search tables.
 */
export const loadWordLists = async (): Promise<boolean> => {
  const welsh = await load('Welsh word forms', () => loadWelshWordForms());
  const english = await load('English words', () => loadEnglishWords());
  return welsh && english;
};

/**
 * Loads the word lists as the server starts, when a smart search feature that uses them is on, so turning a feature
 * on needs no separate step. Each list loads only the first time, or when its file or rules change, which takes up
 * to about 20 seconds for both. After that, checking they are loaded takes under a second. If the database can't be
 * reached, it tries again, as the rest of start-up does. Any other failure is logged and does not stop the server
 * starting, as smart search still works without the lists, only less well.
 */
export const loadWordListsOnStart = async (retry: RetryOptions = {}): Promise<void> => {
  if (!config.search.wordForms && !config.search.spelling) return;

  if (!(await retryWhileDatabaseUnreachable(loadWordLists, retry))) {
    logger.warn('search words: starting without every word list, so smart search will correct and match less');
  }
};
