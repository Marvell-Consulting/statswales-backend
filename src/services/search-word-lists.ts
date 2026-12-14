import { config } from '../config';
import { logger } from '../utils/logger';

import { LoadResult, loadEnglishWords, loadWelshWordForms } from './search-words';

// Loads one word list and logs the outcome. Returns false if it failed.
const load = async (name: string, loader: () => Promise<LoadResult>): Promise<boolean> => {
  try {
    const result = await loader();
    logger.info(`search words: ${name} ${result.loaded ? 'loaded' : 'already loaded'} (${result.rows})`);
    return true;
  } catch (err) {
    logger.error(err, `search words: loading the ${name} failed`);
    return false;
  }
};

/**
 * Loads the word lists smart search uses (SW-1374), skipping any already loaded. The lists do not depend on each
 * other, so a failure loading one does not stop the other loading. Returns false if either failed. Run the
 * migrations first: it needs the search tables.
 */
export const loadWordLists = async (): Promise<boolean> => {
  const welsh = await load('Welsh word forms', () => loadWelshWordForms());
  const english = await load('English words', () => loadEnglishWords());
  return welsh && english;
};

/**
 * Loads the word lists as the server starts, when a smart search feature that uses them is on, so turning a feature
 * on needs no separate step. Each list loads only the first time, or when its file or rules change, which takes up
 * to about 20 seconds for both. After that, checking they are loaded takes under a second. A failure is logged and
 * does not stop the server starting, as smart search still works without the lists, only less well.
 */
export const loadWordListsOnStart = async (): Promise<void> => {
  if (!config.search.wordForms && !config.search.spelling) return;

  if (!(await loadWordLists())) {
    logger.warn('search words: starting without every word list, so smart search will correct and match less');
  }
};
