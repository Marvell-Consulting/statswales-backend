import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { backfillFilterValues } from '../services/search-filter-values';

// Standalone entry point that brings the copies of the filter values for smart search's filter value search up to date
// (SW-1374). Run it once before filter value search is turned on. Approving and unpublishing keep the copies up to
// date between runs. Copying a revision replaces what it had, so it is safe to run at any time.
export async function backfillSearchFilterValues(): Promise<void> {
  try {
    await dbManager.initDataSources();
    logger.info('backfill-search-filter-values: starting');

    const result = await backfillFilterValues();
    logger.info(`backfill-search-filter-values: complete ${JSON.stringify(result)}`);
    if (result.failed > 0) process.exitCode = 1;
  } catch (err) {
    logger.error(err, 'backfill-search-filter-values: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'backfill-search-filter-values: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void backfillSearchFilterValues();
