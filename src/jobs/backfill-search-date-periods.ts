import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { backfillDatePeriods } from '../services/search-date-periods';

// Standalone entry point that brings the copies of the date periods for smart search's search by year up to date
// (SW-1374). Run it once before search by year is turned on. Approving and unpublishing keep the copies up to
// date between runs. Copying a revision replaces what it had, so it is safe to run at any time.
export async function backfillSearchDatePeriods(): Promise<void> {
  try {
    await dbManager.initDataSources();
    logger.info('backfill-search-date-periods: starting');

    const result = await backfillDatePeriods();
    logger.info(`backfill-search-date-periods: complete ${JSON.stringify(result)}`);
    if (result.failed > 0) process.exitCode = 1;
  } catch (err) {
    logger.error(err, 'backfill-search-date-periods: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'backfill-search-date-periods: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void backfillSearchDatePeriods();
