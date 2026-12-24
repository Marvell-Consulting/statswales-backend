import 'dotenv/config';
import 'reflect-metadata';

import { logger } from '../utils/logger';
import { dbManager } from '../db/database-manager';
import { localAuthorityReport } from '../services/local-authority-report';

// Standalone entry point that prints how well the copied filter values map to the Welsh local authorities. It only
// reads, so it is safe to run at any time.
export async function reportLocalAuthorities(): Promise<void> {
  try {
    await dbManager.initDataSources();

    const report = await localAuthorityReport();
    if (report === undefined) {
      process.stdout.write(
        'The mapping table is empty, or could not be read, so there is nothing to report. Run npm run ' +
          'seed:local-authorities first.\n'
      );
      process.exitCode = 1;
    } else {
      process.stdout.write(`${report}\n`);
    }
  } catch (err) {
    logger.error(err, 'report-local-authorities: job failed');
    process.exitCode = 1;
  } finally {
    try {
      await dbManager.destroyDataSources();
    } catch (err) {
      logger.error(err, 'report-local-authorities: failed to destroy datasources');
      process.exitCode = 1;
    }
  }
}

if (require.main === module) void reportLocalAuthorities();
