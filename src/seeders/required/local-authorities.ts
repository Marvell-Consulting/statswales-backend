import 'dotenv/config';

import { logger } from '../../utils/logger';
import { publisherDataSource } from '../../db/publisher-source';
import { seedReferencePlaces } from '../../services/reference-places';

Promise.resolve()
  .then(async () => {
    if (!publisherDataSource.isInitialized) await publisherDataSource.initialize();
    logger.info('Starting LocalAuthoritiesSeeder...');
    const { places, mappings } = await seedReferencePlaces(publisherDataSource);
    logger.info(`Seeded ${places} places and ${mappings} mappings`);
  })
  .catch(async (err) => {
    logger.error(err);
    process.exitCode = 1;
  })
  .finally(async () => {
    if (publisherDataSource.isInitialized) await publisherDataSource.destroy();
  });
