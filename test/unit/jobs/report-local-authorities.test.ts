import { dbManager } from '../../../src/db/database-manager';
import { reportLocalAuthorities } from '../../../src/jobs/report-local-authorities';
import { localAuthorityReport } from '../../../src/services/local-authority-report';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/db/database-manager', () => ({
  dbManager: { initDataSources: jest.fn(), destroyDataSources: jest.fn() }
}));

jest.mock('../../../src/services/local-authority-report', () => ({
  localAuthorityReport: jest.fn()
}));

describe('reportLocalAuthorities', () => {
  let printed: string;

  beforeEach(() => {
    printed = '';
    jest.spyOn(process.stdout, 'write').mockImplementation((chunk) => {
      printed += String(chunk);
      return true;
    });
    jest.mocked(localAuthorityReport).mockReset().mockResolvedValue('the report');
    jest.mocked(dbManager.destroyDataSources).mockClear();
    process.exitCode = undefined;
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  afterAll(() => {
    process.exitCode = undefined;
  });

  it('prints the report and closes the database connections', async () => {
    await reportLocalAuthorities();

    expect(printed).toBe('the report\n');
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
    expect(process.exitCode).toBeUndefined();
  });

  it('says so, and exits with an error, when the mapping table is empty', async () => {
    jest.mocked(localAuthorityReport).mockResolvedValue(undefined);

    await reportLocalAuthorities();

    expect(printed).toContain('The mapping table is empty');
    expect(printed).toContain('seed:local-authorities');
    expect(process.exitCode).toBe(1);
  });

  it('exits with an error when the report fails', async () => {
    jest.mocked(localAuthorityReport).mockRejectedValue(new Error('no database'));

    await reportLocalAuthorities();

    expect(process.exitCode).toBe(1);
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
  });
});
