const mockLogger = { info: jest.fn(), warn: jest.fn() };

jest.mock('../../../src/utils/logger', () => ({
  logger: { child: () => mockLogger }
}));

jest.mock('../../../src/services/duckdb', () => ({
  getDuckDBMemoryUsage: jest.fn()
}));

import { getDuckDBMemoryUsage } from '../../../src/services/duckdb';
import { logMemoryUsage, startMemoryMonitor, stopMemoryMonitor } from '../../../src/services/memory-monitor';

const mockGetDuckDBMemoryUsage = getDuckDBMemoryUsage as jest.MockedFunction<typeof getDuckDBMemoryUsage>;
const MIB = 1024 * 1024;

// Enough microtask turns for a tick's logMemoryUsage, catch and finally to settle.
const flushPromises = async (): Promise<void> => {
  for (let i = 0; i < 10; i++) {
    await Promise.resolve();
  }
};

describe('memory monitor', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    mockGetDuckDBMemoryUsage.mockResolvedValue(undefined);
  });

  afterEach(() => {
    stopMemoryMonitor();
    jest.useRealTimers();
  });

  describe('logMemoryUsage', () => {
    test('logs the process memory breakdown in MiB', async () => {
      await logMemoryUsage();

      expect(mockLogger.info).toHaveBeenCalledTimes(1);
      const [fields, message] = mockLogger.info.mock.calls[0];
      expect(message).toBe('Memory usage');
      expect(fields).toMatchObject({ event: 'memory_usage' });
      for (const key of ['rssMiB', 'heapUsedMiB', 'heapTotalMiB', 'heapLimitMiB', 'externalMiB', 'arrayBuffersMiB']) {
        expect(Number.isInteger(fields[key])).toBe(true);
      }
      expect(fields.heapLimitMiB).toBeGreaterThan(0);
    });

    test('reports DuckDB as null when it has not started', async () => {
      await logMemoryUsage();

      const [fields] = mockLogger.info.mock.calls[0];
      expect(fields.duckdbMemoryMiB).toBeNull();
      expect(fields.duckdbTemporaryStorageMiB).toBeNull();
    });

    test("includes DuckDB's memory in MiB once it has started", async () => {
      mockGetDuckDBMemoryUsage.mockResolvedValue({ memoryBytes: 300 * MIB, temporaryStorageBytes: 12 * MIB });

      await logMemoryUsage();

      const [fields] = mockLogger.info.mock.calls[0];
      expect(fields.duckdbMemoryMiB).toBe(300);
      expect(fields.duckdbTemporaryStorageMiB).toBe(12);
    });

    test('still logs the process memory when DuckDB cannot be read', async () => {
      mockGetDuckDBMemoryUsage.mockRejectedValue(new Error('connection failed'));

      await logMemoryUsage();

      expect(mockLogger.warn).toHaveBeenCalledWith(expect.any(Error), 'Could not read DuckDB memory usage');
      const [fields] = mockLogger.info.mock.calls[0];
      expect(fields.rssMiB).toBeGreaterThan(0);
      expect(fields.duckdbMemoryMiB).toBeNull();
    });
  });

  describe('startMemoryMonitor', () => {
    test('logs at start-up and then once per interval', async () => {
      jest.useFakeTimers();

      startMemoryMonitor(1000);
      await flushPromises();
      expect(mockLogger.info).toHaveBeenCalledTimes(1);

      jest.advanceTimersByTime(1000);
      await flushPromises();
      expect(mockLogger.info).toHaveBeenCalledTimes(2);

      jest.advanceTimersByTime(1000);
      await flushPromises();
      jest.advanceTimersByTime(1000);
      await flushPromises();
      expect(mockLogger.info).toHaveBeenCalledTimes(4);
    });

    test('does nothing, and warns, when the interval is not a number', async () => {
      jest.useFakeTimers();

      startMemoryMonitor(Number.NaN);
      jest.advanceTimersByTime(10000);
      await flushPromises();

      expect(mockLogger.info).not.toHaveBeenCalled();
      expect(mockLogger.warn).toHaveBeenCalledWith(expect.stringContaining('not a number'));
    });

    test('skips a tick while the previous one is still running', async () => {
      jest.useFakeTimers();
      let finishRead: (value: undefined) => void = () => undefined;
      mockGetDuckDBMemoryUsage.mockReturnValue(
        new Promise((resolve) => {
          finishRead = resolve;
        })
      );

      startMemoryMonitor(1000);
      jest.advanceTimersByTime(3000);
      await flushPromises();
      expect(mockGetDuckDBMemoryUsage).toHaveBeenCalledTimes(1);

      // once the slow read finishes, the next tick runs again
      finishRead(undefined);
      await flushPromises();
      jest.advanceTimersByTime(1000);
      await flushPromises();
      expect(mockGetDuckDBMemoryUsage).toHaveBeenCalledTimes(2);
    });

    test('does nothing when the interval is 0', async () => {
      jest.useFakeTimers();

      startMemoryMonitor(0);
      jest.advanceTimersByTime(10000);
      await flushPromises();

      expect(mockLogger.info).not.toHaveBeenCalled();
    });

    test('starts only one timer if called twice', async () => {
      jest.useFakeTimers();

      startMemoryMonitor(1000);
      startMemoryMonitor(1000);
      await flushPromises();
      jest.advanceTimersByTime(1000);
      await flushPromises();

      expect(mockLogger.info).toHaveBeenCalledTimes(2);
    });

    test('stops logging once stopped', async () => {
      jest.useFakeTimers();

      startMemoryMonitor(1000);
      await flushPromises();
      stopMemoryMonitor();
      jest.advanceTimersByTime(5000);
      await flushPromises();

      expect(mockLogger.info).toHaveBeenCalledTimes(1);
    });
  });
});
