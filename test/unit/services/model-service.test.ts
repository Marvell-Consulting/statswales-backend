import http from 'node:http';
import { AddressInfo } from 'node:net';

import { config } from '../../../src/config';
import { embed, modelName, modelServiceConfigured } from '../../../src/services/model-service';

jest.mock('../../../src/config', () => ({
  config: { search: { meaning: true, modelServiceUrl: 'https://model.test', modelTimeoutMs: 500 } }
}));

const fetchMock = jest.fn();
const realFetch = global.fetch;

const answer = (status: number, body: unknown): Response =>
  ({ ok: status >= 200 && status < 300, status, json: async () => body }) as Response;

describe('the model service client', () => {
  beforeEach(() => {
    config.search.meaning = true;
    config.search.modelServiceUrl = 'https://model.test';
    fetchMock.mockReset();
    global.fetch = fetchMock as unknown as typeof fetch;
  });

  describe('modelServiceConfigured', () => {
    it('is true only when meaning is on and the model service has a URL', () => {
      expect(modelServiceConfigured()).toBe(true);

      config.search.modelServiceUrl = '';
      expect(modelServiceConfigured()).toBe(false);

      config.search.modelServiceUrl = 'https://model.test';
      config.search.meaning = false;
      expect(modelServiceConfigured()).toBe(false);
    });
  });

  describe('modelName', () => {
    it("asks the model service's health check for the name of its model", async () => {
      fetchMock.mockResolvedValue(answer(200, { ok: true, model: 'm1' }));

      await expect(modelName()).resolves.toBe('m1');

      expect(String(fetchMock.mock.calls[0][0])).toBe('https://model.test/health');
    });

    it('fails when the model service answers with an error or without a model name', async () => {
      fetchMock.mockResolvedValueOnce(answer(500, {}));
      await expect(modelName()).rejects.toThrow('the model service answered 500');

      fetchMock.mockResolvedValueOnce(answer(200, { ok: true }));
      await expect(modelName()).rejects.toThrow('the model service did not give its model name');

      fetchMock.mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => {
          throw new SyntaxError('Unexpected token <');
        }
      } as unknown as Response);
      await expect(modelName()).rejects.toThrow('the model service did not give its model name');
    });

    it('fails without calling the model service when it is not configured', async () => {
      config.search.modelServiceUrl = '';
      await expect(modelName()).rejects.toThrow('the model service is not configured');
      expect(fetchMock).not.toHaveBeenCalled();
    });
  });

  describe('embed', () => {
    it('posts the kind and texts to /embed and returns the model and one vector for each text', async () => {
      fetchMock.mockResolvedValue(
        answer(200, {
          model: 'm1',
          vectors: [
            [0.6, 0.8],
            [1, 0]
          ],
          ms: 3
        })
      );

      const result = await embed('document', ['a', 'b']);

      const [url, init] = fetchMock.mock.calls[0];
      expect(String(url)).toBe('https://model.test/embed');
      expect(init.method).toBe('POST');
      // eslint-disable-next-line @typescript-eslint/naming-convention
      expect(init.headers).toEqual({ 'Content-Type': 'application/json' });
      expect(JSON.parse(init.body)).toEqual({ kind: 'document', texts: ['a', 'b'] });
      expect(result.model).toBe('m1');
      expect(result.vectors).toHaveLength(2);
      expect(result.vectors[0]).toBeInstanceOf(Float32Array);
      expect(Array.from(result.vectors[0])).toEqual([Math.fround(0.6), Math.fround(0.8)]);
    });

    it('fails when the model service answers with an error', async () => {
      fetchMock.mockResolvedValue(answer(503, { error: 'busy' }));
      await expect(embed('query', ['a'])).rejects.toThrow('the model service answered 503');
    });

    it.each([
      ['no model name', ['a'], { vectors: [[1]] }],
      ['the wrong number of vectors', ['a'], { model: 'm1', vectors: [[1], [1]] }],
      ['a vector that is not numbers', ['a'], { model: 'm1', vectors: [['x']] }],
      ['an empty vector', ['a'], { model: 'm1', vectors: [[]] }],
      ['vectors of different lengths', ['a', 'b'], { model: 'm1', vectors: [[1, 2], [1]] }]
    ])('fails when the answer has %s', async (_name, texts, body) => {
      fetchMock.mockResolvedValue(answer(200, body));
      await expect(embed('query', texts)).rejects.toThrow('the model service gave an answer that is not embeddings');
    });

    it('fails with the same message when the answer is not JSON', async () => {
      fetchMock.mockResolvedValue({
        ok: true,
        status: 200,
        json: async () => {
          throw new SyntaxError('Unexpected token <');
        }
      } as unknown as Response);
      await expect(embed('query', ['a'])).rejects.toThrow('the model service gave an answer that is not embeddings');
    });

    it('gives up after the time limit', async () => {
      fetchMock.mockImplementation(
        (_url: string, init: RequestInit) =>
          new Promise((_resolve, reject) => {
            init.signal?.addEventListener('abort', () => reject(init.signal?.reason));
          })
      );

      await expect(embed('query', ['a'], 20)).rejects.toThrow();
    });

    it('gives up after the time limit when the answer starts but never finishes', async () => {
      global.fetch = realFetch;
      const server = http.createServer((_req, res) => {
        res.writeHead(200, ['Content-Type', 'application/json']);
        res.write('{"model":');
      });
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      config.search.modelServiceUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
      try {
        const started = Date.now();
        await expect(embed('query', ['a'], 100)).rejects.toThrow();
        expect(Date.now() - started).toBeLessThan(2000);
      } finally {
        server.closeAllConnections();
        server.close();
      }
    });

    it('fails without calling the model service when it is not configured', async () => {
      config.search.modelServiceUrl = '';
      await expect(embed('query', ['a'])).rejects.toThrow('the model service is not configured');
      expect(fetchMock).not.toHaveBeenCalled();
    });
  });
});
