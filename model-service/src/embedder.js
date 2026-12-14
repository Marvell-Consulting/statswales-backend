// Turns text into embeddings with the cut multilingual-e5-large-instruct int8 model, as the search trial did: the
// search instruction before searches, nothing before documents, at most 512 tokens, mean pooling over the tokens,
// then scaled to length 1, so a dot product of two embeddings is their cosine similarity.
import { readFileSync } from 'node:fs';
import path from 'node:path';

import { Tokenizer } from '@huggingface/tokenizers';
import * as ort from 'onnxruntime-node';

// e5-large-instruct expects this before each search, and nothing before the text it searches.
export const QUERY_INSTRUCTION =
  'Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery: ';

export const MAX_TOKENS = 512;

// The text's token ids between the start and end tokens. A long text keeps its first 510 tokens, as the model's own
// tokenizer does when it cuts a text to 512.
export const tokenIds = (tokenizer, text, { bos, eos }) => {
  const inner = tokenizer.encode(text, { add_special_tokens: false }).ids;
  return [bos, ...inner.slice(0, MAX_TOKENS - 2), eos];
};

// Averages one text's token vectors (length × dim numbers, one token after another), then scales the result to
// length 1.
export const meanPool = (data, length, dim) => {
  const v = new Float32Array(dim);
  for (let t = 0; t < length; t++) {
    for (let k = 0; k < dim; k++) v[k] += data[t * dim + k];
  }
  let norm = 0;
  for (let k = 0; k < dim; k++) {
    v[k] /= length;
    norm += v[k] * v[k];
  }
  norm = Math.sqrt(norm);
  if (!(norm > 0)) throw new Error('the model gave an embedding of length 0, which cannot be scaled to length 1');
  for (let k = 0; k < dim; k++) v[k] /= norm;
  return v;
};

// Embeds each text on its own. The int8 model works out its scaling for each batch as a whole, so a text embedded
// with others could get a slightly different embedding depending on what else was in the batch.
export const createEmbedder = ({ session, tokenizer, bos, eos }) => {
  const embedOne = async (text) => {
    const ids = tokenIds(tokenizer, text, { bos, eos });
    const dims = [1, ids.length];
    const out = await session.run({
      input_ids: new ort.Tensor('int64', BigInt64Array.from(ids, BigInt), dims),
      attention_mask: new ort.Tensor('int64', new BigInt64Array(ids.length).fill(1n), dims)
    });
    const hidden = out.last_hidden_state;
    return meanPool(hidden.data, ids.length, hidden.dims[2]);
  };

  return {
    embed: async (texts) => {
      const vectors = [];
      for (const text of texts) vectors.push(await embedOne(text));
      return vectors;
    }
  };
};

// Loads the model from a folder holding model-int8.onnx and its weights (model-int8.onnx.data), the tokenizer files
// and model.json, which names the model. The name goes back with every embedding, so the backend can tell which
// model made it.
export const loadEmbedder = async ({ dir, threads = 1 }) => {
  const read = (name) => JSON.parse(readFileSync(path.join(dir, name), 'utf8'));
  const { name } = read('model.json');
  if (typeof name !== 'string' || !name) throw new Error(`model.json in ${dir} has no name`);

  const tokenizer = new Tokenizer(read('tokenizer.json'), read('tokenizer_config.json'));
  const session = await ort.InferenceSession.create(path.join(dir, 'model-int8.onnx'), {
    executionProviders: ['cpu'],
    intraOpNumThreads: threads,
    interOpNumThreads: 1
  });
  const id = (token) => {
    const value = tokenizer.token_to_id(token);
    if (value === undefined || value === null) throw new Error(`the tokenizer has no ${token} token`);
    return value;
  };

  return { model: name, ...createEmbedder({ session, tokenizer, bos: id('<s>'), eos: id('</s>') }) };
};
