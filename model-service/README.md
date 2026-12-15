# Model service

A small service that turns text into embeddings, for smart search's search by meaning. The backend calls it to embed each search, and each dataset's title and summary when a revision is approved. The backend stores the embeddings and does the scoring, so this service holds no data and a restart loses nothing.

It runs as its own container, apart from the backend, because the model needs about 650 MB of memory.

## API

`GET /health` says the service is up and which model it runs:

```json
{ "ok": true, "model": "e5-large-instruct-trim-int8-v1", "threads": 1, "loadMs": 295, "rssMB": 391, "peakRssMB": 391 }
```

`POST /embed` embeds up to 100 texts, in a body of at most 5 MB:

```json
{ "kind": "query", "texts": ["people in work"] }
```

- `kind` is `query` for searches, which get the model's search instruction before them, or `document` for dataset text, which is embedded as it is.
- It returns `{ "model": "...", "vectors": [[1,024 numbers], ...], "ms": 41.5 }`, one vector for each text, in the order sent. Each vector has length 1, so the dot product of 2 vectors is their cosine similarity.
- Each text is embedded on its own, and one request at a time. The model runs in a worker thread, so `/health` answers straight away while a long text is being embedded. If the worker stops, the service stops too, so the platform starts it again.
- `model` names the model that made the vectors. Store it with each embedding, and only compare embeddings from the same model.
- A bad request gets a 400, a body over 5 MB a 413, and a failure a 500. If 20 requests are already waiting behind the one being embedded, it answers 503, so try again shortly.

## Settings

| Variable | Default | What it does |
| --- | --- | --- |
| `PORT` | `8080` | The port to listen on |
| `MODEL_DIR` | `/app/model` | The folder holding the model files |
| `THREADS` | `1` | The processor threads the model uses for each embedding |

The service stops at once with an error in its log if a setting is not valid.

## The model

The model is [intfloat/multilingual-e5-large-instruct](https://huggingface.co/intfloat/multilingual-e5-large-instruct) (MIT licence), changed in 2 ways:

1. Its vocabulary is cut to the 39,967 word pieces that English and Welsh text use, out of 250,002. The model is about 40% smaller and needs about 400 MB less memory, with the same search results. Text whose word pieces were all kept gets exactly the same embedding as from the original model. Other text may be split into smaller pieces, which can change its embedding slightly.
2. It is exported to ONNX and quantised to int8.

The files are too large for git, so they are in a release of this repo, [`model-e5-large-instruct-trim-int8-v1`](https://github.com/Marvell-Consulting/statswales-backend/releases/tag/model-e5-large-instruct-trim-int8-v1). The Dockerfile downloads them and checks their sha256. The archive's README.md says what is in it.

### Changing the model

1. Make the new model files, and a `model.json` with a new `name`. The backend uses only embeddings from the model the service names, so a new name makes the backend embed every dataset again.
2. Put the files in a folder named after the model, make a `.tar.gz` of the folder and publish it as a new release of this repo, tagged `model-<name>`.
3. Change the URL and the sha256 in the Dockerfile.

## Running it locally

Download and unpack the release archive, then:

```sh
npm ci --ignore-scripts
MODEL_DIR=/path/to/e5-large-instruct-trim-int8-v1 PORT=8091 npm start
```

## Tests

`npm test` runs the tests. Those that need the real model run only when `MODEL_DIR` is set to the model files:

```sh
MODEL_DIR=/path/to/e5-large-instruct-trim-int8-v1 npm test
```
