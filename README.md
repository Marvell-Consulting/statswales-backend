# StatsWales Backend Service

This service is currently in beta and under active development, some features maybe incomplete, not working or missing.

## Requirements

-   Node 20+
-   PostgreSQL 16+
-   Azure Datalake / Blob Storage
-   Docker

### Special requirements for windows

- Git bash

## Configuration

Copy the [.env-example](.env-example) file to `.env` and provide the missing values. The default dev setup uses Postgres
running in a Docker container for the datastore. Before running the service for the first time, the database schema must
be created and the initial data fixtures for the service need to be loaded.

```bash
# install dependencies
npm install

# start the database container
docker compose up -d db-dev

# run the migration(s)
npm run migration:run

# seed the db
npm run seed:required

# load the Welsh word forms and English word list that smart search uses
npm run search:load-words

# optional: embed the published datasets for search by meaning, once the model service is running
# and SEARCH_MODEL_SERVICE_URL is set (see model-service/README.md)
npm run search:backfill-embeddings

# optional: embed the words of the published datasets for smart search's similar words, once the model service is
# running
npm run search:backfill-word-vectors

# optional: copy the published datasets' filter values for smart search's filter value search. This also stores the
# standard code of each Welsh local authority, so run seed:required first
npm run search:backfill-filter-values

# optional: report which of those values map to the Welsh local authorities
npm run search:report-local-authorities
```

## Running the service

Once the database is populated, you can start the app:

```bash
npm run dev
```

This will start the DB container in the background and run the app. The service should then be available on port 3001
by default (or whatever you specified for `BACKEND_PORT`).

### Special notes for windows

On occasion the redis connection will timeout on start up.  When this happens kill the instance of the backend and
try again.  This behaviour has not been seen on Mac or Linux systems.

## Testing the service

You can run the code checks and tests individually:

```bash
npm run prettier:fix
npm run lint:fix
npm run test
```

or all of them with one command:

```bash
npm run check
```

You can run the checks and then start the service with:

```bash
npm run dev:check
```

### Seeds for the frontend e2e tests

There are a number of fixtures (e.g. test users and sample datasets) used by the frontend e2e tests stored in
`/test/fixtures`. These must be loaded into the dev or test database before the e2e tests are run:

```bash
npm run seed:ci
```

## Data migrations

The database schema is managed with [TypeORM](https://typeorm.io/) migrations.

The Docker image sets `DB_RUN_MIGRATIONS_ON_START=true`, so a deployed server runs any pending migrations itself once it has connected to the database. If it can't reach the database, it keeps trying, and `/healthcheck/ready` returns 503 until it has connected and migrated. Locally, run migrations yourself with the commands below.

Display the existing migrations:

```bash
npm run migration:show
```

Run any unexecuted migrations:

```bash
npm run migration:run
```

Rollback the most recent migration:

```bash
npm run migration:revert
```

Generate a new migration file after updating the entities (this does not execute the migration):

```bash
npm run migration:generate -- ./src/migration/<name>
```

e.g.
```bash
npm run migration:generate -- ./src/migration/initial-schema
```

## Analysing production logs

A DuckDB-powered script is available for analysing Azure log exports. It parses the JSON `Log_s` column and generates
a markdown report covering errors, performance, status codes, abuse detection, coverage gaps, and time-of-day patterns.

```bash
npm run --silent analyse-logs -- ./path/to/logs.csv > report.md
```

The CSV should be an Azure Container Apps log export containing a `Log_s` column with JSON-formatted log entries.
The script filters out non-JSON rows automatically.

The report sections are modular — see `scripts/analyse-logs/sections/` to add or modify analysis sections.

## Deploying the service

The app is deployed as a container, based on [Dockerfile](Dockerfile).

## Service healthcheck

There a several routes for checking service availability and container health. A successful healthcheck will return a
200 response with the following body:
```
{ message: 'success' }
```

An endpoint to report if the service has started up:
```
GET /heathcheck
```

An endpoint that reports if the service is ready to receive requests. It checks for both a database connection and a
file store connection:
```
GET /healthcheck/ready
```

An endpoint that reports if the service is still in a healthy state. This is currently an alias for the
`/healthcheck/ready` route above.
```
GET /healthcheck/live
```
