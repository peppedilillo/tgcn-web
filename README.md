# tgcn-web

Read NASA GCN Circulars from Kafka, parse them, and serve them over HTTP.


## Applications

| Command | Purpose |
| --- | --- |
| `tgcn-web api [--reload]` | Serve the HTTP API. Use reload during development. |
| `tgcn-web consumer [--initialize-offsets]` | Read NASA’s `gcn.circulars` topic and queue new revisions. The flag sets a new group’s starting offsets and exits. |
| `tgcn-web worker` | Parse queued revisions using `tgcn-config.json` and save the results. |
| `tgcn-web migrate [--configure-roles]` | Upgrade the schema. The Compose migration also sets up the reader and writer logins. |
| `backfill CIRCULARS_JSONL PARSED_JSONL` | Import matching lines from two files in one transaction. |


## Development setup

From the repository root:

```sh
cp .env.development.example .env.development
```

Set three distinct passwords in `.env.development`: `POSTGRES_PASSWORD` for
database setup, `API_DB_PASSWORD` for the read-only API, and
`WRITER_DB_PASSWORD` for imports, the consumer, and the worker.
Set `GCN_CLIENT_ID` and `GCN_CLIENT_SECRET` for Kafka, and `LLM_API_KEY` for
the parser.

For the first launch, use Docker Compose v2 to initialize the Kafka position
and start all services. Initialization skips existing Kafka records.

```sh
dc() { docker compose --env-file .env.development -f compose.yaml -f compose.dev.yaml "$@"; }
dc build api
dc up -d --wait db
dc run --rm migrate
# you should run with --initiallize-offsets every time you start a new group 
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait api consumer worker
curl --retry 5 --retry-connrefused http://127.0.0.1:8000/circulars/available
```

The API returns `[]` until circulars have been received and parsed. The
development API reloads when you edit the source. Set `API_ADDR` and `API_PORT`
to change the host address and port.

On later starts, resume from the saved Kafka position without initializing:

```sh
dc up -d --wait api consumer worker
```

### Running tests

```sh
docker compose -f compose.yaml -f compose.test.yaml run --build --rm tests
docker compose -f compose.yaml -f compose.test.yaml down
```
## Production setup

Build for the VM’s platform. Replace `REGISTRY/tgcn-web:VERSION` with your image tag:

```sh
docker build --target runtime -t REGISTRY/tgcn-web:VERSION .
docker push REGISTRY/tgcn-web:VERSION
```

Copy `compose.yaml`, `compose.prod.yaml`, `tgcn-config.json`, and
`.env.production.example` to the VM. Copy the template to `.env.production`
and fill in the production credentials. Set `APP_IMAGE` to the repository
without a tag and `APP_IMAGE_DIGEST` to the published `sha256:…` digest.
Set `GCN_CLIENT_ID` and `GCN_CLIENT_SECRET` for Kafka, and `LLM_API_KEY` for
the parser.
The worker configuration and import files must be readable by UID 10001.

For the first launch, initialize the Kafka position and start all services.
Initialization skips existing Kafka records.

```sh
dc() { docker compose --env-file .env.production -f compose.yaml -f compose.prod.yaml "$@"; }
dc pull api consumer worker migrate backfill
dc up -d --wait db
dc run --rm migrate
# you should run with --initiallize-offsets every time you start a new group 
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait api consumer worker
```

Use this `dc` for imports and live ingestion on the VM. Data persists in
`tgcn-production-db`.

On later starts, resume from the saved Kafka position without initializing:

```sh
dc up -d --wait api consumer worker
```


## Documentation

Check the [local API docs](http://127.0.0.1:8000/docs).
