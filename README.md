# tgcn-web

Read NASA GCN Circulars from Kafka, parse them, and serve them over HTTP.

## Setup

### Development environment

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
# Run once for a new group to skip existing records.
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait api consumer worker
curl --retry 5 --retry-connrefused http://127.0.0.1:8000/v1/circulars/available
```

`/v1/circulars/available` returns `[]` until results are parsed or imported.
The development API reloads when you edit the source. Restart the consumer
and worker to load their code changes. Set `API_ADDR` and `API_PORT` to
change the host address and port.

On later starts, resume from the saved Kafka position without initializing:

```sh
dc up -d --wait api consumer worker
```

### Running tests

```sh
docker compose -f compose.yaml -f compose.test.yaml run --build --rm tests
docker compose -f compose.yaml -f compose.test.yaml down
```

### Production environment

Build for the VM’s platform. Replace `REGISTRY/tgcn-web:VERSION` with your image tag:

```sh
docker build --target runtime -t REGISTRY/tgcn-web:VERSION .
docker push REGISTRY/tgcn-web:VERSION
```

Copy `compose.yaml`, `compose.prod.yaml`, `tgcn-config.json`, `nginx.conf`,
`website/`, and `.env.production.example` to the VM. Copy the template to
`.env.production` and fill in the production credentials. Set `APP_IMAGE` to
the repository without a tag and `APP_IMAGE_DIGEST` to the published
`sha256:…` digest. Set `GCN_CLIENT_ID` and `GCN_CLIENT_SECRET` for Kafka,
`LLM_API_KEY` for the parser, and `DOMAIN` and `LETSENCRYPT_EMAIL` for the
HTTPS certificate.
The worker configuration and import files must be readable by UID 10001.

Point `DOMAIN` at the VM and open ports 80 and 443. For the first launch, get
a certificate, initialize the Kafka position, and start all services.
Initialization skips existing Kafka records.

```sh
dc() { docker compose --env-file .env.production -f compose.yaml -f compose.prod.yaml "$@"; }
dc pull api consumer worker migrate backfill
# Run once, while port 80 is still free.
dc run --rm --service-ports certificate
dc up -d --wait db
dc run --rm migrate
# Run once for a new group to skip existing records.
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait
```

nginx serves the website and the API over HTTPS at `DOMAIN`. Certificates
renew automatically. Data persists in `tgcn-production-db`.

On later starts, resume from the saved Kafka position without initializing:

```sh
dc up -d --wait
```

### Backups

In production, the database is saved once a day to `backups/` on the VM.
Dumps older than `BACKUP_KEEP_DAYS` (default 14) are deleted. Copy them off
the VM regularly. To restore a dump:

```sh
dc stop api consumer worker
dc exec -T db sh -c 'pg_restore --clean --if-exists -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < backups/FILE.dump
dc up -d --wait
```


## Applications

| Command | Purpose |
| --- | --- |
| `tgcn-web api [--reload]` | Serve the HTTP API. Use reload during development. |
| `tgcn-web consumer [--initialize-offsets]` | Read NASA’s `gcn.circulars` topic and queue new revisions. The flag skips existing records for a new group and exits. |
| `tgcn-web worker` | Parse queued revisions using `tgcn-config.json` and save the results. |
| `tgcn-web migrate [--configure-roles]` | Upgrade the schema. The Compose migration also sets up the reader and writer logins. |
| `backfill CIRCULARS_JSONL PARSED_JSONL` | Import matching lines from two files in one transaction. |

The consumer saves circulars and queues work in PostgreSQL. The worker
parses them and saves results. The API reads those results.

`KAFKA_GROUP_ID` identifies the consumer's saved reading position. Keep it
across restarts; use different groups for development and production.
Initialize a new group only if you want to skip existing Kafka records.
Without a usable saved position, normal startup reads the oldest records
Kafka still holds and logs a warning. Initialization refuses to overwrite
an existing saved position.


### Import existing results

Use the `dc` function for your environment. Put `circulars.jsonl` and
`parsed.jsonl` in a local `data` directory, then mount it into the container:

```sh
dc run --rm -v "$PWD/data:/data:ro" backfill
```

Each file contains one JSON object per line. Matching lines must describe
the same circular and revision. One invalid pair rolls back the whole import;
matching data already stored is reused. Imports create no parsing jobs or
stream events.

### HTTP API

| Route | Result                                                                      |
| --- |-----------------------------------------------------------------------------|
| `/v1/circulars/available` | Available NASA IDs as Python-like ranges. `[12, 15]` means 12, 13, and 14.  |
| `/v1/circulars/{id}` | Latest parse of the circular's newest revision.                             |
| `/v1/circulars?eventId=...` | Parsed circulars matching the newest revision's event ID, in NASA ID order. |
| `/v1/stream` | Results from completed live jobs, sent as server-sent events.               |

Lookups always use the newest revision. Until it has a parse, the circular
is absent from lists and its ID lookup returns 404, even if an older revision
has a result.

Watch new results:

```sh
curl -N http://127.0.0.1:8000/v1/stream
```

The stream first sends its current position, then new results. To reconnect,
send the last received `id` as the `Last-Event-ID` header; results after that
position are replayed. Use `Last-Event-ID: 0` to read all saved stream events.
Stream IDs are separate from circular IDs. Idle connections receive heartbeat
comments about every 20 seconds. Imports do not appear in the stream.

See the [local API docs](http://127.0.0.1:8000/docs) for request details.
