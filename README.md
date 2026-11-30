# tgcn web services

The API serves parsed NASA GCN Circulars. The consumer follows NASA’s
`gcn.circulars` topic and queues each new revision for the worker. PostgreSQL
stores the revisions, outputs, jobs, and rejected Kafka records.

## Development

Use Docker with Compose v2. Copy the development environment template and
set a database password, a unique Kafka group ID, NASA GCN client
credentials, and an `LLM_API_KEY` for the provider in `tgcn-config.json`.
The worker requires this configuration file. Use a separate Kafka group
and separate credentials for production.

```sh
cp .env.development.example .env.development
dc() { docker compose --env-file .env.development -f compose.yaml -f compose.dev.yaml "$@"; }

dc build api
dc up -d --wait db
dc run --rm migrate
dc up -d api
```

Source changes reload the development API and are picked up by the consumer
and worker when they restart. The API listens at `http://127.0.0.1:8000` by
default. Set `API_ADDR` and `API_PORT` to change the host binding.

## Backfill and live ingestion

If you have historical data, mount the directory containing the paired
`circulars.jsonl` and `parsed.jsonl` files after migrating the database.
Each pair must belong to the same NASA circular revision and each output
must be serialized in the `tgcn.Output` format.

```sh
dc run --rm -v "$PWD/data:/data:ro" insert
```

An import reports the first failing line and rolls back all its changes.
Successful imports preserve each parse and create no jobs.

For a **new Kafka group**, initialize the live starting offsets once.
Initialization commits the end of each partition. Circulars published before
that boundary are available to the service through backfill.

```sh
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d consumer worker
dc logs -f consumer worker
```

Use one consumer instance per environment. On normal starts, including after
upgrades, use `dc up -d consumer worker`. The consumer resumes the group's
committed offsets. Use the same group ID across deployments of that
environment.

If a partition offset is missing or invalid, keep the consumer stopped.
The error identifies the topic, partition, committed position, and available
bounds when known. Check consumer logs and describe the group with the Kafka
CLI using a client configuration for NASA GCN. Recover the affected circulars
from retained Kafka records or the NASA circular archive. Produce paired
parser outputs and import them for any recovered revisions that need parses.
Then set each affected partition to the first offset that still needs to be
consumed. Inspect the dry-run output before applying the reset.

```sh
kafka-consumer-groups.sh --bootstrap-server kafka.gcn.nasa.gov:9092 \
  --command-config gcn-client.properties --group "$GROUP_ID" --describe

kafka-consumer-groups.sh --bootstrap-server kafka.gcn.nasa.gov:9092 \
  --command-config gcn-client.properties --group "$GROUP_ID" --reset-offsets \
  --topic "gcn.circulars:$PARTITION" --to-offset "$NEXT_OFFSET" --dry-run
```

Apply the reviewed reset with `--execute` in place of `--dry-run`, then
start the consumer normally. Use the
[NASA Kafka client setup](https://gcn.nasa.gov/docs/client) for the client
properties.

## Production VM

Build and publish the runtime image to a registry accessible from the VM.

```sh
docker build --target runtime -t REGISTRY/tgcn-web:VERSION .
docker push REGISTRY/tgcn-web:VERSION
```

Copy `compose.yaml`, `compose.prod.yaml`, `tgcn-config.json`, and the
production environment template to the VM. Set `APP_IMAGE` to the registry
repository and `APP_IMAGE_DIGEST` to the published `sha256:…` digest. Set the
production database password, Kafka group and credentials, LLM key, and API
host binding. The worker's mounted configuration and any backfill files must
be readable by container UID 10001.

```sh
cp .env.production.example .env.production
dc() { docker compose --env-file .env.production -f compose.yaml -f compose.prod.yaml "$@"; }

dc pull api consumer worker migrate insert
dc up -d --wait db
dc run --rm migrate
dc up -d api
```

Use the backfill and live-ingestion commands above with this production
`dc` function. PostgreSQL data stays in the `tgcn-production-db` named
volume across container replacements.

## API

| Request | Successful response |
| --- | --- |
| `GET /circulars/121` | One `tgcn.Output` for the latest revision. Returns 404 if that revision has no parse or the circular is unknown. |
| `GET /circulars?eventId=GRB%20260101A` | An array of outputs for the event, ordered by NASA circular ID. |
| `GET /circulars/available` | An array of half-open circular ID ranges. For example, `[[7,10],[12,13]]` includes 7, 8, 9, and 12. |

## Tests

Run pytest against the isolated PostgreSQL and Kafka services. The tests
create their own database schemas and Kafka topics. Parser calls use
test doubles.

```sh
docker compose -f compose.yaml -f compose.test.yaml run --build --rm tests
docker compose -f compose.yaml -f compose.test.yaml down
```

To run pytest against existing test instances, set `TEST_DATABASE_URL` and
`TEST_KAFKA_BOOTSTRAP`. The test credentials need to be able to create and
drop PostgreSQL schemas and Kafka topics.
