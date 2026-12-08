# tgcn-web

Read NASA GCN Circulars from Kafka, parse them, and serve them over HTTP.

For more info on `tgcn` check our 
[core package](https://github.com/peppedilillo/tgcn/) and 
[homepage](https://tgcn.eu).

### LLM usage disclosure

I built most of this codebase using Sol 6.2 and Opus 5.5, working off my own 
design.

## Setup

### Development environment

From the repository root:

```sh
cp .env.development.example .env.development
```

Fill `.env.development`.

Start the db, initialize the Kafka offsets and run the application:

```sh
dc() { docker compose --env-file .env.development -f compose.yaml -f compose.dev.yaml "$@"; }
dc build api
dc up -d --wait db
dc run --rm migrate
# Run once for a new group, or the worker parses every record Kafka still holds.
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait api consumer worker
curl --retry 5 --retry-connrefused http://127.0.0.1:8000/v1/circulars
```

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

Clone the repository, then from the repository root:

```sh
cp .env.production.example .env.production
```

Fill it.

Point `DOMAIN` and `www.DOMAIN` at the VM and open ports 80 and 443.

From the VM, pull the image:

```sh
# Consider adding this to ~/.bashrc.
dc() { docker compose --env-file .env.production -f compose.yaml -f compose.prod.yaml "$@"; }
# CI pushes an arm64 image to ghcr.io/peppedilillo/tgcn-web for every tested
# commit on main.
dc pull api consumer worker migrate backfill
# To build by hand instead, replace VERSION and run:
# docker build --target runtime -t ghcr.io/peppedilillo/tgcn-web:VERSION .
# docker push ghcr.io/peppedilillo/tgcn-web:VERSION
```

Finally, get a certificate and start the services:

```sh
# Get a certificate. Run once, while port 80 is still free.
# Certificates will renew automatically.
dc run --rm --service-ports certificate
dc up -d --wait db
dc run --rm migrate
# Run once for a new group, or the worker parses every record Kafka still holds.
dc run --rm consumer tgcn-web consumer --initialize-offsets
dc up -d --wait
```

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

## Applications Summary

| Command                                    | Purpose                                                                                                               |
|--------------------------------------------|-----------------------------------------------------------------------------------------------------------------------|
| `tgcn-web api [--reload]`                  | Serve the HTTP API. Use reload during development.                                                                    |
| `tgcn-web consumer [--initialize-offsets]` | Read NASA’s `gcn.circulars` topic and queue new revisions. The flag skips existing records for a new group and exits. |
| `tgcn-web worker`                          | Parse queued revisions using `tgcn-config.json` and save the results.                                                 |
| `tgcn-web migrate [--configure-roles]`     | Upgrade the schema. The Compose migration also sets up the reader and writer logins.                                  |
| `backfill CIRCULARS_JSONL PARSED_JSONL`    | Import matching lines from two files in one transaction.                                                              |

### Import existing results

Use the `dc` function for your environment. Put `circulars.jsonl` and
`parsed.jsonl` in a local `data` directory, readable by UID 10001 (for example
with `chmod a+r`), then mount it into the container:

```sh
dc run --rm -v "$PWD/data:/data:ro" backfill
```

Each file contains one JSON object per line. Matching lines must describe
the same circular and revision. One invalid pair rolls back the whole import;
matching data already stored is reused. Imports create no parsing jobs or
stream events.
