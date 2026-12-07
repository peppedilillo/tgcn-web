# Incidents

What to do when something breaks in production. Run every command on the VM,
from the directory holding `compose.yaml`. First define two helpers:

```sh
dc() { docker compose --env-file .env.production -f compose.yaml -f compose.prod.yaml "$@"; }
sql() { dc exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'; }
```

`sql` runs the SQL you give it on standard input, as in `echo 'SELECT 1;' | sql`.


## 1. Services stopped or crashed

After a reboot, a crash, or a failed deploy, start everything again:

```sh
dc up -d --wait
```

The consumer resumes from its saved position in NASA's Kafka feed, so no
circular is lost. If the services were down for days, check for a gap (step 4).


## 2. Parses failed

If the LLM provider was down, parses fail after three quick attempts and their
circulars stay hidden from the API. Count them, then queue them again:

```sh
sql <<'SQL'
SELECT count(*) FROM jobs WHERE status = 'failed';
UPDATE jobs SET status = 'pending', attempts = 0, next_attempt_at = clock_timestamp(), last_error = NULL
WHERE status = 'failed';
SQL
```

The worker parses them again and the stream delivers them as usual.


## 3. Database lost or broken

Restore the latest dump from `backups/`. Stop everything that writes first:

```sh
dc stop api consumer worker backup
```

Only on a fresh database, such as a new VM or a lost volume, create the tables
and logins first:

```sh
dc run --rm migrate
```

Then restore, for example the dump of 7 December 2026:

```sh
dc exec -T db sh -c 'pg_restore --clean --if-exists -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < backups/tgcn_prod-2026-12-07.dump
```

Circulars published after that dump are now missing. Don't start the services
yet: fill the gap (step 4) and put it on the stream (step 5) first.


## 4. Fill a gap

Find the last circular stored:

```sh
echo 'SELECT max(external_id) FROM circulars;' | sql
```

Say it prints `43300`, and the latest at <https://gcn.nasa.gov/circulars> is
43320. Get `circulars.jsonl` and `parsed.jsonl` covering 43301 to 43320, put
them in `data/`, and import them:

```sh
chmod a+r data/circulars.jsonl data/parsed.jsonl  # the container runs as UID 10001
dc run --rm -v "$PWD/data:/data:ro" backfill
```

The import is all or nothing. Circulars already stored are reused, so it is
fine if the files overlap with them.


## 5. Put the gap on the stream

Imported circulars don't reach the stream by themselves. This adds them, in
order, with stream IDs 100,000 above the highest one stored. After a restore,
this jump matters: clients may have seen stream IDs that the dump doesn't hold,
and those IDs must not be used again. Replace `43300` with the number from
step 4:

```sh
sql <<'SQL'
INSERT INTO stream_events (id, parse_id)
SELECT (SELECT coalesce(max(id), 0) FROM stream_events) + 100000
       + row_number() OVER (ORDER BY revision.external_id, revision.version, parse.id),
       parse.id
FROM parsed AS parse JOIN circulars AS revision ON revision.id = parse.circular_id
WHERE revision.external_id > 43300
  AND NOT EXISTS (SELECT 1 FROM stream_events AS event WHERE event.parse_id = parse.id);
SQL
```

Run it once per gap. Then start everything:

```sh
dc up -d --wait
```


## 6. Check

The newest circular should be the last one of the gap (43320 in the example):

```sh
curl -s "https://tgcn.eu/v1/circulars?limit=1"
```

A new stream connection first prints its position. After a restore, it should
be above 100,000:

```sh
curl -N "https://tgcn.eu/v1/stream"
```
