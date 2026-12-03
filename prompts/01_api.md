# Web services for tgcn

Build an HTTP API for downloading parsed GCN Circulars.

## Tech stack

- Build the API with FastAPI, tests with pytest. Use PostgreSQL for application
  data and the job queue in development, tests, and production.
- Provide the Docker Compose files and startup instructions. The project team
  will deploy the application on its VM.
- Run `api`, `consumer`, and `worker` as separate services from one application
  image. Run `insert` from the same image as a one-off command.
- Run PostgreSQL as a separate service with a persistent volume on the VM.
- Share a base Compose file and use development and production overrides. Give
  each environment its own database volume, credentials, and Kafka consumer
  group. Mount source code and enable API reload in development. Pin the
  application image in production.
- Set `restart: unless-stopped` on `db`, `api`, `consumer`, and `worker` in
  development and production. Keep migrations and backfills as one-off commands.

## API endpoints

Successful requests return HTTP 200 with a JSON body.

- `GET /circulars/{id}`: One `tgcn.Output` object for the integer NASA circular
  ID. Return 404 if the ID is unknown or its latest revision has no parse.
- `GET /circulars?eventId={eventId}`: An array of `tgcn.Output` objects for the
  event, or `[]` if none match.
- `GET /circulars/available`: An array of half-open `[start, stop]` NASA
  circular ID ranges.

## Table layout

### `circulars`

Each row stores one NASA circular revision. Store only these fields.

- `id`: Database primary key
- `external_id`: NASA `circularId`
- `version`: NASA revision number, defaulting to 1 when absent
- `event_id`: NASA `eventId`, nullable
- `subject`: Circular subject
- `body`: Circular text
- `submitter`: Circular submitter
- `created_on`: NASA `createdOn`, in milliseconds since the Unix epoch

The pair `(external_id, version)` is unique. The latest revision has the highest
version for that circular.

### `parsed`

Each row stores one parse. A revision can have several parses.

- `id`: Database primary key
- `circular_id`: Foreign key to `circulars.id`
- `parse_id`: Unique UUID from `output.info.id`
- `completed_at`: Parser completion time from `output.info.completed_at`,
  preserved on import
- `output`: The saved `tgcn.Output`

### `jobs`

Each automatic parsing job has a primary key and a unique foreign key to
`circulars.id`. Store its status (`pending`, `running`, `done`, or `failed`),
attempt count, next attempt time, claim expiry, and last error.

### `rejected_records`

Store the original Kafka payload and the rejection reason. Use `(topic,
partition, offset)` as the primary key.

## Backfill

Run `insert circulars.jsonl parsed.jsonl`. Each line in `circulars.jsonl`
contains one NASA circular. Each line in `parsed.jsonl` contains one
`tgcn.Output`. The files must have the same number of lines. Paired lines must
match on NASA circular ID and version.

Compare the source circular ID with `output.info.circularId` and the source
version with `output.info.circular_version`. For this comparison, treat a
missing or null `info.circular_version` as 1; it may match only source revision
1. Preserve the original output unchanged.

Reuse an existing revision if its stored source fields match. If one differs,
fail the import and name the field. Attach each new parse to its revision.

Backfill creates no jobs and leaves existing jobs unchanged, including pending
or running jobs. Those jobs still run to completion even when backfill supplies
a parse. Keep both the imported parse and any additional parse produced by the
worker.

For an existing `parse_id`, skip the insert if the revision and all output
fields match. Otherwise, fail the import. Compare JSON values, ignoring
formatting and object key order.

On any error, report the first failing line and roll back the entire import.

## Live ingestion

The consumer reads NASA’s `gcn.circulars` Kafka topic. On first deployment,
explicitly initialize the group by committing the end offset of each partition.
On later starts, resume each partition at its committed offset.

If a partition’s committed offset is missing or outside its retained range,
resume at its earliest retained offset. Log a warning with the topic, partition,
committed offset (or `missing`), and resume offset so an admin can backfill
while ingestion continues. If the committed offset is below the earliest
retained offset, report the missing range as `[committed, earliest)`. If the
committed offset is missing or beyond the log end, report the gap as unknown.

Insert each new revision and its pending job in one database transaction. Commit
the Kafka offset after the transaction succeeds. A repeat delivery of a matching
revision creates no job and leaves any existing job as it is. This also applies
to revisions loaded by backfill.

Reject malformed records and records that conflict with a stored revision on any
stored source field. Save the rejection before advancing the Kafka offset. On
replay, reuse the rejection. Log the topic, partition, offset, and reason.

On a temporary database failure, log the error and retry the same record before
advancing that partition’s offset. This also applies when saving a rejection.

The worker polls the jobs table:

1. Claim one due job atomically. Mark it running, increment its attempt count,
   and set a claim expiry. Commit before parsing.
2. Build a `tgcn.Circular` from the job’s stored revision, passing the stored
   revision number as `version`, and call `Parser.parse()`. The output’s
   `info.circular_version` must match that revision number. Parse every
   revision, even when only the event ID changed. Renew the claim during long
   calls.
3. On success, store the output against that revision and mark the job done in
   one transaction. An empty claim list is a successful output.
4. On failure, record the error. For a retryable failure with attempts
   remaining, return the same job to pending with a later attempt time.
   Otherwise mark it failed.

Recover an expired claim by treating it as a failed attempt. Only the worker
holding the current claim can renew it or record its outcome.

Log each job transition with the job ID, NASA circular ID, version, and attempt
number. For failures, include the error and any scheduled retry time.

## Circular lookup

1. Find the latest revision for the requested `external_id`.
2. Return the parse of that revision with the latest `completed_at`, regardless
   of parser or model. If completion timestamps tie, choose the parse with the
   largest database ID.

## Event lookup

Find circulars whose latest revision has the requested `eventId` and at least
one parse. Return the circular lookup result for each, in ascending order of
NASA circular ID.

## Available ranges

Include each NASA circular ID whose latest revision has a parse. Sort the IDs
and return one `[start, stop]` pair per run of consecutive IDs, with `start <=
id < stop`.

For example, IDs 7, 8, 9 and 12 give `[[7, 10], [12, 13]]`. If no IDs are
available, return `[]`.

## Tests

### API

- Request an unknown circular ID and expect 404. Request an event with no
  matches and expect 200 with `[]`.
- Store versions 2 and 1 of a circular, in that order, with a distinct parse for
  each. Give version 1 the later parse timestamp. The circular lookup returns
  only the parse of version 2.
- Give one revision of circular 121 two parses, `p1` and `p2`. Produce `p2`
  later but insert it first. The lookup for circular 121 returns only `p2`. With
  equal timestamps, it returns the parse with the larger database ID.
- Assign 123 and 124.v1 to event `e1`, and 124.v2 to `e2`. Give each revision a
  distinct parse. The query for `e1` returns only the parse of 123. The query
  for `e2` returns only the parse of 124.v2.
- Give one event several circulars and insert them out of order. The event
  lookup returns their parses in ascending NASA circular ID order.
- Give circulars 7, 8, 9 and 12 a parse for their latest revision. Give 10 a
  parse only for an older revision. Availability returns `[[7, 10], [12, 13]]`.
  An empty database returns `[]`.
- In that snapshot, assign the latest revisions of 9 and 10 to the same event.
  Looking up 10 returns 404. The event lookup returns only the parse of 9.

### DB

- Store two revisions with the same NASA circular ID. Verify that both rows
  exist and have distinct database IDs.
- Store two parses of the same revision. Verify that both rows reference that
  revision.

### Backfills

- Use equal-length files with a valid first pair. Mismatch the NASA IDs on line
  2, then repeat with matching IDs and different versions. Each import reports
  line 2 and rolls back.
- Give one file a second line after a valid first pair. Test each file as the
  shorter one. Both imports report line 2 and roll back.
- Import a circular with no NASA version, then import it as version 1 with a
  different parse. Both parses reference the same revision. Repeat both imports
  and verify the row counts stay the same.
- Import an output with a missing or null `info.circular_version`. Each form
  matches source revision 1 and is saved unchanged; each fails against source
  revision 2.
- Import a pair twice. Both imports succeed and the database contains one
  revision and one parse with their original row IDs. Repeat with only the NASA
  `bibcode` changed and expect the same result.
- Import two pairs. Line 1 is new. Line 2 matches a stored circular ID and
  version but has a different subject. Verify the error identifies line 2 and
  `subject`, and the database matches its state before the import. Restore the
  subject and retry. Both pairs are present exactly once.
- Retry a stored pair with the same `parse_id` and different claims. The import
  fails on that line and preserves the original parse.
- Import a valid pair for another revision using an existing `parse_id`. The
  import fails on that line and preserves the original revision link.
- Have backfill and the consumer attempt to insert the same matching revision
  concurrently, using separate database connections. Test both insertion orders.
  Both operations succeed, leaving one revision and the imported parse. A single
  pending job exists only when the consumer inserted the revision first.
- Import a parse for a revision with a pending job; repeat with a running job.
  Verify that backfill leaves the job unchanged. Let the worker complete
  successfully with a distinct parse ID. Both parses remain attached to the same
  revision, and the original job is done.

### Live ingestion

- Publish A before starting a new group. Once the consumer is listening, publish
  B. Verify it processes only B. After its offset is committed, stop the
  consumer, publish C, and restart the same group. Verify it processes C.
- Give one partition a committed offset of 42 and an earliest retained offset of
  50. Verify it logs the gap `[42, 50)` and resumes at 50. A second partition
  with a valid offset resumes at its own position.
- Repeat with a missing committed offset and with one beyond the log end. Each
  time, expect a warning with an unknown gap and a replay from the earliest
  retained offset.
- Fail the database write for a valid record. Verify the partition offset stays
  put and no rows are added. Restore the database and retry. Expect one
  revision, one job, and an advanced offset.
- Send malformed JSON followed by a valid record in the same partition. Verify
  the consumer saves the rejected payload, its Kafka coordinates, and the reason
  before advancing the offset. Only the valid record creates a revision and job.
- Repeat with a record that changes the subject of a stored revision under the
  same NASA ID and version. Verify the rejection names the conflicting field and
  preserves the stored revision and its job.
- Fail the rejection write and verify the offset stays put. Retry, then simulate
  a crash after the rejection is saved but before the Kafka commit. Replay the
  record and expect one rejection and an advanced offset.
- Deliver the same revision twice. Expect one revision and one job. Replay a
  revision already parsed by backfill and expect no new job.
- Deliver 124.v2 while 124.v1 is running, changing only the event ID. Each job
  parses its own revision. Completing v1 leaves the lookup at 404 until v2 has a
  parse.
- Fail an attempt, then retry successfully with zero claims. Verify the same job
  records two attempts and one saved output. Exhausting the attempt limit leaves
  the job failed with its error.
- Let a claim expire and another worker take over. A late result from the first
  worker cannot save an output or change the job.
