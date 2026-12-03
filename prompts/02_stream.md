# Stream parsed circulars over HTTP

Add `GET /stream` to the existing FastAPI application. Send one Server-Sent
Event (SSE) for each successful live parse, including each parsed revision of
a circular. Use the existing worker, API, and PostgreSQL database.

## Record a live parse

Add a `stream_events` table to the initial schema. Each row has two fields:

- `id` is the stream position, a positive bigint primary key.
- `parse_id` is a unique, non-null foreign key to `parsed.id`.

When the worker completes a job, save the parse, add one stream entry, and
mark the job done in one transaction. If backfill already stored the same
parse, use the existing row's `parsed.id` for the stream entry.

A backfill import, a failed attempt, or a worker that lost its claim creates
no stream entry. Keep every committed entry so clients can replay it after
an API restart.

Before assigning a position, run
`LOCK TABLE stream_events IN SHARE ROW EXCLUSIVE MODE` in the same
transaction. Then read the highest position and insert the new entry one
position higher. Start at 1 if the table is empty. PostgreSQL releases the
lock when the transaction ends. Until then, readers can still read committed
entries, and other workers wait before assigning a position.

Give `tgcn_reader` permission to read stream entries. Give `tgcn_writer`
permission to take the lock above, read positions, and insert entries.

## Open or resume the stream

- If the request has no `Last-Event-ID` header, read the highest committed
  position before sending the response headers. Use 0 if the table is empty.
  Start the response body with an `id` line containing that position,
  followed by a blank line. Omit the `data` field from this first block.
  This gives the client a position to resume from before the first parse
  arrives.
- If the request includes `Last-Event-ID`, use its value as the starting
  position. The value must contain one or more ASCII digits and represent a
  number at most equal to the highest committed position (0 for an empty
  table). Return HTTP 400 before opening the stream if the value is invalid.

In both cases, send every entry after the starting position in ascending
order. Keep the connection open for new entries. For example, a client that
sends `Last-Event-ID: 0` receives the stream from its first entry.

For a valid request, return HTTP 200 with content type `text/event-stream`.
Set `Cache-Control: no-cache` and `X-Accel-Buffering: no`. Send each event
as UTF-8. Put the decimal stream position in the SSE `id` field and the
complete JSON object from `parsed.output` in the `data` field. If the stored
JSON spans several lines, prefix each line with `data: `. End the event with
a blank line.

Read entries in bounded batches. Release the database connection after each
read, before sending data to the client. If the batch is empty, wait one
second and read again from the same position. After 20 seconds without an
event, send the SSE comment `: heartbeat` followed by a blank line. Repeat
while idle. Stop polling when the client disconnects.

## Acceptance tests

Use the existing PostgreSQL test setup. Exercise the HTTP endpoint with a
client that can read an event while the connection is still open.

- Store one live parse. Open the stream without a header. Read an initial
  block containing only the first parse's position in the `id` field. Complete
  a new revision of the same circular. The first data event carries the new
  position and decodes to the full JSON object stored for the new revision.
- Open an empty stream without a header. Read the initial `id: 0` block and
  disconnect. Complete a parse. Reconnect using the position from that block
  as `Last-Event-ID` and verify that the client receives the parse.
- Connect with `Last-Event-ID: 0` and save the first event's `id`. Disconnect,
  complete two more parses, and restart the API. Send the saved `id` as
  `Last-Event-ID`. Receive the two missed entries in order, then receive a new
  one on the same connection.
- Start two worker completions on separate database connections. Hold the
  first transaction open after it inserts its entry. Verify that a reader
  can still read earlier entries while the second worker waits for the lock.
  Commit the first transaction. Verify that the second worker inserts the
  next position and that resuming from the first returns the second entry.
- Roll back a completion after it inserts its stream entry. Verify that the
  parse, stream entry, and job status change all roll back.
- Verify that a worker that lost its claim creates no entry.
- Test what happens when backfill saves a parse before the live worker does.
  1. Send a new revision to the live consumer. Have the worker claim its job.
  2. Import that revision and its parse through backfill. Save the imported
     row's `parsed.id`. Verify that `stream_events` is empty.
  3. Complete the claimed job with the same parse UUID and output.
  4. Verify that the job is done and that `parsed` still has exactly one row.
     Verify that `stream_events` has exactly one row and that its `parse_id`
     equals the `parsed.id` saved in step 2.
- Complete a live job using the `tgcn_writer` database role. Read its event
  through the HTTP endpoint with the API connected as `tgcn_reader`.
- Send a malformed position and a position beyond the end. Each request
  returns HTTP 400.
- On an idle stream, read a keep-alive comment, then complete a parse and
  read its event on the same connection.
