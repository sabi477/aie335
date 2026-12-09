# Lab 04 — Ingestion: Batch from an API, and a Stream

| File | What it does |
|---|---|
| `AIE 335 Lab04 Document.ipynb` | the lab notebook, all exercises (1–9) and Part E solved |
| `openlibrary_extract.py` | Part B — batch: Open Library subject → authors → raw zone (`--subject`, `--max-authors`) |
| `producer_from_cli.py`, `consumer_from_cli.py` | Part C2 — write one record / read every record of a Kinesis stream |
| `etl.py` | Part C4 — `transform` (four new fields) and `route` (USA / International) |
| `producer.py`, `consumer.py` | Part C5 — the shop (60 random sessions) and the streaming ETL |
| `consumer_checkpoint.py` | Part E2 + E3 — the ETL with a checkpoint and a dead-letter bucket |

`.env`, `raw/`, `*.log` and `checkpoint.json` stay out of git.

## Part E — results

**E1 · The whole subject.** `python openlibrary_extract.py --max-authors 0`: 55 works, **85 different authors**, **182 requests in 391 s** (≈ 6.5 min; Paul J. Deitel alone has 190 works = 4 pages).
At one request per second the run is slow on purpose: Open Library is a free service that asks for
at most one request per second and uses *soft* rate limiting — it does not answer `429`, it slows
down or blocks the address. Going faster would not finish sooner, it would get the whole room
blocked. The pause is what lets the batch job run again tomorrow.

**E2 · A checkpoint.** `consumer_checkpoint.py` writes, after every processed record, the shard's
last `SequenceNumber` to `checkpoint.json` (atomic: `.tmp` then rename). On start it opens each
shard with `AFTER_SEQUENCE_NUMBER` from the checkpoint, or `TRIM_HORIZON` if the shard was never
read. Run twice: first `{read: 61, sent: 60, failed: 1}`, then `{read: 0, sent: 0, failed: 0}` — the destination streams hold 25 + 35 = 60 sessions, each **once** (D1 without checkpoint had 120).

**E3 · A dead-letter bucket.** A record that `transform`/`route` cannot process is written
untouched to `s3://lab04-<account>-errors/errors/<shard>/<sequence>.json`, with `error-type`,
`error-message` and `source-stream` as object metadata. The `bad1` session from D1 (no
`browse_history`) lands there with `KeyError 'browse_history'`.

**E4 · Another subject.** `python openlibrary_extract.py --subject databases` lands
`works_databases.json` and `authors_databases.json` in the same raw folder, each with a manifest line.

## Questions

**1. Batch or streaming?** Part B is **batch**: the data is **bounded** (a subject has a known
`work_count`), and we **pulled** it on request, at a time we chose, then the job ended. Part C is
**streaming**: the sessions are **unbounded** — they keep arriving as long as the shop is open — and
they are **pushed** by the producer into Kinesis; the consumer only polls the stream and processes
each record as it arrives.

**2. Pagination in Part B.** Twice. (a) The subject's works: `offset`/`limit` on
`/subjects/<subject>.json`, stopping when `offset >= work_count` (in Exercise 2: while
`offset + limit < total`). (b) Each author's works: `offset`/`limit` on `/authors/<id>/works.json`,
stopping when `offset >= size`. In both cases the stop comes from a **total the server reports**,
not from an empty page — a page past the end still answers `200` with an empty list.

**3. The partition key.** Kinesis hashes the partition key to choose the **shard**. All records with
the same key go to the same shard, and inside a shard they keep their order. `session_id` keeps one
session's events together and in order, while the many different ids spread the load evenly over
the shards. `country` would have only five values — and most records are `USA` — so one shard would
get most of the traffic (a *hot shard*) while the others sit idle, and you could never add shards to
scale beyond the number of countries.

**4. Firehose.** In C6 Firehose's job was: read the destination stream, **buffer** the records
(until 1 MB or 60 s), write them as one file per buffer under a time-based prefix
(`firehose/YYYY/MM/DD/HH/`) to S3, send failures to `errors/`, and retry/scale on its own. Without
it we would have to write, run and monitor a second consumer per stream — with shard iterators,
checkpoints, batching and S3 writes. The cost of a managed service: you pay per GB delivered, you
get only the knobs AWS offers (buffer size, prefix, format), you are tied to AWS (lock-in), and you
cannot easily run or test it locally — moto stores its settings but does not deliver, so we had to
imitate it by hand.

**5. At least once.** *At least once* means every record is guaranteed to be delivered, but maybe
more than once. In D1 the consumer kept no checkpoint, so after a restart it began again from
`TRIM_HORIZON`, re-read the 60 sessions it had already sent and sent them again: the destination
streams then held every session twice. Without a checkpoint the only safe choices are to repeat
(duplicates) or to start from `LATEST` (lose data); duplicates must then be removed downstream, for
example by `session_id` — or avoided with a checkpoint (E2).

**6. ELT and ETL.** Part B is **ELT**: **E**xtract the API answers, **L**oad them untouched into the
raw zone (with a manifest), and **T**ransform later, in the warehouse — so the raw data can be
re-processed when the rules change. Part C is **ETL**: the consumer **E**xtracts a record from the
source stream, **T**ransforms it in flight (four new fields and the route), and only then **L**oads
it into the destination stream and S3 — the recommendation engines need the data already shaped and
split by country, record by record.
