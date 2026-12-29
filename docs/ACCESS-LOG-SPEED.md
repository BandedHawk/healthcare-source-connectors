# A faster access log lookup: a proposal

Status: **AS1 and AS2 built 2026-12-28** (DESIGN.md (lg)), after the user's "Build and time it", and timed on the
sandbox (§8); **AS3** (DESIGN.md (lh), §9) **and AS4** ((li), §10) **built the same day**. **AS6 passed on AWS 2026-12-29** (§11). Proposed the same day (DESIGN.md (lf)). It changes how
the lookup of [ACCESS-LOG.md](ACCESS-LOG.md) reads and stores its data, not what the log says or who may ask for it.

## 1. The problem

On AWS on 2026-12-27, the access log of one patient, with 400 documents among 35,000, had no answer after about 42
minutes. Among 12 documents it took 7 seconds. A person's right to ask who has seen their record, and an incident review,
both rest on this lookup.

## 2. Why it is slow

The lookup finds the patient's records in two subject registers (split's and transform's), then finds the events about
them in each stage's journal.

| # | Cause | Evidence |
|---|---|---|
| 1 | **Split writes one register file a document, and each is about 1 MB for 1 KB of data.** Nearly all of it is a Parquet bloom filter (which lets a reader skip a file without the key), written at its full default size however few the rows | AWS: 35,000 files, 34.5 GB. Local: 1,055,545 bytes with the filter, 6,943 without |
| 2 | **The lookup opens the files one at a time**, with about three reads each | Local: 1,155 reads for 379 files opened; one each without the filter |
| 3 | **Compaction, which would merge them, can't keep up.** It stops after rewriting 8 GiB a run, hourly by default, and the filters count towards that. It also reads its files one at a time | 35,000 documents make more than four runs' worth. At 60 documents a second an hour writes about 228 GB |
| 4 | **Each matching record's key is unwrapped by its own call to the key service**, one after another | From the code: about 800 calls for this patient, over both registers |
| 5 | **The journal is searched by reading every event since the patient's first document** | Local: 3.8 s for a million events. 35,000 documents made 465,000, so 15 million would make about 200 million: about 13 minutes |

Causes 1 to 3 explain the AWS result. How the 42 minutes divided wasn't measured, as the lookup never got further. Cause 5
would be the next limit at a large buyer.

The filters also cost money: at 15 million documents, split's register would take about 16 TB, about $360 a month before
tax on S3, against about 15 GB once merged. The patient index (`patients`, and the lockbox's passes) has the same filters.

## 3. What is proposed

1. **No filter on small files.** A register or patient index file gets a bloom filter only from 10,000 rows. A file a
   document drops from 1 MB to about 7 KB, and is read in one request.
2. **Files read 32 at once,** in the lookup, as `restore-check` does since (kz), and in compaction. An hour at 60
   documents a second makes 216,000 files, about 1.5 GB: within compaction's 8 GiB, and about 4 minutes of reading at 32
   at once, against almost 2 hours one at a time.
3. **Keys unwrapped several at once,** each distinct key once.
4. **An index on the journal's item and record IDs.** The same search took 6 ms, not 3.8 s. It costs about 32 MB a million
   events (6 GB for 200 million) and slows writing the journal: about 9 microseconds an event, against 3. The journal is on
   every stage's path, so its effect on throughput is measured before it stays.
5. **A span's log reads the register by day,** newest first, and stops once every item is found. Today it reads both
   registers whole.

Nothing changes in what is stored about a patient, how it is sealed, or how long it is kept. Tables already made need no
migration: compaction rewrites their files.

## 4. What it should give

Estimates, taking 30 ms a read from S3:

| Case | Finding the patient's records, in one register |
|---|---|
| 35,000 documents, nothing merged yet | about 8 s |
| 35,000 documents, merged | under 1 s |
| 15 million documents in one load, merged | about 3 s |
| Ten years of daily files | about 15 s |

**Target to test against:** the AWS case answered within 60 seconds straight after the load, and 15 seconds once merged.

## 5. Considered and not proposed

| Option | Why not |
|---|---|
| Keep the register in Postgres | Quick to search, but about 60 million rows for 15 million documents, kept as long as the journal, in the database every stage depends on. It would also move sealed patient identities out of the object store |
| One file for a group of documents, not each | Fewer files, but documents that are committed apart would have to wait for one another. It can follow if merging doesn't keep up |
| Partition by patient key | Each write would be split over many partitions, making more small files |
| Just raise compaction's 8 GiB | It would still rewrite 1 MB for each 1 KB |

## 6. Limits that stay

- **`--archive`** still reads the archive for the whole span. Events moved out of the journal are slow to search, and
  need a design of their own.
- **A span's log is still refused above 100,000 items and records.** One document counts more than once, so a day of
  35,000 documents may be refused. To be decided once the span is timed.

## 7. Steps

| Step | Builds | Shown by |
|---|---|---|
| AS1, **built** | Filters only on large files, in both registers and the patient index (proposal 1) | file sizes in tests; a lookup finds the same rows |
| AS2, **built** | Reading 32 at once in the lookup and in compaction; keys unwrapped at once (2, 3) | the same answers and order as today; memory bounded; a failed read fails the lookup, never leaves rows out |
| AS3, **built** | The journal's index (4) | the query plan uses it; journal write time before and after |
| AS4, **built otherwise** (§10) | The span by day (5) | the same rows as the whole read, with records from an earlier day |
| AS5, **done for AS1 and AS2** | A sandbox run: `access-log-check`, then a lookup timed over a few thousand documents | the log unchanged; the time |
| AS6 | The next AWS session: the 400-document patient again, a span, and a load with the journal's index | the targets in §4; no loss of throughput beyond the usual spread between runs |

AS1 and AS2 fix what AWS showed, and went first. AS3 is the one with a cost at every write.

## 8. As built: the sandbox, 2026-12-28

One patient with 167 documents, after 2,000 were loaded over the sandbox's own; asked twice each time, through the
control API. The time is the whole answer's, both registers and three journals.

| Lookup | Files in split's register | Time | Events |
|---|---|---|---|
| Before | about 2,400 of 1 MB | 23.3 s, 19.3 s | 1,503 |
| AS1 and AS2, the same files | the same | 6.6 s, 4.4 s | the same 1,503 |
| AS1 and AS2, after split's maintenance | 39 | 0.5 s, 0.5 s | 1,521: two more documents |

- **Merging:** 2,425 files became 39 in about 12 s, in one maintenance run.
- **Size:** a new file is about 7.9 KB, from about 1 MB.
- **The log is unchanged:** `access-log-check` passed, 26 checks, each stage's events against `audit-find` one for one.
- **Large files** are read at most 16 at once, to bound memory, so §4's ten-year estimate becomes about 20 s.

**Not shown:** S3, whose reads take longer, so the targets in §4 wait for AS6; small files not yet merged, at size; a
span's log, which reads its files at once too but was timed only within the check; memory at a large buyer's size.

## 9. As built: the journal's index, 2026-12-28

| Measured | Without | With |
|---|---|---|
| The journal's search, 400 items among a million events, local | 1.7 s | 19 ms |
| The same for 5,000 items | 1.8 s | 0.19 s |
| Writing one event, local | 19 us | 28 us |
| Loads of 300 documents on the sandbox, two of each | 2.85 documents a second | 2.91 |

- **Load speed:** no loss that can be told from the spread between loads. Most loads were slower than the one
  before, with or without the index (4.4 documents a second at first, 2.8 at the end), from a cause not traced: the
  sandbox's disk and the laptop's memory were nearly full. At 60
  documents a second and about 12 events a document, 9 us an event is under 1% of one core.
- **Space:** about 64 MB a million events, twice §3's estimate: 13 GB for 200 million.
- **An existing journal** is indexed after the upgrade while the stages write it (security/UPGRADES.md §3.21).
- **The log:** `access-log-check` passed, 26 checks; one patient with 680 documents took 3.3 s, then 1.1 s.

**Not shown:** AWS, a journal of hundreds of millions of events, and how long its build takes there. The sandbox's span
log came to 89,339 rows and about 200 MB, and its download was cut off once. That was put down to the laptop's memory;
it was a fault, found and fixed with AS4 (§10).

## 10. As built: a span's log, 2026-12-28

**From the oldest item's day, not day by day** (DESIGN.md (li)). Stopping once each item is found, as proposed, would
have left out rows: an item reprocessed later has rows on both days. An item's ID holds the time it landed, so no row
of it is older. The registers are read from the day the oldest item named landed, less a day for clocks that differ, and
every day since.

| Lookup | Whole register | From the oldest item's day |
|---|---|---|
| A day's 5,000 records in 180 days of them, 380 MB, local, one register | 250 to 550 ms | 20 to 41 ms |
| An hour of the sandbox's log, 306 items, the whole answer | 1.0 s, 1.1 s | 1.0 s, 1.1 s |

- **The same log:** the sandbox's 2,957 rows were the same, whole, before and after. It gained no time there, as nearly
  all of its register was written the same day.
- **Where it doesn't help:** a span in which something old is reprocessed, read or looked at is read from that item's
  day; one naming an ID that isn't an item's or a run's is read whole.
- **A held result was cut off if a sweep came while it was sent** (every 10 s, by each control pod): the sweep deleted
  every result whose fetching had begun, and it couldn't be fetched again without a new approval. Now a result being sent
  is left alone: ten downloads of the sandbox's whole day (86,613 rows, 8,615 items, about 5 s each) came whole and the
  same. `access-log-check` passed, 26 checks.

**Not shown:** AWS, and a register of years.

## 11. AS6, on AWS (2026-12-29)

| | Target | Measured |
|---|---|---|
| The patient with 400 documents among 35,000, straight after the load | 60 s | **28.3 s**, then 8.6 s asked again |
| The same, merged | 15 s | **3.4 to 6.4 s** |
| A span of 90 seconds of the load, 71,087 rows | none set | 21.9 and 26.0 s, and 12 s to fetch 130 MB, whole both times |
| A load with the journal's indexes | no loss beyond the spread | split done in 444 s (471 without), Postgres' CPU the same |

**Not shown:** the archive (`--archive`), a register of years, a journal of hundreds of millions of events, and how long
its indexes take to build there.
