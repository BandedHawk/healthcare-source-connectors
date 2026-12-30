# Upstream corrections: how a producer corrects what failed (D23)

For the buyer's operators and for the producers who send them data. What a producer is told when a document they
sent fails, exactly what they send back to correct it, and how that resolves the failure. It covers every intake:
push, files (directory, SFTP, SMB, bucket), CSV, table appends and queues. Written 2026-12-13 with part 4f of
STAGES.md §15.9; the design is in that section and DESIGN.md §5.3.8. **Not yet followed with a real producer;**
what has been tried is in §8.

Hand §2 to §6 to the producer: they need nothing else from this document.

## 1. The rule

**The pipeline edits no data.** A document that fails is kept as it came, and the producer corrects their own copy
and sends it again (decided 2026-12-09). Nothing the producer sent is overwritten, merged or dropped: the corrected
document lands as a new item, linked to the one it corrects, and both are kept in full (DESIGN.md §5.3.8). The link
is what lets the pipeline mark the earlier failure as dealt with.

**Downstream is the buyer's.** The pipeline records the link and delivers what passed. Acting on a replacement in
the buyer's FHIR server, patient index or claims system (marking a resource `entered-in-error`, merging or unlinking
patients) is the buyer's responsibility, not the product's (DATA-FAULT-RUNBOOK.md §11).

## 2. The pipeline's name for a document

Every document the pipeline receives has a name that no damage to the document can change:

```
<itemId>:<seq>          7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41
```

- **`itemId`** is the item the document arrived in: one push, one file, one queue message or batch of them, one
  table append. The producer is given it when the item lands (§3.1).
- **`seq`** is the document's number in that item, counted from 0 in the order the documents appear: the first
  `ClinicalDocument` of a file of several is 0; the first data row of a CSV file is 0 (a header row is not counted).
- **An item alone** (`7f3c…`, no `:seq`) names the whole item: a file that couldn't be read at all, or one being
  resent whole.

The producer quotes this name back when they resend. They never need the document's own identifiers to do so,
which matters when the identifier is what was damaged (a patient ID missing a digit, a `setId` cut off).

## 3. What the producer receives

### 3.1 Receipts and results (when the buyer turns them on)

With producer results on (`sdh.results.enabled`, INTAKE-ONBOARDING.md §2 step 5), the producer receives, sealed to
their own key on their results queue:
- **`item.received`** when an item lands: its `itemId`, the SHA-256 of what was received, when it landed, the
  producer's own reference (the file's path, the push's `X-Correlation-Id`, the broker message IDs), and what it
  replaces.
- **`item.result`** when a stage finishes the item: `completed` or `failed`, and a problem per failed document with
  its error code, stage, `seq`, byte offset, line and column, and for queues the message it came in.

Results are not guaranteed (STAGES.md §13.3): they may have gaps. The failure report (§3.2) is what the operator
uses to tell the producer what to resend.

### 3.2 The producer's failure report

When the buyer's operator has looked at a failure and judged it the producer's to fix, they decline it for the
producer (§7, step 1). The **failure report** then lists every such document for a span of up to 31 days. The
operator makes it, but can't read it: it is signed with the stage's key and sealed to the producer's public key,
the one pinned as `sdh.results.recipient`. The operator hands it to the producer by the route agreed with them (an
e-mail attachment, an SFTP drop, the producer's ticketing system); it is safe on any route, as only the producer
can open it.

A pipeline has three stages that can fail a document (split, convert, transform), and each keeps its own failures,
so a report comes from one stage and says which. Opened, a report holds (an example: the IDs, rules and places are
made up):

```json
{
  "type": "sdh-failure-report", "version": 1, "format": "json", "stage": "transform",
  "from": "2026-12-01T00:00:00Z", "to": "2026-12-08T00:00:00Z", "madeAt": "2026-12-08T09:14:02Z",
  "truncated": false,
  "totals": { "documents": 1, "issues": 3,
              "byErrorCode": { "TRANSFORM_CHECK_FAILED": 1 }, "byRule": { "CT-4": 1, "DATE-1": 2 } },
  "failures": [ {
    "ref": "7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41",
    "itemId": "7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47", "seq": 41, "stage": "transform",
    "failedAt": "2026-12-03T22:41:10Z", "declinedAt": "2026-12-04T08:02:55Z",
    "errorCode": "TRANSFORM_CHECK_FAILED", "rule": "CT-4",
    "format": "ccda", "documentIdentity": ["2.16.840.1.113883.19.5", "doc-2207"],
    "itemSha256": "9b1e…c40a", "landedAt": "2026-12-03T22:40:58Z",
    "offset": 1846233, "startsAt": { "line": 40117, "column": 1 }, "errorAt": { "line": 40961, "column": 13 },
    "message": { "index": null, "id": null, "replaces": null },
    "issuesFrom": "report-mode",
    "issues": [
      { "severity": "warning", "rule": "DATE-1", "line": 40422, "column": 21 },
      { "severity": "warning", "rule": "DATE-1", "line": 40588, "column": 21 },
      { "severity": "error",   "rule": "CT-4",   "line": 40961, "column": 13 } ]
  } ]
}
```

What each part is for:

| Field | What the producer does with it |
|---|---|
| `ref` | The name to quote back when resending (§4) |
| `itemSha256`, `landedAt` | Find the exact file or message they sent: the SHA-256 of their copy matches |
| `offset`, `startsAt` | Find the document in that file: its byte offset, and the line and column where it starts |
| `message` | For a queue: which message of a batch it came in (`index`), its broker ID, and what it replaced |
| `documentIdentity` | The document's own identifier where it could be read: a C-CDA `setId` (or `id`) root and extension, an X12 claim's `CLM01`, a FHIR Bundle's `identifier`, a CSV row's key column. Empty if it couldn't be read |
| `errorCode`, `rule`, `errorAt` | Why it failed, and where |
| `issues` | Every problem found in it, not only the first: each by severity, rule ID, line and column in their original file. At the transform stage the buyer's WSTL set is run again in report mode to find them all (`issuesFrom: report-mode`); elsewhere they are those the stage recorded (`kept`) |

**Never in it:** any value from the document. A rule ID is explained by the WSTL set's rule catalogue
(`rules.json`, which the buyer gives the producer, or the kit's GUIDE.md §7.6); the line and column take the
producer to the value in their own copy.

With `--csv` the report holds a CSV rendering instead, one line per issue, for a spreadsheet: columns `ref`,
`item_id`, `seq`, `stage`, `failed_at`, `declined_at`, `error_code`, `rule`, `format`, `document_identity` (its parts
joined by `|`), `item_sha256`, `landed_at`, `offset`, `starts_line`, `starts_column`, `error_line`, `error_column`,
`message_index`, `message_id`, `message_replaces`, `issue_severity`, `issue_rule`, `issue_line`, `issue_column`.

**Opening it.** The report is a compact JWE (`ECDH-ES+A256KW`, `A256GCM`, or RSA-OAEP-256 for an RSA key) whose content
is a compact JWS of the JSON above, signed with the stage's signing key. Any JOSE library opens it: decrypt with the
producer's private key, then check the signature against the stage's public signing key, which the buyer gives the
producer at onboarding.

## 4. What to send back

The producer corrects the document in their own system and sends it again **through the same intake**, naming what
it corrects. The name goes beside the document, never in it: the producer's document format is left alone.

**What to resend:** only the documents that failed. A file of 1,000 documents with 3 failures is corrected by
sending those 3 (in one file or three), each naming its own failure. Documents that passed are left as they are;
sending them again makes copies the buyer then has downstream. A whole item is resent only when it failed as a
whole (the report's `ref` has no `:seq`), or when the producer and buyer agree it should be.

### 4.1 A push (`POST /intakes/<intake>/items`)

The `Replaces` header, with the push's one document:

```bash
curl --cert producer.crt --key producer.key --cacert pipeline-ca.crt \
  -H "Content-Type: application/xml" -H "X-Correlation-Id: resend-2207" \
  -H "Replaces: 7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41" \
  --data-binary @corrected-2207.xml https://intake.example.org:8443/intakes/ccda-push/items
```

- `Replaces: <itemId>` replaces a whole item; `Replaces: <itemId>:<seq>` names the one document the push corrects.
- **A name the intake never landed is refused:** `400` with `{"error":"unknown-replaces"}`, and nothing is landed,
  so the producer can fix the header and push again. A malformed name is `400` too.
- The `202` receipt carries the new `itemId`.

### 4.2 A file (directory, SFTP, SMB, bucket)

A **marker file** beside the file, named after it with `.sdh-replaces` added:

```
corrected-2207.xml
corrected-2207.xml.sdh-replaces
```

What the marker holds:

| The file | The marker |
|---|---|
| One document, correcting one | `7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41` |
| Several documents, each correcting one | a line per document: its number in this file, from 0, then what it corrects |
| The whole of an earlier file, resent | the earlier item's ID alone: `7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47` |

A file of several:

```
# corrected-batch-2026-12-08.xml.sdh-replaces
0 7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41
1 7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:388
2 0d9e5b12-77aa-4f30-8c1e-6b2d9f4a3c10:5
```

Lines starting with `#` and blank lines are left out. A document of the file not listed corrects nothing (it is
new). The corrected documents may come from different earlier items, as above.

Rules:
- **Write the marker first,** before the file is ready to be read (for a directory or SFTP intake, before the file
  is complete under the intake's readiness rule; for a bucket, before the object is written). A marker written
  after its file has landed is ignored.
- **At most 1 MiB, and 10,000 documents.** One marker can't both name a whole item and documents, or name a
  document number twice.
- **A marker that is malformed, or names an item this intake never landed, is ignored,** and the file is landed
  without the link (`item.replaces_ignored`): a file can't be refused back to its sender. The operator sees it and
  can link the resend by hand (§6).
- The marker is never landed itself; on a read-write intake it is deleted with its file.

### 4.3 CSV

**A file refused for its columns** (`PARSE_CSV_COLUMNS`) had another header than the one agreed, so none of its rows was
taken. If the change was a mistake, send the file again with the agreed header. If it was meant, tell the operator: they
change the pipeline and retry the file as it is.

CSV has no standard way to say a row replaces another, so the marker file (§4.2) is how it is said, and the
producer's columns are left alone. A line per row: the row's number in the resent file, from 0 for the first data
row (a header row is not counted), then the row it corrects:

```
# claims-corrections-2026-12-08.csv.sdh-replaces
0 4a1b77e0-0c3d-4f8a-a5b9-1e2f3c4d5e6f:1207
1 4a1b77e0-0c3d-4f8a-a5b9-1e2f3c4d5e6f:1311
```

If the buyer's WSTL set names a key column (`sdh.stage.identity-column`), a resent row with the same key is
suggested to the operator as a possible resend even without a marker (§6), but it is never linked by that alone.

### 4.4 A table append (Iceberg)

The append's snapshot summary property `sdh.replaces`, in the marker's forms (§4.2). As every data file the append
adds is an item, a per-document marker applies to each of them: append each corrected file in an append of its own,
or name a whole item.

With Spark, Iceberg's write option `snapshot-property.<name>` sets it:

```python
corrected.writeTo("claims.inbound") \
    .option("snapshot-property.sdh.replaces", "4a1b77e0-0c3d-4f8a-a5b9-1e2f3c4d5e6f:1207") \
    .append()
```

### 4.5 Queues

Each message names what it corrects in an `sdh_replaces` header, attribute or property (an underscore, not a
hyphen: a JMS property name can't hold one):

| Broker | Where |
|---|---|
| Kafka | a record header, UTF-8 |
| Amazon SQS | a message attribute (String) |
| RabbitMQ | a message header |
| Google Pub/Sub | an attribute |
| Azure Service Bus | an application property |
| Azure Event Hubs | an event property |
| ActiveMQ Artemis | a JMS string property |

The value is the document the message corrects, `<itemId>:<seq>`, from the report (or, as before, an earlier
message by `<itemId>/<messageId>`, from its receipt). Kafka, for example:

```bash
kcat -P -b broker:9093 -X security.protocol=ssl -t claims-inbound \
  -H "sdh_replaces=7f3c2a91-4b0e-4c8e-9d61-2f5a0c1e8b47:41" corrected-2207.xml
```

## 5. What happens then

1. **The resend lands as a new item,** with its link kept. The producer's receipt (`item.received`) shows what it
   replaces.
2. **Each document of it goes through the stages on its own.** At the stage where the earlier document failed, the
   stage asks one question: did this document, which corrects that one, pass here?
   - **It passed:** the earlier failure is marked `SUPERSEDED` (how: `RESEND`), naming the new document. It drops
     out of the failure report and the waiting list (§6), and the earlier item can complete.
   - **It failed again:** it is a failure of its own, linked to the earlier one (`resend_of`), which stays
     declined. The next report lists the new failure, with its own issues.
   - **It passed an earlier stage but hasn't reached the stage where the earlier one failed:** nothing changes yet.
3. **A whole item resent** supersedes the earlier item's failures at a stage once it completes there with none of
   its own.

The earlier document and its failure are never deleted: both are kept under the buyer's retention schedule
(RETENTION.md), with the link between them.

## 6. When there is no link

Not every resend names what it corrects. For each case, the operator resolves the failure by hand, always after
the producer confirms, and always with a ticket:

| The case | What the operator does |
|---|---|
| The producer resent without `Replaces` (or the marker was ignored) | `waiting` lists the failure, with any later document whose own identity (a C-CDA `setId`, an X12 `CLM01`, a FHIR Bundle `identifier`, a CSV key column) matches, as a suggestion. Once the producer confirms which document resent it: `resolve --item-id <id> --seq <n> --by <item>:<seq>`, refused until that document has passed the stage |
| The correction changed the document's identifier (the patient ID had lost a digit) | Nothing can match it by content, and the pipeline never tries. The producer names it (§4), or confirms it, and the operator resolves it as above |
| The identifier is what was damaged | The report's `ref`, byte offset, line and SHA-256 identify the document regardless; the producer quotes the `ref` |
| The producer can't say which resend fixed it (they resent the whole day's feed) | `close --item-id <id> --seq <n> --agreed`, with the producer's confirmation in the ticket |
| The producer won't or can't correct it | It stays declined. Whether to ask again, accept the loss downstream or escalate is between the buyer and the producer |

## 7. The operator's steps

1. **Triage** (DATA-FAULT-RUNBOOK.md §9): if the producer must fix it, `decline --category producer`, with the
   reason (kept encrypted). Only failures declined this way are in the report.
2. **Make the report** at each stage with such failures:
   `sdh-admin producer-report --from 2026-12-01 --to 2026-12-08` (or `GET /failures/report?from=&to=`;
   `pipeline.operate`). Add `--csv` if the producer wants a spreadsheet. At most 31 days and 1,000 documents per
   report; `truncated: true` in the answer means make another for a shorter span. Add `--warnings` (or
   `&warnings=true`) at the convert and transform stages where the producer has agreed to hear of data a mapped
   record left out (a date the set couldn't read): the report then also lists each record stored in the span with
   warnings, by rule ID, line and column, never a value, at most 1,000 (`warningsTruncated`); with `--csv`, a second
   CSV, `warningsCsv`. Nothing is to be resent for a warning: the producer fixes their next documents
   (DESIGN.md (jn)).
3. **Send it** to the producer by the agreed route, with the WSTL set's rule catalogue if they don't have it.
   Record it in the ticket (the report's audit event, `admin.producer_report` from the command line or
   `control.producer_report` through the control API, holds the span, the producer's key's SHA-256 and the count).
4. **Follow up:** `waiting --days 14` lists failures declined for the producer and not yet superseded, with
   suggested resends. Chase the producer, or resolve or close as in §6.
5. **Tell the buyer's downstream owners** of corrections they must act on (§1).

The report, `waiting`, `resolve` and `close` are per stage, as each stage keeps its own failures. Each needs the
stage's control API or `sdh-admin` in a pod of the stage.

## 8. Limits

- **The report has no producer's reference** (their file name or correlation ID): it isn't in the stages' tables.
  The SHA-256, landing time and offset find the file; the receipt (§3.1) carries the reference itself.
- **No configured list of error codes that are always the producer's:** the operator declines each failure.
- **Issues have a line and column, not a path** in the document.
- **Format-native acknowledgements** (an X12 999 or 277CA) are future work with the X12 pipeline
  (PAYER-X12-FUTURE-WORK.md).
- **A per-document marker on a table append** applies to every file of the append (§4.4).
- **Tried by the control harness on Testcontainers, 2026-12-13** (the `failures` scenario passes: a whole item and a
  single document resent by push, each superseding its declined failure, the waiting list, the report opened with
  the producer's key); that run found and fixed two faults that had kept a resend from superseding anything (STAGES.md
  §15.9). The sandbox's `debug-access-check` makes the transform stage's report and opens it with the producer's key
  (passed 2026-12-13: 28 issues, each with a rule and a line); marker files, CSV, table appends and queue properties are covered by unit tests only; **not yet run on AWS
  or with a real producer.**
