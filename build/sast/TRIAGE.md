# Interim SAST: triage of 2026-11-30

The first triage of `./mvnw -Psast verify` (KNOWN-GAPS.md §3), over this repository and the transform stage's
(`healthcare-data-transformer`, whose `build/sast/` is the same). Every finding of the first run was read in the code;
this records what each group was and what was done, so the next review starts from here. Review it with the
exclusions at each release.

## Before and after

| | Before | After |
|---|---|---|
| SpotBugs, all | 318 | 36 |
| SpotBugs, security category | 268 | 0 |
| PMD | 176 | 140 |

What is left is reviewed, below, and is not a security finding.

## Fixed in the code

| Finding | Where | Change |
|---|---|---|
| `IS2_INCONSISTENT_SYNC` | `BrokerWatch` | The check is read by the scheduler's thread without the lock, and `close` cleared it even if a check outlasted its 5-second wait (a `NullPointerException` on that thread). The field is volatile, and the check runs on a copy that it skips when null |
| `SQL_INJECTION_JDBC` (part) | `StageProperties` | `sdh.stage.registry-schema` and `next-registry-schema` reach SQL by name in `ReprocessStore` and `CorrectionStore`, which the admin commands make without a `StageRegistry` (the class that checked it). Both are now checked once, where they're bound: a lower-case identifier, or the stage doesn't start. No value was ever unsafe in practice: it is the operator's own setting |
| `UnusedPrivateMethod`, `UnusedPrivateField` | `IngestPipeline`, `StageRegistry`, `LandingRuntime`, `StageReceiver` | Dead code removed: a `message` overload, `ItemRow.readGeneration`, and two `camel` fields (`LandingRuntime` stops its route through `route.stop()`) |

## Excluded, with the reason (`spotbugs-exclude.xml`)

Each exclusion names the classes reviewed, so the same pattern elsewhere, or in new code, is still reported.

| Pattern | Count | Why it is not a finding |
|---|---|---|
| `SQL_INJECTION_JDBC`, `SQL_PREPARED_STATEMENT_GENERATED_FROM_NONCONSTANT_STRING` | 230 | Every name put into SQL was traced: schema, table and column names are constants or checked against an identifier pattern where they enter (each store's constructor, `StageProperties`, `AuditTables`, `WrappedRows`, `QueuedCommits`); the rest are ints (`Revisions`, `LIMIT`), constant `WHERE` clauses, or role names quoted with `"` doubled (`SchemaReaders`). Every value is a bound parameter |
| `SPRING_CSRF_PROTECTION_DISABLED` | 2 | The push intake and the control API are stateless: no session, no cookie; a bearer token or client certificate on every request |
| `XXE_XMLSTREAMREADER` | 1 | `CcdaConverter`'s factory sets `SUPPORT_DTD` and external entities off. No other XML parser is in either repository: the XML and C-CDA splitters scan bytes |
| `CIPHER_INTEGRITY` | 2 | `AES/KWP/NoPadding` (RFC 5649) checks its own integrity |
| `UNSAFE_HASH_EQUALS` | 2 | No secret compared: the caller's own idempotency hash, and a set's public digest |
| `UNVALIDATED_REDIRECT` | 1 | `Location` is built from the base path and a server-made operation ID |
| `REDOS` | 2 | Neither pattern can backtrack |
| `UNENCRYPTED_SOCKET`, `UNENCRYPTED_SERVER_SOCKET` | 4 | SMB's transport, whose session `SmbSource` requires to be encrypted; a reachability probe; the readiness port. None carries data |
| `PREDICTABLE_RANDOM` | 1 | Retry jitter |
| `DMI_RANDOM_USED_ONLY_ONCE` | 3 | A `SecureRandom` per key or KEK probe |
| Harness patterns | 13 | `control-harness` is a test tool: argument-list processes, local ports, its test keystore's password, its own failure output |
| Kit patterns | 2 | The WSTL set kit runs the validator with an argument list, and writes a failed case's stack to the author's workspace, whose cases are synthetic (the kit's guide) |
| `AT_*` | 4 | Guarded by `PushService`'s `ReentrantLock`, or touched by one thread |
| `USO_*` | 9 | Locks on objects no outside code can reach |
| `MS_EXPOSE_REP`, `EI_EXPOSE_STATIC_REP2` | 4 | Process-wide singletons by design |
| `NP_NULL_ON_SOME_PATH` | 2 | `try (writer)` on a writer made just before |

PMD's `EmptyCatchBlock` now allows a block with a comment: all 33 had one saying why.

## Left in the report, reviewed

| Finding | Count | Reading |
|---|---|---|
| SpotBugs `NP_NULL_ON_SOME_PATH_FROM_RETURN_VALUE` | 27 | Headers Camel always sets, `Path.getParent()` of a path with a parent, a `sub` the push intake's token validator requires. Robustness, not security; the production ones were each read. Those in the kit and harness weren't |
| SpotBugs, other style and performance | 9 | Not security |
| PMD `CloseResource` | 90 | Resources owned by a runtime and closed at its shutdown, borrowed ones (an Iceberg table's `FileIO`, Camel's route controller), the SMB share kept for reuse, and pattern bindings. Executors made for a call are shut down in `finally` |
| PMD `CheckResultSet` | 19 | Aggregates that always return a row, and a row the same transaction just inserted. All fail closed: pgjdbc throws when a missing row is read |
| PMD `UnusedLocalVariable` | 17 | Pattern-match bindings (`case Busy busy ->`) and try-with-resources variables held for their scope |
| PMD `CompareObjectsWithEquals` | 12 | Identity meant: shared or not shared catalogs, an exception's cause loop, the caller's own request |
| PMD `AvoidBranchingStatementAsLastInLoop` | 2 | A loop that takes its first match |

## Next time

Run `./mvnw -Psast verify` in both repositories, compare the counts with "After" above, and read whatever is new.
An exclusion is added only for a reviewed finding, naming its classes and the reason.
