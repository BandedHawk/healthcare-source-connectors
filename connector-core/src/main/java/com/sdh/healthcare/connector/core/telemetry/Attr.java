/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The only attribute keys telemetry may carry (design §12): identifiers,
 * codes, offsets and counts, never content, filenames or exception messages.
 * {@link Fields} accepts nothing else, and the application's exporters drop
 * any other key that reaches them from elsewhere.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum Attr
{

    /** The item's format, such as {@code ccda} or {@code x12}. */
    FORMAT("sdh.format"),

    /** The state of a file's checkpoint, such as {@code ARCHIVING}. */
    STATE("sdh.state"),

    /** The state a failure was changed from (STAGES.md §15.3). */
    FROM_STATE("sdh.from_state"),

    /** An operator's correction's number for its failure (§15.6c). */
    CORRECTION("sdh.correction"),

    /**
     * The SHA-256 of the public key an export was encrypted to, hex: who
     * can read it, without naming them (STAGES.md §15.6c).
     */
    RECIPIENT_KEY("sdh.recipient_key"),

    /**
     * The stage of processing, such as {@code intake}, {@code split} or
     * {@code archive}.
     */
    STAGE("sdh.stage"),

    /**
     * A step of a stage's work that is timed, such as {@code process},
     * {@code commit} or {@code send}.
     */
    PHASE("sdh.phase"),

    /** An {@link ErrorCode}. */
    ERROR_CODE("sdh.error_code"),

    /**
     * The rule ID of the check that raised an issue on a record, such as
     * {@code DATE-1}: capitals, digits and hyphens only, checked, naming
     * the check in its set's rule catalogue, never a value.
     */
    RULE("sdh.rule"),

    /** An issue's severity: {@code error} or {@code warning}. */
    SEVERITY("sdh.severity"),

    /** The outcome of an operation, such as {@code ok} or {@code failed}. */
    RESULT("sdh.result"),

    /**
     * One of a stage's duties: {@code claim_sweep}, {@code reconcile} or
     * {@code maintenance}.
     */
    DUTY("sdh.duty"),

    /**
     * An accounting period, by its start, such as {@code
     * 2026-12-14T00:00:00Z} (docs/PIPELINE-ACCOUNTING.md §10).
     */
    PERIOD("sdh.period"),
    /**
     * The SHA-256 of a closed accounting period's signed report, in hex
     * (PIPELINE-ACCOUNTING.md §12).
     */
    REPORT_DIGEST("sdh.report_digest"),

    /**
     * Why something happened, such as an exception's class name: never an
     * exception's message.
     */
    REASON("sdh.reason"),

    /**
     * A failure's chain of causes, by class name, outermost first, joined
     * by commas, such as {@code ExecutionException,IllegalStateException}
     * ({@link Fields#failure}): never a message.
     */
    CAUSES("sdh.causes"),

    /**
     * Where the innermost cause of a failure was thrown: its top frames,
     * each a class, method and line, joined by commas ({@link
     * Fields#failure}). Names code, never data.
     */
    THROWN_AT("sdh.thrown_at"),

    /**
     * The first frame of a failure in this product's own code, when the
     * innermost cause's top frames are a library's ({@link
     * Fields#failure}): a class, method and line. Names code, never data.
     */
    THROWN_FROM("sdh.thrown_from"),

    /**
     * A database failure's SQLSTATE, such as {@code 40P01} for a deadlock
     * ({@link Fields#failure}): the SQL standard's five-character class and
     * subclass, never the message.
     */
    SQL_STATE("sdh.sql_state"),

    /** A record's sequence number in its file, from 0. */
    SEQ("sdh.seq"),

    /** A byte offset in the file. */
    OFFSET("sdh.offset"),

    /** How many of something, such as records or messages. */
    COUNT("sdh.count"),

    /**
     * How many records a producer's report lists as stored with warnings
     * (DESIGN.md (jn)).
     */
    WARNED_COUNT("sdh.warned_count"),

    /**
     * Whose a declined failure is to fix ({@code producer}, {@code set},
     * {@code pipeline}, {@code other}; STAGES.md §15.9): a party, never
     * the data.
     */
    CATEGORY("sdh.category"),

    /** A size in bytes. */
    BYTES("sdh.bytes"),

    /** The lease epoch, which goes up each time an instance takes the lease. */
    EPOCH("sdh.epoch"),

    /** The name of an Iceberg table. */
    TABLE("sdh.table"),

    /** Where a file was archived, such as {@code FAILED_FILES}. */
    ARCHIVE("sdh.archive"),

    /**
     * Who ran an operator command (design §11.4): an account name, never a
     * person's details.
     */
    OPERATOR("sdh.operator"),

    /**
     * A byte position within a record, such as where conversion failed
     * (design §6.4).
     */
    POSITION("sdh.position"),

    /**
     * The name of a landing intake (design §5.3), such as
     * {@code claims-sftp}: chosen in configuration, never a path or host.
     */
    INTAKE("sdh.intake"),

    /** An item's ID, a UUID: never its name or path. */
    ITEM_ID("sdh.item_id"),

    /**
     * Where an item came from, as its keyed hash ({@code SourceRef#hash},
     * design §5.3.2), which the landing tables already hold in the clear:
     * two items with the same one came from the same path, object key or
     * message ID. Never the reference itself.
     */
    SOURCE_REF("sdh.source_ref"),

    /**
     * Which sighting of its source an item was, as the ledger keys it
     * ({@code SourceRef#key}): a hash of the reference hash, size and
     * version, in hex. Two items from the same source with different ones
     * came from different versions, such as an object written twice.
     */
    SIGHTING("sdh.sighting"),

    /**
     * What kind of item was landed, such as {@code file}; on {@code
     * sdh.expiry.remaining}, what runs out, such as {@code certificate}.
     */
    KIND("sdh.kind"),

    /**
     * An Iceberg snapshot's ID, a number: of a table an intake reads
     * (design §5.3.18), never its data or file paths.
     */
    SNAPSHOT_ID("sdh.snapshot_id"),

    /** A message's type, such as {@code item.result}. */
    MESSAGE_TYPE("sdh.message_type"),

    /**
     * The version of what decides a stage's output beyond the record
     * (STAGES.md §6), as the stage running now has it: build, mapping and
     * a digest of the settings, never the settings themselves.
     */
    VERSION("sdh.version"),

    /** The version a record's stored output was made with. */
    STORED_VERSION("sdh.stored_version"),

    /**
     * Where an object stands in its line of processing (STAGES.md
     * §15.8.2), such as {@code g2 r1.3}: numbers, never content.
     */
    LINEAGE("sdh.lineage"),

    /**
     * The lineage, or generation such as {@code g2}, that superseded an
     * object (STAGES.md §15.8.3).
     */
    SUPERSEDED_BY("sdh.superseded_by"),

    /** An item's generation, from 1 (STAGES.md §15.8). */
    GENERATION("sdh.generation"),

    /** A reprocess run's ID (STAGES.md §15.8.4). */
    RUN_ID("sdh.run_id"),

    /**
     * The ID of an item that is an exact copy of an earlier one (STAGES.md
     * §15.5a), a UUID.
     */
    COPY_ID("sdh.copy_id"),

    /**
     * Why an object was made again (STAGES.md §15.8.7): {@code reprocess}
     * or {@code correction}.
     */
    CAUSE("sdh.cause"),

    /**
     * What a reprocess run chose by: {@code item}, {@code record} or
     * {@code made_by}; never the values given.
     */
    SELECTOR("sdh.selector"),

    /** What came of an object reprocessed: {@code stored} or {@code failed}. */
    OUTCOME("sdh.outcome"),

    /**
     * The restrictions that held back some of a record read, each
     * {@code <id>/<version>} (LOCKBOX.md §6.7); never the patient.
     */
    RESTRICTIONS("sdh.restrictions"),

    /**
     * A lockbox override grant (LOCKBOX.md §6.6): the grant made, or, on a
     * view or read it opened, the grants that opened it.
     */
    OVERRIDE_ID("sdh.override_id"),

    /** The ground an override grant is made on (LOCKBOX.md §6.6). */
    GROUND("sdh.ground"),

    /** The basis of the restriction an override grant overrides. */
    BASIS("sdh.basis"),

    /** Whom an override grant is for: {@code operator} or {@code reader}. */
    GRANTEE_KIND("sdh.grantee_kind"),

    /**
     * Who gave the consent an override grant records: {@code person} or
     * {@code substitute-decision-maker}.
     */
    CONSENT_FROM("sdh.consent_from"),

    /** How long a grant lasts, in minutes. */
    MINUTES("sdh.minutes"),

    /**
     * Whether a reprocess's output is the same as what it supersedes, by
     * digest (STAGES.md §15.8.2).
     */
    SAME_OUTPUT("sdh.same_output"),

    /** How many workers have claimed a record. */
    ATTEMPTS("sdh.attempts"),

    /** How many of an item's records failed, and were stored as they were. */
    FAILED_COUNT("sdh.failed_count"),

    /**
     * How many of an item's failures an operator declined to correct
     * (STAGES.md §15.3).
     */
    DECLINED_COUNT("sdh.declined_count"),

    /** How many of an item's failures are open: neither passed nor declined. */
    OPEN_COUNT("sdh.open_count"),

    /** How many of a reprocess run's objects were refused (§15.8.4). */
    REFUSED_COUNT("sdh.refused_count"),

    /**
     * Of a consent feed file, the Consents that changed the register
     * (LOCKBOX.md §6.2).
     */
    CHANGED_COUNT("sdh.changed_count"),

    /**
     * Of a consent feed's full set, the feed's restrictions in force it
     * left out: reported, never withdrawn (LOCKBOX.md §6.2).
     */
    ABSENT_COUNT("sdh.absent_count"),

    /** A consent feed file's ID in the stage's ledger (LOCKBOX.md §6.2). */
    FEED_ID("sdh.feed_id"),

    /**
     * The fingerprint of the key that signed a consent feed file:
     * {@code sha256:} and 16 hex digits (LOCKBOX.md §6.2).
     */
    SIGNER("sdh.signer"),

    /**
     * The broker's ID of a received message, such as
     * {@code topic/partition/offset} on Kafka: where it is on the queue,
     * never its content.
     */
    BROKER_MESSAGE_ID("sdh.broker_message_id"),

    /**
     * What an operator asked of an item, such as {@code RESUME} for a held
     * split item (STAGES.md §15.6e).
     */
    ACTION("sdh.action"),

    /**
     * A stage's release, the digest of the versions its pod stamps
     * (STAGES.md §14.4a): never a version's settings.
     */
    RELEASE("sdh.release"),

    /** How a stage's release was let in, such as {@code drained}. */
    LET_IN_BY("sdh.let_in_by"),

    /** How many versions something names, a number. */
    VERSION_COUNT("sdh.version_count"),

    /**
     * The compliance profile a node started under (docs/HIPAA.md §8.1),
     * such as {@code hipaa}.
     */
    PROFILE("sdh.profile"),

    /**
     * A compliance profile's check, such as {@code transport-plaintext}.
     */
    CHECK("sdh.check"),

    /**
     * The name of a setting, such as {@code sdh.crypto.wrap-provider}, or
     * of a JVM option: never its value.
     */
    SETTING("sdh.setting"),

    /**
     * A digest of a process's settings at its start, the values
     * {@code GET /settings} hides left out: SHA-256, hex. Two starts with
     * the same one had the same settings.
     */
    SETTINGS_DIGEST("sdh.settings_digest"),

    /**
     * Why an operator waived a compliance check, as configured: text about
     * the deployment, never about documents.
     */
    WAIVER_REASON("sdh.waiver_reason"),

    /**
     * The regions and countries a pipeline's data may be in, as set
     * (DATA-BOUNDARY.md, B1).
     */
    BOUNDARY("sdh.boundary"),

    /**
     * A destination of the pipeline's data allowed outside its boundary:
     * a host, a bucket or a service, never a whole setting.
     */
    DESTINATION("sdh.destination"),

    /** The cloud region or country a destination is in. */
    LOCATION("sdh.location"),

    /**
     * What a crossing of the boundary carries: {@code phi},
     * {@code pseudonymous} or {@code none}.
     */
    DATA_KIND("sdh.data_kind"),

    /**
     * What allows a crossing of the boundary, as configured: the reference
     * of the buyer's assessment, contract or approval.
     */
    CROSSING_BASIS("sdh.crossing_basis"),

    /**
     * Where someone who will be shown data is, as the request states it,
     * not as proved: a debug grant's grantee, or who gets a tier 0x export
     * (DATA-BOUNDARY.md, B5).
     */
    VIEWER_LOCATION("sdh.viewer_location"),

    /**
     * How a stated location stands to the data boundary: {@code inside},
     * {@code outside} or {@code no-boundary}.
     */
    LOCATION_STANDING("sdh.location_standing"),

    /**
     * The network address a control API call came from, or {@code unknown};
     * OpenTelemetry's name for it.
     */
    CLIENT_ADDRESS("client.address"),

    /**
     * The address of the proxy a control API call came through, if it came
     * through one the operator named; OpenTelemetry's name for it.
     */
    PEER_ADDRESS("network.peer.address"),

    /**
     * What an intake or facility is declared to be (DS4P-TAGGING.md T7):
     * {@code part2}, {@code specialty} or {@code none}.
     */
    DECLARED("sdh.declared"),

    /**
     * An intake's or facility's configured security labels, as one line of
     * HL7 v3 codes, such as {@code declared=part2 confidentiality=R
     * policy=42CFRPart2 handling=NORDSCLCD}: codes, never a record's
     * content (DS4P-TAGGING.md §5.7).
     */
    LABEL_CODES("sdh.label_codes"),

    /**
     * A digest of the security labels in force, reasons left out
     * (DS4P-TAGGING.md §5.1): SHA-256, hex. Two stages with the same one
     * treat every intake alike.
     */
    LABELS_DIGEST("sdh.labels_digest"),

    /**
     * The label digest a record's message carried from the stage before
     * (DS4P-TAGGING.md §5.1), where it differs from the receiving stage's
     * own ({@link #LABELS_DIGEST}): SHA-256, hex.
     */
    LABELS_DIGEST_RECEIVED("sdh.labels_digest_received"),

    /**
     * Why an intake's labels are what they are, as its privacy officer
     * configured it: text about the source, never about documents.
     */
    LABELS_REASON("sdh.labels_reason"),

    /**
     * How a configured facility is told (DS4P-TAGGING.md §5.2): {@code
     * organization <system>|<value>} or {@code prefix <prefix>}, as
     * configured; never a document's value.
     */
    FACILITY("sdh.facility"),

    /**
     * A record's ID (design §7.3): keyed over its content, so it names the
     * record without revealing it.
     */
    RECORD_ID("sdh.record_id"),

    /**
     * Who read a stored record outside the stages (HIPAA.md §4.3): the
     * name a reader is built with, such as a service account, never a
     * person's details.
     */
    READER("sdh.reader"),

    /**
     * Why a reader reads, as it is configured (HIPAA.md §4.3): a code such
     * as {@code TREAT}, {@code HPAYMT} or {@code PUBHLTH}, never free text
     * about a patient.
     */
    PURPOSE("sdh.purpose"),

    /**
     * The ticket an operator names for a step that needs one, such as
     * restoring an item in plaintext: a reference, never free text.
     */
    TICKET("sdh.ticket"),

    /** An audit chain's ID (HIPAA.md §3.1, audit controls). */
    CHAIN_ID("sdh.chain_id"),

    /**
     * An audit event's number in its chain, from 1, on the event's exported
     * copy: with {@link #CHAIN_ID}, where the journal holds it.
     */
    AUDIT_SEQ("sdh.audit_seq"),

    /**
     * How an operator's name was proved (CONTROL-API-DESIGN.md §10):
     * {@code jwt} or {@code mtls} through the control API, {@code cli}
     * when it was given to the CLI.
     */
    AUTH("sdh.auth"),

    /** The permission a control API call needed, such as pipeline.view. */
    PERMISSION("sdh.permission"),

    /**
     * Whether a control API call was let through: {@code allowed},
     * {@code denied} or {@code unauthenticated}.
     */
    DECISION("sdh.decision"),

    /** A control API request's own ID, which its answer names too. */
    REQUEST_ID("sdh.request_id"),

    /**
     * Why a control API action was asked for, as its caller gave it:
     * checked to be letters, digits and a few marks, so it can't hold a
     * document's text.
     */
    ACTION_REASON("sdh.action_reason"),

    /** A long operation's ID in the control API's record. */
    OPERATION_ID("sdh.operation_id"),

    /**
     * Whether a control API action was answered from its first answer,
     * a retry with the same idempotency key.
     */
    IDEMPOTENT_REPLAY("sdh.idempotent_replay"),

    /**
     * A principal's sealing key, by its fingerprint (the SHA-256 of the
     * key): one registered or revoked, or the one a result was sealed to.
     */
    SEALING_KEY("sdh.sealing_key"),

    /** The principal a sealing key is registered for. */
    KEY_PRINCIPAL("sdh.key_principal"),

    /** A debug case's ID (DEBUG-ACCESS.md §6). */
    CASE_ID("sdh.case_id"),

    /** A grant's ID in a debug case (DEBUG-ACCESS.md §7). */
    GRANT_ID("sdh.grant_id"),

    /** The principal a debug grant is for. */
    GRANTEE("sdh.grantee"),

    /**
     * A debug grant's tier, {@code 1} or {@code 2}; or {@code 0x}, a tier 0
     * view in its export form (DEBUG-ACCESS.md §5.2).
     */
    TIER("sdh.tier"),

    /**
     * The phase of a debug case a grant is for: {@code diagnose},
     * {@code fix-check} or {@code verify}.
     */
    GRANT_PHASE("sdh.grant_phase"),

    /**
     * The SHA-256 digest of the WSTL set a replay ran (DEBUG-ACCESS.md
     * §8.2): the stage's own, or an unsigned one given for a fix check; or
     * of a signed set not yet deployed that read coverage ran.
     */
    SET_DIGEST("sdh.set_digest"),

    /**
     * The key fingerprint of who signed a WSTL set not yet deployed, given
     * to read coverage (DATA-FAULT-RUNBOOK.md §15).
     */
    SET_SIGNER("sdh.set_signer"),

    /** How many sealed parts a control API answer sent. */
    PARTS("sdh.parts"),

    /**
     * The principal that asked for a control API operation needing four
     * eyes, on its approval, rejection and run.
     */
    REQUESTED_BY("sdh.requested_by"),

    /** The second principal that approved an operation needing four eyes. */
    APPROVED_BY("sdh.approved_by"),

    /**
     * What a pause applies to (CONTROL-API-DESIGN.md §9): a stage's
     * deployment, such as {@code convert/<connector ID>}.
     */
    CONTROL_SCOPE("sdh.control_scope"),

    /** Whether a stage is paused, or was before a change. */
    PAUSED("sdh.paused"),

    /** Records or items a stage's pods hold claims on now, live. */
    CLAIMS("sdh.claims"),

    /**
     * A KEK's reference (CONTROL-API-DESIGN.md §11): the one a stage wraps
     * new data with. A reference, never key material.
     */
    KEK("sdh.kek"),

    /** The KEK a re-key moves stored data from. */
    KEK_FROM("sdh.kek_from"),

    /** The KEK a re-key moves stored data to. */
    KEK_TO("sdh.kek_to"),

    /**
     * A message key's ID, as message headers name it (KEYS.md §5): an inbox
     * key's or a signing key's. An ID, never key material.
     */
    KID("sdh.kid"),

    /** The ID of the message key a replacement moves off (KEYS.md §5). */
    KID_PREVIOUS("sdh.kid_previous"),

    /**
     * Which of a stage's message keys an event is about: {@code inbox} or
     * {@code upstream-signer} (KEYS.md §5).
     */
    KEY_ROLE("sdh.key_role"),

    /**
     * When the overlap of an old and a new message key ends, ISO-8601
     * (KEYS.md §5).
     */
    OVERLAP_UNTIL("sdh.overlap_until"),

    /** Data files rewritten, such as by a re-key. */
    FILES("sdh.files"),

    /** Rows changed, such as by a re-key. */
    ROWS("sdh.rows"),

    /**
     * How long a stage keeps its rows (CONTROL-API-DESIGN.md §11), as an
     * ISO-8601 duration, or {@code forever}.
     */
    RETENTION("sdh.retention"),

    /** Tables dropped, such as by an erasure. */
    TABLES("sdh.tables"),

    /**
     * The tables whose rows of a purged item were kept, by name, comma
     * separated: the access log's subject register, unless the buyer's
     * erasure policy removes them (ACCESS-LOG.md §7).
     */
    KEPT("sdh.kept"),

    /** Stored objects removed, such as by an erasure. */
    OBJECTS("sdh.objects"),

    /**
     * The reference of the buyer's privacy official's sign-off of the tier
     * 0x export form, as the buyer's records file it (DEBUG-ACCESS.md
     * §5.2): a record number, never the signed form.
     */
    SIGN_OFF("sdh.sign_off"),

    /**
     * The TLS listener a client certificate was checked at: {@code
     * control} for the control API, {@code landing.push} for an HTTP push
     * intake (DESIGN.md (jm)). On {@code sdh.expiry.remaining}, also {@code
     * collector} for the telemetry's CAs and {@code messages} for a key
     * overlap.
     */
    LISTENER("sdh.listener"),

    /**
     * Where a certificate's revocation status came from: {@code crl},
     * {@code ocsp}, {@code ocsp_cache} or {@code none} (DESIGN.md (jm)).
     */
    REVOCATION_SOURCE("sdh.revocation_source");

    /**
     * The keys telemetry may carry: those of the attributes above, and
     * {@code event.name}, which OpenTelemetry uses to name events.
     */
    public static final Set<String> ALLOWED_KEYS = allowedKeys();

    /** The attribute's key, as exporters see it. */
    private final String key;

    /**
     * Creates an attribute.
     *
     * @param key the attribute's key
     */
    Attr(String key)
    {
        this.key = key;
    }

    /**
     * The attribute's key, as exporters see it.
     *
     * @return the key, such as {@code sdh.item_id}
     */
    public String key()
    {
        return key;
    }

    /**
     * Collects the allowed keys.
     *
     * @return every attribute's key, and {@code event.name}
     */
    private static Set<String> allowedKeys()
    {
        Set<String> keys = Arrays.stream(values()).map(Attr::key)
                .collect(Collectors.toCollection(HashSet::new));
        keys.add("event.name");
        return Set.copyOf(keys);
    }
}
