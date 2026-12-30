/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import java.util.Locale;
import java.util.Optional;

/**
 * The checks of the {@code hipaa} compliance profile (docs/HIPAA.md §8.1,
 * design §7.6). Each can be waived on its own, with a reason, as
 * {@code sdh.compliance.waive.<id>}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum ComplianceCheck
{

    /**
     * A plaintext endpoint: {@code http://}, {@code ws://},
     * {@code amqp://}, Artemis without TLS, an Azure connection string over
     * HTTP or to a development emulator (45 CFR 164.312(e)).
     */
    TRANSPORT_PLAINTEXT("transport-plaintext",
            "a plaintext endpoint"),

    /**
     * A Postgres connection that doesn't verify the server's certificate:
     * {@code sslmode} must be {@code verify-ca} or {@code verify-full}
     * (45 CFR 164.312(d), (e)).
     */
    TRANSPORT_DATABASE("transport-database",
            "a database connection without verified TLS"),

    /**
     * A broker reached without TLS: Kafka without {@code SSL} or
     * {@code SASL_SSL}, RabbitMQ without {@code spring.rabbitmq.ssl}, SQS
     * at a plaintext endpoint, Pub/Sub without authentication
     * (45 CFR 164.312(d), (e)).
     */
    TRANSPORT_BROKER("transport-broker",
            "a broker connection without TLS or authentication"),

    /**
     * A connection the profile can't judge: a Camel component or a JDBC
     * driver it doesn't know.
     */
    TRANSPORT_UNCHECKED("transport-unchecked",
            "a connection the profile can't check"),

    /**
     * Keys held in a local keystore or PEM file rather than a KMS
     * (45 CFR 164.312(a)(2)(iv); 74 FR 42742, keys kept apart from the
     * data).
     */
    KEYS_LOCAL("keys-local", "keys held locally, not in a KMS"),

    /**
     * No audit export: audit events would reach only the console log
     * (45 CFR 164.312(b)).
     */
    AUDIT_EXPORT("audit-export", "no audit export"),

    /**
     * No durable audit journal: audit events would be kept only as long
     * as the export and console log keep them (45 CFR 164.312(b),
     * 164.414(b)).
     */
    AUDIT_JOURNAL("audit-journal", "no durable audit journal"),

    /**
     * No archive of the audit journal outside the database: whoever can
     * write the database could delete whole chains unseen, and pruning
     * would keep no copy (design §12.3, revision (jc); 45 CFR 164.312(b),
     * 164.312(c)(1), 164.316(b)(2)).
     */
    AUDIT_ARCHIVE("audit-archive", "no audit archive outside the database"),

    /**
     * An audit archive in a store that doesn't keep what is written
     * unchangeable (S3 Object Lock with a default retention, a locked GCS
     * retention policy), or that can't say (Azure, or no right to ask).
     * Found when the archive is opened, by asking the store.
     */
    AUDIT_ARCHIVE_LOCK("audit-archive-lock",
            "an audit archive whose store doesn't lock what is written,"
            + " or can't say"),

    /**
     * Object storage reached without authentication.
     */
    STORAGE_NO_AUTH("storage-no-auth",
            "object storage without authentication"),
    /**
     * A table in an object store without versioning on, or whose
     * versioning can't be read (Azure, a store that doesn't say, or no
     * right to ask): a deleted or overwritten object couldn't be brought
     * back after a restore (design §18.8; 45 CFR 164.308(a)(7)(ii)(A)).
     * Found when the table is opened, by asking the store, not from the
     * settings.
     */
    STORE_VERSIONING("store-versioning",
            "an object store without versioning, or whose versioning"
            + " can't be read"),

    /**
     * A JVM that may write memory, and so PHI, to disk or let a tool read
     * it: heap dumps, core dumps, an {@code hs_err} file, or the attach
     * mechanism (design §7.5, §14.1).
     */
    JVM_DUMPS("jvm-dumps", "a JVM that may dump memory"),

    /**
     * A node whose memory, and so PHI, may be swapped to a disk: the host
     * has swap that isn't zram and the container's cgroup doesn't forbid
     * it, or either can't be read (HARDENING.md §3; 45 CFR
     * 164.310(d)(1), 164.312(a)(2)(iv)). Found from the host, not the
     * settings. Encrypted swap is a reason to waive it.
     */
    MEMORY_SWAP("memory-swap", "memory that may be swapped to a disk"),

    /**
     * A control API served without TLS: callers' tokens, and the results
     * they read, would cross the network in the clear
     * (CONTROL-API-DESIGN.md §12; 45 CFR 164.312(e)).
     */
    CONTROL_TLS("control-tls", "a control API without TLS"),

    /**
     * A control API that accepts tokens issued for longer than 90 minutes,
     * so a stolen token stays useful for longer (CONTROL-API-DESIGN.md
     * §12; 45 CFR 164.312(a)(2)(iii), (d)). 90 minutes is the longest of
     * Entra ID's default tokens; the API's own default is an hour.
     */
    CONTROL_TOKEN_LIFETIME("control-token-lifetime",
            "a control API that accepts long-lived tokens"),

    /**
     * A control API that accepts tokens without checking that their
     * caller signed in with more than one factor: neither
     * {@code sdh.control.auth.jwt.mfa.acr} nor {@code .amr} is set
     * (IDENTITY.md §3.1; 45 CFR 164.312(d)). Client certificates don't
     * need it.
     */
    CONTROL_MFA("control-mfa",
            "a control API that accepts tokens without a multi-factor"
                    + " sign-in"),

    /**
     * A control API that accepts client certificates with neither a
     * revocation list ({@code sdh.control.auth.mtls.crl}) nor OCSP
     * ({@code sdh.control.auth.mtls.ocsp}): a revoked
     * certificate is let in until it expires or its subject is removed
     * from the roles (CONTROL-API-DEPLOYMENT.md §3.2; 45 CFR
     * 164.308(a)(3)(ii)(C), 164.312(d)).
     */
    CONTROL_REVOCATION("control-revocation",
            "a control API that accepts client certificates without"
                    + " checking their revocation"),

    /**
     * An HTTP push intake that accepts producers' client certificates with
     * neither revocation lists ({@code sdh.landing.http.mtls.crl}) nor
     * OCSP ({@code sdh.landing.http.mtls.ocsp}): a revoked producer
     * certificate lands PHI until it expires or its subject is taken off
     * the list (NETWORK.md §5; 45 CFR 164.312(d), 164.312(e)(1)).
     */
    PUSH_REVOCATION("push-revocation",
            "a push intake that accepts producer certificates without"
                    + " checking their revocation"),

    /**
     * A control API or HTTP push intake whose client certificates' checks
     * let one in when its revocation status can't be had ({@code
     * sdh.control.auth.mtls.soft-fail}, {@code
     * sdh.landing.http.mtls.soft-fail}): while the CA's list and responder
     * can't be reached, a revoked certificate is let in, though audited
     * (DESIGN.md (jm); 45 CFR 164.312(d)). Allowed only as this named
     * waiver, with its reason.
     */
    REVOCATION_SOFT_FAIL("revocation-soft-fail",
            "client certificates let in when their revocation status"
                    + " can't be had"),

    /**
     * No longest retention ({@code sdh.maintenance.retention-bounds.maximum}
     * unset), or maintenance, which applies retention, off: PHI the
     * customer's records policy says to remove would be kept for ever
     * (RETENTION.md §2.1; 45 CFR 164.310(d)(2)(i), 164.504(e)(2)(ii)(J)).
     * With a maximum, a stage whose own retention is unset doesn't start,
     * and an operator can't set {@code forever}.
     */
    RETENTION("retention",
            "no longest retention, so rows may be kept for ever"),

    /**
     * A transform stage whose WSTL set is neither pinned
     * ({@code sdh.transform.wstl-digest}) nor required to be signed
     * ({@code sdh.transform.wstl-signers}): another set, which could
     * change every resource it makes from PHI, would start without notice
     * (UPGRADES.md §3.4; 45 CFR 164.312(c)(1)).
     */
    WSTL_UNPINNED("wstl-unpinned",
            "a WSTL set that is neither pinned by its digest nor signed"),

    /**
     * A transform stage with its provenance off
     * ({@code sdh.transform.provenance.enabled} false): its FHIR outputs
     * wouldn't say which organization transformed them, with which set,
     * from which item, or which output a revised one replaces
     * (TRANSFORM-PROVENANCE.md §6; 45 CFR 164.312(b), 164.312(c)(1)).
     */
    PROVENANCE_OFF("provenance-off",
            "a transform stage whose FHIR outputs carry no provenance"),

    /**
     * A split or transform stage asked to keep the access log
     * ({@code sdh.compliance.jurisdictions}) with no subject register KEK
     * ({@code sdh.crypto.keys.access-subjects-kek}): the log couldn't name
     * the patient (ACCESS-LOG.md §8; PHIPA s. 10.1(4)(d), EHDS Annex II).
     * The stage can't start without the key in any case.
     */
    ACCESS_LOG_REGISTER("access-log-register",
            "an access log asked for with no subject register key"),

    /**
     * A transform stage keeping the access log with no accountable role
     * ({@code sdh.stage.access-log.accountable}): a stage's own handling
     * would name no person or role answering for it (ACCESS-LOG.md §5.4;
     * PHIPA s. 10.1(4)(c)).
     */
    ACCESS_LOG_ACCOUNTABLE("access-log-accountable",
            "an access log naming no role accountable for the stages"),

    /**
     * A transform stage keeping the access log that reads no other stage's
     * journal ({@code sdh.stage.access-log.journals}): its log would show
     * only its own events, not landing's, split's or convert's
     * (ACCESS-LOG.md §6.1).
     */
    ACCESS_LOG_JOURNALS("access-log-journals",
            "an access log reading no other stage's audit journal"),

    /**
     * A split stage of CSV keeping the access log with no columns naming
     * the patient ({@code sdh.stage.subject-columns}): every row would be
     * unresolved. Waived, with the reason, when the rows hold no patient
     * (ACCESS-LOG.md §5.2).
     */
    ACCESS_LOG_SUBJECT_COLUMNS("access-log-subject-columns",
            "CSV split for an access log with no patient columns"),

    /**
     * A split stage of CSV files with a header row, with no columns to
     * expect ({@code sdh.split.options}, {@code csv.columns}). A mapping
     * reads columns by place, so after a sender moved one, a security label
     * or a patient's identifier would be read from the wrong column with no
     * error (CSV-PRIVACY.md P1). Asked under the profile whatever the
     * jurisdictions.
     */
    CSV_COLUMNS("csv-columns",
            "CSV split without checking the header is the expected one"),

    /**
     * A subject register kept for less time than the audit archive's lock
     * keeps the journal ({@code sdh.access-log.retention}), or kept for a
     * set time when the archive's store won't say for how long: older
     * events would lose whom they were about (ACCESS-LOG.md §7). Checked as
     * the archive is opened.
     */
    ACCESS_LOG_RETENTION("access-log-retention",
            "a subject register kept for less time than the audit archive"),

    /**
     * A transform stage under a jurisdiction ({@code
     * sdh.compliance.jurisdictions}) with no lockbox register
     * ({@code sdh.crypto.keys.restrictions-kek}): a person's restriction
     * couldn't be taken or kept (LOCKBOX.md §6.8). That the register and
     * its key can be reached is checked as the stage starts: it doesn't
     * start without them.
     */
    RESTRICTIONS_REGISTER("restrictions-register",
            "a jurisdiction named with no lockbox register"),

    /**
     * A security label setting ({@code sdh.labels}) that is malformed: a
     * code outside the pinned HL7 Terminology lists, an unknown setting
     * name, or a facility told neither by organization nor by prefix
     * (DS4P-TAGGING.md §5.6, T6). Checked under every profile, and never
     * waived: a mistyped code is never right.
     */
    LABELS_CODES("labels-codes",
            "a security label setting that is malformed, or a code that"
                    + " isn't in the pinned list"),

    /**
     * A transform stage with an intake or facility declared {@code part2}
     * whose labels lack {@code 42CFRPart2}, {@code NORDSCLCD} or
     * confidentiality of at least {@code R} (DS4P-TAGGING.md T7; 42 CFR
     * 2.12(d), 2.32). The lockbox's {@code restrictions-part2}.
     */
    LABELS_PART2("labels-part2",
            "a Part 2 intake without Part 2's labels"),

    /**
     * A transform stage with an intake or facility declared
     * {@code specialty} whose labels lack a sensitivity code or
     * confidentiality of at least {@code R} (DS4P-TAGGING.md T7).
     */
    LABELS_SPECIALTY("labels-specialty",
            "a specialty intake without a sensitivity code or restricted"
                    + " confidentiality"),

    /**
     * A transform stage with an intake or facility given labels without a
     * reason ({@code sdh.labels.intakes.<intake>.reason}): the audit trail
     * wouldn't say who decided them, or why (DS4P-TAGGING.md §5.1).
     */
    LABELS_REASON("labels-reason", "security labels given no reason"),

    /**
     * A stage starting with an intake's or facility's labels lowered or
     * removed when it was declared {@code part2} at the last start
     * (DS4P-TAGGING.md T5): its records would be stored less restricted
     * than before. Found as the stage starts, against the labels it last
     * started with. A correction is made by waiving it, with the reason.
     */
    LABELS_LOWERING("labels-lowering",
            "a Part 2 intake's labels lowered"),

    /**
     * A destination outside the data boundary
     * ({@code sdh.compliance.boundary}) that no crossing
     * ({@code sdh.compliance.crossings}) names: the pipeline's data, or the
     * keys to it, would be held or handled where the operator says they
     * may not be (DATA-BOUNDARY.md, B2). Checked under every profile where
     * a boundary is set, and never waived: a crossing names one
     * destination and what allows it, where a waiver would let every one
     * pass.
     */
    DATA_BOUNDARY("data-boundary",
            "a destination outside sdh.compliance.boundary that"
                    + " sdh.compliance.crossings doesn't name"),

    /**
     * A destination whose location isn't known, with a data boundary set:
     * the settings don't tell it and {@code sdh.compliance.locations}
     * doesn't declare it, or declares another than the settings tell
     * (DATA-BOUNDARY.md §6.2, R2). Checked under every profile where a
     * boundary is set.
     */
    DATA_LOCATION("data-location",
            "a destination whose location isn't known, or is declared"
                    + " otherwise than the settings tell: declare it in"
                    + " sdh.compliance.locations"),

    /**
     * The CLI allowed to run the operations that need a second person's
     * approval (CONTROL-API-DESIGN.md §3, §6): erasure, plaintext
     * break-glass, re-keying and audit prune. The CLI can't prove two
     * people, so under the profile it refuses them unless this is waived.
     * It is never a reason to refuse a start: it is found only when it is
     * waived, so the waiver is shown, and audited, with every other.
     */
    CLI_FOUR_EYES("cli-four-eyes",
            "the CLI allowed to run operations that need four eyes");

    /** The check's ID, as waivers name it. */
    private final String id;

    /** What a finding of it means, for messages. */
    private final String meaning;

    /**
     * Creates a check.
     *
     * @param id      the check's ID
     * @param meaning what a finding of it means
     */
    ComplianceCheck(String id, String meaning)
    {
        this.id = id;
        this.meaning = meaning;
    }

    /**
     * The check's ID, as {@code sdh.compliance.waive.<id>} names it.
     *
     * @return the ID
     */
    public String id()
    {
        return id;
    }

    /**
     * What a finding of this check means, for messages.
     *
     * @return the meaning
     */
    public String meaning()
    {
        return meaning;
    }

    /**
     * Whether an operator may waive the check.
     *
     * @return false for {@link #LABELS_CODES}, which is never right, and
     *         {@link #DATA_BOUNDARY}, which a named crossing allows; true
     *         for every other
     */
    public boolean waivable()
    {
        return this != LABELS_CODES && this != DATA_BOUNDARY;
    }

    /**
     * The check with an ID.
     *
     * @param id the ID, in any case, with dashes, dots or underscores
     *           between its words (an environment variable's name gives
     *           dots)
     * @return the check; empty if no check has that ID
     */
    public static Optional<ComplianceCheck> byId(String id)
    {
        String wanted = id.toLowerCase(Locale.ROOT).replaceAll("[._]", "-");
        for (ComplianceCheck check : values())
        {
            if (check.id.equals(wanted))
            {
                return Optional.of(check);
            }
        }
        return Optional.empty();
    }
}
