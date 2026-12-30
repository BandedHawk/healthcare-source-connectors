/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import com.sdh.healthcare.connector.contract.audit.ReadAudit;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageRejectedException;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordLocation;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.security.PrivateKey;
import java.security.interfaces.ECPublicKey;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The one entry point for systems that consume connector messages.
 *
 * <pre>{@code
 * QueueReader reader = QueueReader.builder()
 *     .recipientKey("downstream-2026", myPrivateKey)
 *     .trustedSigner("connector-2026", connectorPublicKey)
 *     .catalog(icebergCatalog)
 *     // Needs unwrap rights on the records KEK only.
 *     .keyProvider(kmsKeyProvider)
 *     .auditAs("svc-fhir-load")
 *     .purpose("TREAT")
 *     // The lockbox: as the pipeline's restrictions_reader_<p> login.
 *     .restrictions(registerDataSource, "sdh_transform")
 *     .identifier("urn:ietf:rfc:3986", "urn:sdh:reader:fhir-load")
 *     .build();
 *
 * ConnectorMessage message = reader.decode(brokerMessageBody);
 * switch (message) {
 *     // JSON when stored.mapping() isn't null (csv-row/2, ccda/2, x12/1,
 *     // edifact/1).
 *     case RecordStored stored -> {
 *         try (InputStream input = reader.openRecord(stored)) { ... }
 *     }
 *     // An item's records are all here: none failed, or every failure
 *     // was declined (STAGES.md §15.6).
 *     case ItemConverted done -> { ... }
 *     default -> { }
 * }
 * }</pre>
 * <p>
 * <b>Every record opened is audited</b> (HIPAA.md §4.3): who read it,
 * by the name given to {@link Builder#auditAs}, why, by the purpose code
 * given to {@link Builder#purpose}, and which record, by its IDs and
 * table, never its content. By default the read is written to the
 * {@code sdh.audit} log; {@link Builder#audit} sends it to a durable
 * journal instead, such as connector-core's {@code TelemetryReadAudit}. A
 * stage reading its own input, whose processing is audited already, says
 * so with {@link Builder#withinStage}.
 * <p>
 * <b>The lockbox</b> (LOCKBOX.md §6.4): every other reader says whether it
 * applies, with {@link Builder#restrictions} (the restrictions register,
 * and the reader's purpose) or {@link Builder#unrestricted}. Before
 * anything is decrypted, a record a person's restriction covers for this
 * reader comes without the resources it covers, or not at all
 * ({@link RecordRestrictedException}); so does a record closed by its
 * labels, a Part 2 record once {@link Builder#part2} is on, or one its
 * source blocked, unless a consent in the register opens it to this
 * reader. An unrestricted reader gets no closed record, and no record at
 * all from a table marked as kept under a register
 * ({@link #RESTRICTIONS_REGISTER}). The register
 * unreadable: {@link RestrictionsUnavailableException}, never the record.
 * {@link #open} says whether anything was left out; {@link Builder#notice}
 * sets what the record shows of it.
 * <p>
 * The message envelope, encryption, chunk layout and table layout are all
 * handled here. Consumers see only the message records and the record
 * bytes. Thread-safe.
 * <p>
 * Delivery is at least once: a stage sends a message again after a crash,
 * with the same contract {@code messageId} (for a record, its item and
 * record IDs). A reprocess is never a repeat: its generation or revision
 * is in its ID (STAGES.md §15.8.2). {@link #decodeNew} drops a message
 * whose ID this reader has decoded recently, the last
 * {@link Builder#repeatMemory} IDs; {@link #decode} returns every
 * message. The memory is the process's own, so a consumer that must never
 * process a record twice, across its restarts too, keeps the record IDs it
 * has processed itself.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class QueueReader implements AutoCloseable
{

    /** How many expired snapshots are remembered. */
    private static final int EXPIRED_KEPT = 4096;

    /**
     * The table property that says people's restrictions on the table's
     * records are kept in a register, which every reader must apply. The
     * transform stage sets it on its sink as it starts with a register,
     * and nothing removes it.
     */
    public static final String RESTRICTIONS_REGISTER =
            "sdh.restrictions-register";

    /** The name a reader built without {@link Builder#auditAs} reads as. */
    public static final String UNNAMED = "unnamed";

    /** A reader's name: a service account or similar, never a person's. */
    private static final Pattern READER_NAME =
            Pattern.compile("[A-Za-z0-9._@+:/-]{1,128}");

    /**
     * The largest record the lockbox will leave resources out of: a larger
     * one it would filter is held back whole.
     */
    static final int FILTER_LIMIT = 256 * 1024 * 1024;

    /** A purpose of use: a code, never free text. */
    private static final Pattern PURPOSE_CODE =
            Pattern.compile("[A-Za-z0-9._-]{1,64}");

    /** The log reads go to when no journal is given. */
    private static final Logger AUDIT_LOG = LoggerFactory.getLogger(
            "sdh.audit");

    /** Writes a read to the {@code sdh.audit} log. */
    static final ReadAudit LOG_AUDIT = read -> AUDIT_LOG.info(
            "{} reader={} purpose={} item_id={} seq={} record_id={}"
                    + " table={}.{} outcome={} restrictions={}",
            ReadAudit.RecordRead.ACCESSED.equals(read.outcome())
                    ? "restriction.accessed" : "reader.record_read",
            read.reader(), read.purpose(), read.itemId(), read.seq(),
            read.recordId(), read.namespace(), read.table(), read.outcome(),
            String.join(",", read.restrictions()));

    /**
     * Decrypts messages and checks their signatures; null for a reader
     * built without message keys, which only reads records.
     */
    private final MessageOpener opener;

    /** The catalog the records' tables are in. */
    private final Catalog catalog;

    /** The only catalog name messages may refer to; null for any. */
    private final String expectedCatalogName;

    /** Whether it said no register applies: it reads no table with one. */
    private final boolean unrestricted;

    /** The batch data keys unwrapped so far. */
    private final BatchKeyCache keys;

    /** Where reads are recorded; null for a stage's own reads. */
    private final ReadAudit audit;

    /** Who reads, for the audit. */
    private final String reader;

    /** Why, for the audit; null if not given. */
    private final String purpose;

    /** What the lockbox lets through; null for a stage's own reads. */
    private final Lockbox lockbox;

    /** What a record shows of what was held back. */
    private final Notice notice;

    /**
     * The message IDs decoded most recently by {@link #decodeNew}, oldest
     * first; guarded by itself.
     */
    private final Map<String, Boolean> seen;

    /** The tables loaded so far, by identifier. */
    private final Map<TableIdentifier, Table> tables =
            new ConcurrentHashMap<>();

    /**
     * Snapshots messages named that were still missing after a refresh:
     * expired, so not refreshed for again. A backlog older than the
     * tables' snapshot retention then costs a refresh per commit, not per
     * message. The most recent {@value #EXPIRED_KEPT}; guarded by itself.
     */
    private final Map<Long, Boolean> expired =
            new LinkedHashMap<>(16, 0.75f, true)
            {
                private static final long serialVersionUID = 1L;

                @Override
                protected boolean removeEldestEntry(
                        Map.Entry<Long, Boolean> eldest)
                {
                    return size() > EXPIRED_KEPT;
                }
            };

    /**
     * Creates a reader from a builder's settings.
     *
     * @param builder the settings
     * @throws NullPointerException     if the catalog or key provider is
     *                                  missing
     * @throws IllegalStateException    if a reader outside the stages
     *                                  doesn't say whether the lockbox
     *                                  applies, or the register is given
     *                                  without a purpose
     * @throws IllegalArgumentException if the register's schema isn't a
     *                                  plain name
     */
    private QueueReader(Builder builder)
    {
        if (!builder.withinStage && builder.restricted == null)
        {
            throw new IllegalStateException("Say whether the lockbox"
                    + " applies: restrictions(...) or unrestricted()");
        }
        // An operator tool has asked before a view shows a record; one that
        // shows none, or answers the person's own request, reads them all.
        this.lockbox = builder.withinStage || builder.operatorView ? null
                : new Lockbox(builder.register, builder.schema,
                        builder.identifiers, builder.purpose,
                        builder.part2Handling, builder.part2Intake,
                        builder.part2Facilities);
        if (!builder.withinStage && builder.register != null)
        {
            Lockbox.checkPolicy(builder.register, builder.schema,
                    builder.noticeSet, builder.part2Handling,
                    builder.part2Intake, builder.part2Facilities);
        }
        this.notice = builder.notice;
        this.opener = builder.recipients.isEmpty()
                && builder.signers.isEmpty() ? null
                : new MessageOpener(builder.recipients, builder.signers,
                        Set.copyOf(builder.revoked));
        this.catalog = Objects.requireNonNull(builder.catalog, "catalog");
        this.expectedCatalogName = builder.expectedCatalogName;
        this.unrestricted = !builder.withinStage && !builder.operatorView
                && !builder.restricted;
        this.keys = new BatchKeyCache(
                Objects.requireNonNull(builder.keyProvider, "keyProvider"),
                builder.keyCacheSize);
        this.audit = builder.withinStage ? null : builder.audit;
        this.reader = builder.reader;
        this.purpose = builder.purpose;
        int memory = builder.repeatMemory;
        this.seen = new LinkedHashMap<>(16, 0.75f, true)
        {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(
                    Map.Entry<String, Boolean> eldest)
            {
                return size() > memory;
            }
        };
    }

    /**
     * Starts building a reader.
     *
     * @return a new builder
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Decrypts the broker message body, checks the connector's signature and
     * parses the payload. If the message is rejected, the exception's
     * {@link MessageRejectedException#reason()} says why.
     *
     * @param body the broker message's body
     * @return the message
     * @throws MessageRejectedException if the message can't be trusted or
     *                                  uses an unsupported contract major
     *                                  version
     * @throws IllegalStateException    if the reader was built without
     *                                  message keys
     */
    public ConnectorMessage decode(byte[] body) throws MessageRejectedException
    {
        if (opener == null)
        {
            throw new IllegalStateException(
                    "This reader was built to read records only");
        }
        return opener.open(body);
    }

    /**
     * Decodes a message as {@link #decode} does, but drops it if this
     * reader has decoded one with the same contract {@code messageId}
     * recently: a message sent again after a stage's crash, under the same
     * ID. A record's message ID is its
     * item's and record's IDs, so a record is returned once.
     *
     * @param body the broker message's body
     * @return the message; empty if it repeats one decoded recently
     * @throws MessageRejectedException if the message can't be trusted or
     *                                  uses an unsupported contract major
     *                                  version
     * @throws IllegalStateException    if the reader was built without
     *                                  message keys
     */
    public Optional<ConnectorMessage> decodeNew(byte[] body)
            throws MessageRejectedException
    {
        ConnectorMessage message = decode(body);
        synchronized (seen)
        {
            if (seen.put(message.messageId(), Boolean.TRUE) != null)
            {
                return Optional.empty();
            }
        }
        return Optional.of(message);
    }

    /**
     * Streams the plaintext of the record a message announces.
     *
     * @param message the message announcing the record
     * @return a stream of the record's plaintext
     * @throws RecordNotFoundException          if the record is not (or no
     *                                          longer) in the table
     * @throws RecordRestrictedException        if the lockbox holds all of
     *                                          it back
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     * @see #openRecord(RecordLocation)
     */
    public InputStream openRecord(RecordInStorage message)
    {
        return openRecord(message.location());
    }

    /**
     * Streams the plaintext of a stored record. Every chunk is authenticated
     * as it is read, and the stream fails if any chunk is missing,
     * duplicated, out of place or of the wrong length. It holds at most one
     * decrypted chunk (8 MiB) in memory, plus any chunks the scan returns
     * ahead of order.
     *
     * The read is audited once the record is found and the lockbox has
     * decided, before any of it is decrypted; for a record it leaves
     * resources out of, once they are left out, which needs the whole
     * record in memory.
     *
     * @param location where the record is: from its message, or made from
     *                 a stored row by a stage
     * @return a stream of the record's plaintext, as the lockbox lets this
     *         reader have it
     * @throws RecordNotFoundException          if the record is not (or no
     *                                          longer) in the table; for a
     *                                          reader set to
     *                                          {@link Notice#NONE}, also
     *                                          if the lockbox holds all of
     *                                          it back
     * @throws RecordRestrictedException        if the lockbox holds all of
     *                                          it back
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     */
    public InputStream openRecord(RecordLocation location)
    {
        Access access = access(location, FILTER_LIMIT);
        return access.stream() != null ? access.stream()
                : new ByteArrayInputStream(access.opened().content());
    }

    /**
     * Reads a whole record into memory, as the lockbox lets this reader
     * have it, and says whether anything was left out.
     *
     * @param location where the record is
     * @param maxBytes the largest record to read
     * @return the record, and what was done to it
     * @throws IllegalArgumentException         if the record is larger
     *                                          than {@code maxBytes}
     * @throws UncheckedIOException             if the record can't be read
     * @throws RecordNotFoundException          as for
     *                                          {@link #openRecord}
     * @throws RecordRestrictedException        as for
     *                                          {@link #openRecord}
     * @throws RestrictionsUnavailableException as for
     *                                          {@link #openRecord}
     */
    public Opened open(RecordLocation location, int maxBytes)
    {
        if (location.plaintextLength() > maxBytes)
        {
            throw new IllegalArgumentException(
                    "Record is larger than maxBytes");
        }
        Access access = access(location, maxBytes);
        if (access.stream() == null)
        {
            return access.opened();
        }
        try (InputStream input = access.stream())
        {
            return new Opened(input.readAllBytes(), false, false);
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Opens a record as the lockbox lets this reader have it, and audits
     * the read.
     *
     * @param location where the record is
     * @param limit    the largest record to leave resources out of
     * @return the record as stored, to stream; or as filtered, in memory
     */
    private Access access(RecordLocation location, int limit)
    {
        Table table = table(location.storage());
        RecordInputStream stream = RecordInputStream.open(table, location,
                keys);
        if (lockbox == null)
        {
            audit(location, ReadAudit.RecordRead.READ, List.of());
            return new Access(stream, null);
        }
        Lockbox.Decision decision;
        try
        {
            decision = lockbox.decide(location.recordId(), stream.policy(),
                    stream.facility(), Instant.now());
        }
        catch (RuntimeException failure)
        {
            quietly(stream);
            throw failure;
        }
        if (decision.clear())
        {
            accessed(location, decision);
            audit(location, ReadAudit.RecordRead.READ, List.of());
            return new Access(stream, null);
        }
        if (decision.whole() || location.plaintextLength() > limit)
        {
            quietly(stream);
            audit(location, ReadAudit.RecordRead.RESTRICTED,
                    decision.restrictions());
            throw withheld();
        }
        byte[] stored;
        try (InputStream input = stream)
        {
            stored = input.readAllBytes();
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        Optional<BundleFilter.Filtered> filtered = BundleFilter.apply(stored,
                decision.denied(), decision.only(), notice == Notice.PHIPA,
                decision.part2(), decision.refrain());
        Arrays.fill(stored, (byte) 0);
        if (filtered.isEmpty())
        {
            audit(location, ReadAudit.RecordRead.RESTRICTED,
                    decision.restrictions());
            throw withheld();
        }
        boolean partial = filtered.get().partial();
        accessed(location, decision);
        if (!decision.overrides().isEmpty())
        {
            audit(location, ReadAudit.RecordRead.OVERRIDDEN,
                    decision.overrides().stream()
                            .map(id -> "override/" + id).toList());
        }
        else
        {
            audit(location, partial ? ReadAudit.RecordRead.PARTIAL
                    : ReadAudit.RecordRead.READ,
                    partial ? decision.restrictions() : List.of());
        }
        return new Access(null, new Opened(filtered.get().content(), partial,
                decision.part2()));
    }

    /**
     * Tells of a locked person's record read by a reader a restriction in
     * force over it doesn't name (LOCKBOX.md §6.7): before the read itself.
     *
     * @param location the record
     * @param decision what the lockbox decided
     */
    private void accessed(RecordLocation location, Lockbox.Decision decision)
    {
        if (!decision.accessed().isEmpty())
        {
            audit(location, ReadAudit.RecordRead.ACCESSED,
                    decision.accessed());
        }
    }

    /**
     * Records a read, if this reader's reads are audited.
     *
     * @param location     the record
     * @param outcome      what the reader got of it
     * @param restrictions the restrictions that held some of it back
     */
    private void audit(RecordLocation location, String outcome,
            List<String> restrictions)
    {
        if (audit != null)
        {
            audit.recorded(new ReadAudit.RecordRead(Instant.now(), reader,
                    purpose, location.itemId(), location.seq(),
                    location.recordId(), location.storage().namespace(),
                    location.storage().table(), outcome, restrictions));
        }
    }

    /**
     * What a reader gets for a record held back whole: the notice, or for
     * {@link Notice#NONE} no sign that it is there.
     *
     * @return the exception
     */
    private RuntimeException withheld()
    {
        return notice == Notice.PHIPA ? new RecordRestrictedException()
                : new RecordNotFoundException();
    }

    /**
     * Closes a stream, ignoring a failure.
     *
     * @param stream the stream
     */
    private static void quietly(InputStream stream)
    {
        try
        {
            stream.close();
        }
        catch (IOException ignored)
        {
            // Nothing was read from it.
        }
    }

    /**
     * Reads the whole record a message announces into memory.
     *
     * @param message  the message announcing the record
     * @param maxBytes the largest record to read
     * @return the record's plaintext
     * @throws IllegalArgumentException if the record is larger than
     *                                  {@code maxBytes}
     * @throws UncheckedIOException     if the record can't be read
     * @see #readRecord(RecordLocation, int)
     */
    public byte[] readRecord(RecordInStorage message, int maxBytes)
    {
        return readRecord(message.location(), maxBytes);
    }

    /**
     * Reads a whole record into memory.
     *
     * @param location where the record is
     * @param maxBytes the largest record to read
     * @return the record's plaintext, as the lockbox lets this reader have
     *         it
     * @throws IllegalArgumentException if the record is larger than
     *                                  {@code maxBytes}
     * @throws UncheckedIOException     if the record can't be read
     * @see #open(RecordLocation, int)
     */
    public byte[] readRecord(RecordLocation location, int maxBytes)
    {
        return open(location, maxBytes).content();
    }

    /**
     * Finds the table a message refers to, loading it the first time.
     *
     * @param ref where the message says its record is stored
     * @return the table, refreshed if it hasn't seen the message's snapshot
     * @throws IllegalArgumentException if the message names a catalog other
     *                                  than the expected one
     * @throws IllegalStateException    if the reader is unrestricted and
     *                                  the table has a register
     */
    private Table table(StorageRef ref)
    {
        if (expectedCatalogName != null
                && !expectedCatalogName.equals(ref.catalog()))
        {
            throw new IllegalArgumentException(
                    "Message refers to a different catalog");
        }
        TableIdentifier id = TableIdentifier.of(ref.namespace(), ref.table());
        Table table = tables.computeIfAbsent(id, catalog::loadTable);
        long snapshotId = ref.snapshotId();
        if (table.snapshot(snapshotId) == null && !expired(snapshotId))
        {
            // The message can arrive before our cached metadata has seen the
            // commit. If even the refreshed metadata hasn't it, it was
            // committed before the message was sent, so it has expired.
            table.refresh();
            if (table.snapshot(snapshotId) == null)
            {
                synchronized (expired)
                {
                    expired.put(snapshotId, Boolean.TRUE);
                }
            }
        }
        if (unrestricted
                && table.properties().containsKey(RESTRICTIONS_REGISTER))
        {
            throw new IllegalStateException("restrictions-register: "
                    + id + " is kept under a restrictions register; build"
                    + " the reader with restrictions(...), not"
                    + " unrestricted() (LOCKBOX.md §6.4)");
        }
        return table;
    }

    /**
     * Whether a snapshot was found expired before.
     *
     * @param snapshotId the snapshot
     * @return whether it was
     */
    private boolean expired(long snapshotId)
    {
        synchronized (expired)
        {
            return expired.get(snapshotId) != null;
        }
    }

    /** Forgets the unwrapped keys and the loaded tables. */
    @Override
    public void close()
    {
        keys.clear();
        tables.clear();
    }

    /**
     * What a record shows of what the lockbox held back (LOCKBOX.md L6,
     * §6.5).
     */
    public enum Notice
    {

        /**
         * Marked incomplete: a record with resources left out carries
         * {@code REDACTED} in its Bundle's {@code meta.security}, and one
         * held back whole raises {@link RecordRestrictedException}; never
         * what was left out or why (PHIPA ss. 20(3), 38(2), 50(2)).
         */
        PHIPA,

        /**
         * No sign: nothing is marked, and a record held back whole is
         * reported as not found (EHDS Art. 8).
         */
        NONE
    }

    /**
     * A record as the lockbox let a reader have it.
     *
     * @param content the record
     * @param partial whether resources were left out of it
     * @param part2   whether it is a Part 2 record a consent opened: it
     *                carries the policy {@code 42CFRPart2} and the refrain
     *                {@code NORDSCLCD}, and the reader's system attaches
     *                the statement 42 CFR 2.32 requires
     */
    public record Opened(byte[] content, boolean partial, boolean part2)
    {
    }

    /**
     * A record opened: as stored, to stream, or as filtered, in memory.
     *
     * @param stream the stream; null if filtered
     * @param opened the filtered record; null if streamed
     */
    private record Access(InputStream stream, Opened opened)
    {
    }

    /** Collects a reader's keys, catalog and settings. */
    public static final class Builder
    {

        /** The private keys messages are encrypted to, by key id. */
        private final Map<String, PrivateKey> recipients = new HashMap<>();

        /** The connector signing keys to trust, by key id. */
        private final Map<String, ECPublicKey> signers = new HashMap<>();

        /** The IDs of pod statements no longer trusted. */
        private final Set<String> revoked = new HashSet<>();

        /** The catalog the records' tables are in. */
        private Catalog catalog;

        /** The only catalog name messages may refer to; null for any. */
        private String expectedCatalogName;

        /** Unwraps batch data keys. */
        private KeyProvider keyProvider;

        /** How many unwrapped batch keys are kept in memory. */
        private int keyCacheSize = 256;

        /** How many message IDs {@link QueueReader#decodeNew} remembers. */
        private int repeatMemory = 100_000;

        /** Where reads are recorded. */
        private ReadAudit audit = LOG_AUDIT;

        /** Who reads. */
        private String reader = UNNAMED;

        /** Why; null if not given. */
        private String purpose;

        /** Whether this is a stage reading its own input, unaudited. */
        private boolean withinStage;

        /** Whether it is an operator tool that asks the lockbox itself. */
        private boolean operatorView;

        /**
         * Whether the lockbox's register applies: null until said, false
         * for an unrestricted reader.
         */
        private Boolean restricted;

        /** The restrictions register; null for none. */
        private DataSource register;

        /** The schema that holds it. */
        private String schema;

        /** The reader's own identifiers, each {@code system|value}. */
        private final Set<String> identifiers = new TreeSet<>();

        /** What a record shows of what was held back. */
        private Notice notice = Notice.PHIPA;

        /** Whether the reader said its notice (LOCKBOX.md §6.8). */
        private boolean noticeSet;

        /** Whether Part 2 records are closed. */
        private boolean part2Handling;

        /** Whether the pipeline's intake is declared Part 2. */
        private boolean part2Intake;

        /** The digests of the prefix facilities declared Part 2. */
        private final Set<String> part2Facilities = new TreeSet<>();

        /**
         * Creates a builder with no keys and the default cache size.
         * {@link QueueReader#builder()} does the same.
         */
        public Builder()
        {
        }

        /**
         * Adds a private key messages are encrypted to. Add several during a
         * key rotation.
         *
         * @param kid the key's id
         * @param key the private key
         * @return this builder
         */
        public Builder recipientKey(String kid, PrivateKey key)
        {
            recipients.put(kid, key);
            return this;
        }

        /**
         * Adds a connector signing key to trust. Add several during a key
         * rotation.
         *
         * @param kid the key's id
         * @param key the public key
         * @return this builder
         */
        public Builder trustedSigner(String kid, ECPublicKey key)
        {
            signers.put(kid, key);
            return this;
        }

        /**
         * Stops trusting a pod's signing key, by the ID of the statement
         * that vouched for it (docs/PERFORMANCE.md §3.5): messages it signed
         * are refused. The ID is logged as {@code crypto.pod_statement} when
         * the pod makes the key.
         *
         * @param statementId the statement's ID
         * @return this builder
         */
        public Builder revokedStatement(String statementId)
        {
            revoked.add(statementId);
            return this;
        }

        /**
         * Sets the catalog the records' tables are in. Required.
         *
         * @param catalog the Iceberg catalog
         * @return this builder
         */
        public Builder catalog(Catalog catalog)
        {
            this.catalog = catalog;
            return this;
        }

        /**
         * Rejects messages naming another catalog. Optional.
         *
         * @param name the only catalog name to accept
         * @return this builder
         */
        public Builder expectedCatalogName(String name)
        {
            this.expectedCatalogName = name;
            return this;
        }

        /**
         * Sets what unwraps batch data keys. It needs decrypt rights on the
         * records KEK only. Required.
         *
         * @param provider the key provider
         * @return this builder
         */
        public Builder keyProvider(KeyProvider provider)
        {
            this.keyProvider = provider;
            return this;
        }

        /**
         * Sets how many unwrapped batch keys are kept in memory (default
         * 256).
         *
         * @param size how many
         * @return this builder
         */
        public Builder keyCacheSize(int size)
        {
            this.keyCacheSize = size;
            return this;
        }

        /**
         * Sets how many message IDs {@link QueueReader#decodeNew} remembers
         * to drop repeats by (default 100,000, about 15 MiB): the oldest is
         * forgotten first. Set it above the most messages a stage may send
         * again at once, such as an item's records after a crash.
         *
         * @param size how many; at least 1
         * @return this builder
         * @throws IllegalArgumentException if it is less than 1
         */
        public Builder repeatMemory(int size)
        {
            if (size < 1)
            {
                throw new IllegalArgumentException(
                        "repeatMemory must be at least 1");
            }
            this.repeatMemory = size;
            return this;
        }

        /**
         * Names who reads, for the audit of every record opened (HIPAA.md
         * §4.3): a service account or similar, never a person's details.
         * Records are read as {@value QueueReader#UNNAMED} without it.
         *
         * @param name letters, digits and {@code . _ @ + : / -}, up to 128
         * @return this builder
         * @throws IllegalArgumentException if the name has anything else
         */
        public Builder auditAs(String name)
        {
            if (name == null || !READER_NAME.matcher(name).matches())
            {
                throw new IllegalArgumentException("The reader's name must"
                        + " be letters, digits and . _ @ + : / - (up to"
                        + " 128)");
            }
            this.reader = name;
            return this;
        }

        /**
         * Says why the records are read, for the audit: a purpose of use
         * code, such as HL7's {@code TREAT}, {@code HPAYMT}, {@code HOPERAT}
         * or {@code PUBHLTH}. Reads for other than treatment, payment and
         * operations may need accounting to the individual
         * (45 CFR 164.528), so readers for those purposes should say so.
         *
         * @param code letters, digits and {@code . _ -}, up to 64
         * @return this builder
         * @throws IllegalArgumentException if the code has anything else
         */
        public Builder purpose(String code)
        {
            if (code == null || !PURPOSE_CODE.matcher(code).matches())
            {
                throw new IllegalArgumentException("The purpose must be a"
                        + " code: letters, digits and . _ - (up to 64)");
            }
            this.purpose = code;
            return this;
        }

        /**
         * Sends the audit of each record opened to a journal, such as
         * connector-core's {@code TelemetryReadAudit}, in place of the
         * {@code sdh.audit} log.
         *
         * @param journal where reads are recorded
         * @return this builder
         */
        public Builder audit(ReadAudit journal)
        {
            this.audit = Objects.requireNonNull(journal, "journal");
            return this;
        }

        /**
         * Marks the reader as a stage's own, reading its input as part of
         * processing it, which the stage's own audit events record: its
         * reads aren't audited again. Not for anything outside the stages.
         *
         * @return this builder
         */
        public Builder withinStage()
        {
            this.withinStage = true;
            return this;
        }

        /**
         * Applies the lockbox through its register (LOCKBOX.md §6.1): the
         * reader's login must hold the pipeline's
         * {@code restrictions_reader_<p>} role, and the reader must say
         * its {@link #purpose}. Required, or {@link #unrestricted}, for any
         * reader outside the stages.
         *
         * @param register the register's database, as the reader's login
         * @param schema   the transform stage's schema, which holds it
         * @return this builder
         * @throws IllegalStateException if {@link #unrestricted} was said
         */
        public Builder restrictions(DataSource register, String schema)
        {
            if (Boolean.FALSE.equals(restricted))
            {
                throw new IllegalStateException(
                        "The reader was said to be unrestricted");
            }
            this.register = Objects.requireNonNull(register, "register");
            this.schema = schema;
            this.restricted = true;
            return this;
        }

        /**
         * Says the register doesn't apply: for a pipeline where no one's
         * restriction or consent is kept. Closed records (Part 2 once
         * {@link #part2} is on, and those blocked at their source) are
         * still held back, since nothing can open them. Its first read of
         * a table that has a register is refused
         * ({@link QueueReader#RESTRICTIONS_REGISTER}).
         *
         * @return this builder
         * @throws IllegalStateException if {@link #restrictions} was given
         */
        public Builder unrestricted()
        {
            if (Boolean.TRUE.equals(restricted))
            {
                throw new IllegalStateException(
                        "The reader was given the register");
            }
            this.restricted = false;
            return this;
        }

        /**
         * Marks the reader as one of the product's own operator tools,
         * which asks the lockbox itself before it shows a record, or shows
         * none (LOCKBOX.md §6.4): as {@link #unrestricted}, but it may read
         * a table that has a register, and a record its source blocked
         * isn't held back from it. Never for an application that reads
         * records for its own use.
         *
         * @return this builder
         * @throws IllegalStateException if {@link #restrictions} was given
         */
        public Builder operatorView()
        {
            unrestricted();
            this.operatorView = true;
            return this;
        }

        /**
         * Adds an identifier of the reader's own, as a Consent names a
         * recipient: its registered {@code Device}, or its organization.
         * A reader with none is held to every restriction that names any
         * recipient, and opened by no consent that does.
         *
         * @param system the identifier's system
         * @param value  its value
         * @return this builder
         * @throws IllegalArgumentException if either is blank, or the
         *                                  system holds {@code |}
         */
        public Builder identifier(String system, String value)
        {
            if (system == null || system.isBlank() || system.contains("|")
                    || value == null || value.isBlank())
            {
                throw new IllegalArgumentException("An identifier needs a"
                        + " system, without |, and a value");
            }
            identifiers.add(system + "|" + value);
            return this;
        }

        /**
         * Sets what a record shows of what the lockbox held back (default
         * {@link Notice#PHIPA}).
         *
         * @param notice the notice
         * @return this builder
         */
        public Builder notice(Notice notice)
        {
            this.notice = Objects.requireNonNull(notice, "notice");
            this.noticeSet = true;
            return this;
        }

        /**
         * Closes Part 2 records (LOCKBOX.md L9): off by default, and on
         * only once counsel has confirmed the pipeline's role (LOCKBOX.md
         * §8). A record is Part 2 if its row names {@code 42CFRPart2},
         * or by {@link #part2Sources}.
         *
         * @param handling whether Part 2 records are closed
         * @return this builder
         */
        public Builder part2(boolean handling)
        {
            this.part2Handling = handling;
            return this;
        }

        /**
         * Says what the reader's copy of {@code sdh.labels} declares Part
         * 2 (LOCKBOX.md §6.4a), so records in gold from before a
         * declaration are told too: connector-core's
         * {@code LabelSettings.part2Sources} gives both.
         *
         * @param intake     whether the pipeline's intake is declared Part 2
         * @param facilities the digests of the prefix facilities declared
         *                   Part 2, as the rows' {@code facility} holds them
         * @return this builder
         */
        public Builder part2Sources(boolean intake,
                Collection<String> facilities)
        {
            this.part2Intake = intake;
            this.part2Facilities.clear();
            this.part2Facilities.addAll(facilities);
            return this;
        }

        /**
         * Builds the reader. Without a recipient key or trusted signer it
         * only reads records, for a stage whose own worker opens the
         * messages; {@link QueueReader#decode} then refuses.
         *
         * @return the reader
         * @throws NullPointerException     if the catalog or key provider
         *                                  is missing
         * @throws IllegalArgumentException if only one of a recipient key
         *                                  and a trusted signer is given,
         *                                  or the register's schema isn't
         *                                  a plain name
         * @throws IllegalStateException    if a reader outside the stages
         *                                  says neither
         *                                  {@link #restrictions} nor
         *                                  {@link #unrestricted}, or gives
         *                                  the register and no purpose, or
         *                                  doesn't fit the pipeline's
         *                                  lockbox policy (its notice,
         *                                  Part 2; LOCKBOX.md §6.8)
         * @throws RestrictionsUnavailableException if the register can't be
         *                                  read to check the policy
         */
        public QueueReader build()
        {
            return new QueueReader(this);
        }
    }
}
