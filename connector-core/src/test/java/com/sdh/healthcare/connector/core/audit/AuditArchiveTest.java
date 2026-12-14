/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.core.LocalFileIO;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.telemetry.AuditJournal;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests the audit journal's archive outside the database (revision (jc)):
 * the archiver copies every entry, verify finds what was changed or
 * deleted in either place, and a prune waits for the copies.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AuditArchiveTest
{

    /** The stage key's ID. */
    private static final String KID = "stage-2026";

    /** How long before an open chain or an uncopied entry is a warning. */
    private static final Duration STALE = Duration.ofMinutes(10);

    /** The test database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** Where the archive is. */
    @TempDir
    private Path store;

    /** The journal's tables, in a schema of the test's own. */
    private AuditTables tables;

    /** The stage key, which seals the chains. */
    private KeyPair stageKey;

    /** The archive. */
    private AuditArchive archive;

    /** Creates the test. */
    AuditArchiveTest()
    {
    }

    /**
     * A schema, a key and an archive of the test's own.
     *
     * @throws Exception if the key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        tables = new AuditTables("audit_"
                + UUID.randomUUID().toString().replace("-", "")
                        .substring(0, 12));
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        stageKey = generator.generateKeyPair();
        archive = new AuditArchive(new LocalFileIO(),
                store.resolve("audit").toString(), tables.archiveScope());
    }

    /**
     * Every entry is copied, in segments, and the journal verifies against
     * its copy.
     *
     * @throws Exception if the journal can't be read
     */
    @Test
    void copiesEveryEntryAndVerifiesAgainstTheCopy() throws Exception
    {
        UUID chain = journal(250);

        assertThat(archiveAll()).isEqualTo(250);
        assertThat(archiver().pass().entries()).isZero();

        AuditTrail.Verification found = verify(Instant.now());
        assertThat(found.intact()).isTrue();
        assertThat(found.chains()).singleElement().satisfies(report ->
        {
            assertThat(report.chainId()).isEqualTo(chain);
            assertThat(report.problems()).isEmpty();
        });
        try (Stream<Path> files = Files.walk(store))
        {
            assertThat(files.filter(file -> file.toString()
                    .endsWith(".jsonl.gz"))).hasSize(3);
        }
    }

    /**
     * An entry rewritten in the journal after it was copied differs from
     * its copy.
     *
     * @throws Exception if the journal can't be read
     */
    @Test
    void findsAnEntryRewrittenAfterItWasCopied() throws Exception
    {
        journal(20);
        archiveAll();
        sql("UPDATE " + tables.events() + " SET hash = decode(repeat('ab',"
                + " 32), 'hex') WHERE seq = 7");

        assertThat(verify(Instant.now()).chains().getFirst().problems())
                .contains(new AuditTrail.Problem(
                        AuditTrail.Kind.ARCHIVE_MISMATCH, 7, 1));
    }

    /**
     * A chain deleted whole from the journal, which its own checks can't
     * see, is found by its copy.
     *
     * @throws Exception if the journal can't be read
     */
    @Test
    void findsAChainDeletedWhole() throws Exception
    {
        UUID chain = journal(20);
        archiveAll();
        for (String table : List.of(tables.events(), tables.seals(),
                tables.chains(), tables.archived()))
        {
            sql("DELETE FROM " + table);
        }

        AuditTrail.Verification found = verify(Instant.now());

        assertThat(found.intact()).isFalse();
        assertThat(found.chains()).singleElement().satisfies(report ->
        {
            assertThat(report.chainId()).isEqualTo(chain);
            assertThat(report.source()).isEqualTo("test/one");
            assertThat(report.entries()).isEqualTo(20);
            assertThat(report.problems()).containsExactly(
                    new AuditTrail.Problem(AuditTrail.Kind.CHAIN_DELETED, 1,
                            20));
        });
    }

    /**
     * Entries deleted from the archive, though noted as copied, are found.
     *
     * @throws Exception if the journal or store can't be read
     */
    @Test
    void findsCopiesDeletedFromTheArchive() throws Exception
    {
        journal(20);
        archiveAll();
        deleteSegments();

        assertThat(verify(Instant.now()).chains().getFirst().problems())
                .contains(new AuditTrail.Problem(
                        AuditTrail.Kind.ARCHIVE_MISSING, 1, 20));
    }

    /**
     * Entries the archiver hasn't copied are a warning once they are older
     * than the span allows.
     *
     * @throws Exception if the journal can't be read
     */
    @Test
    void warnsOfEntriesNotYetCopied() throws Exception
    {
        journal(5);

        AuditTrail.Verification later = verify(Instant.now()
                .plus(Duration.ofHours(1)));

        assertThat(later.intact()).isTrue();
        assertThat(later.chains().getFirst().problems()).contains(
                new AuditTrail.Problem(AuditTrail.Kind.UNARCHIVED_TAIL, 1,
                        5));
        assertThat(verify(Instant.now()).chains().getFirst().problems())
                .isEmpty();
    }

    /**
     * A prune waits until what it removes is copied, and is noted, so its
     * chains aren't taken for deleted ones.
     *
     * @throws Exception if the journal can't be read
     */
    @Test
    void prunesOnlyWhatIsCopiedAndNotesIt() throws Exception
    {
        journal(10);
        Instant before = Instant.now().plusSeconds(1);

        assertThatThrownBy(() -> trail().prune(before, archive,
                Instant.now())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("aren't wholly in the audit archive");

        archiveAll();
        AuditTrail.Pruned pruned = trail().prune(before, archive,
                Instant.now());

        assertThat(pruned.chains()).isEqualTo(1);
        assertThat(archive.prunedBefore()).contains(Instant.ofEpochMilli(
                before.toEpochMilli()));
        AuditTrail.Verification found = verify(Instant.now());
        assertThat(found.intact()).isTrue();
        assertThat(found.chains()).isEmpty();
    }

    /**
     * Copies until nothing is left.
     *
     * @return how many entries were copied
     * @throws SQLException if the journal can't be read
     */
    private long archiveAll() throws SQLException
    {
        AuditArchiver archiver = archiver();
        long copied = 0;
        while (true)
        {
            long pass = archiver.pass().entries();
            if (pass == 0)
            {
                return copied;
            }
            copied += pass;
        }
    }

    /**
     * An archiver of 100 entries a segment.
     *
     * @return it
     */
    private AuditArchiver archiver()
    {
        return new AuditArchiver(dataSource, tables, archive, 100,
                Clock.systemUTC());
    }

    /**
     * Writes a closed, sealed chain of numbered events.
     *
     * @param events how many
     * @return its ID
     * @throws Exception if the key can't sign
     */
    private UUID journal(int events) throws Exception
    {
        AuditSeal sealer = new AuditSeal(new ECDSASigner(
                (ECPrivateKey) stageKey.getPrivate()), KID);
        try (JdbcAuditJournal journal = new JdbcAuditJournal(dataSource,
                tables, "test/one", "pod-1", sealer,
                new JdbcAuditJournal.Settings(100, 7, Duration.ofHours(1),
                        Duration.ofSeconds(10), Duration.ofSeconds(30),
                        Duration.ZERO), Clock.systemUTC()).start())
        {
            for (int number = 0; number < events; number++)
            {
                TreeMap<String, String> attributes = new TreeMap<>();
                attributes.put("sdh.seq", Integer.toString(number));
                journal.append(new AuditJournal.Event(Instant.now(),
                        "sdh.audit.test", "INFO", attributes));
            }
            return journal.chainId();
        }
    }

    /**
     * Verifies everything against the archive.
     *
     * @param now the time to verify as of
     * @return what was found
     * @throws SQLException if the journal can't be read
     */
    private AuditTrail.Verification verify(Instant now) throws SQLException
    {
        return trail().verify(null, null, List.of(new AuditTrail.SealKey(KID,
                (ECPublicKey) stageKey.getPublic())), now, STALE, archive);
    }

    /**
     * The journal's reader.
     *
     * @return it
     */
    private AuditTrail trail()
    {
        return new AuditTrail(dataSource, tables, Duration.ofSeconds(10));
    }

    /**
     * Deletes every segment from the archive's store.
     *
     * @throws IOException if they can't be
     */
    private void deleteSegments() throws IOException
    {
        try (Stream<Path> files = Files.walk(store))
        {
            for (Path file : files.filter(each -> each.toString()
                    .endsWith(".jsonl.gz")).toList())
            {
                Files.delete(file);
            }
        }
    }

    /**
     * Runs a statement.
     *
     * @param text the SQL
     * @throws SQLException if it fails
     */
    private void sql(String text) throws SQLException
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute(text);
        }
    }
}
