/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AccessLogCommand}: it asks for a patient, refuses what
 * it can't do, needs PHI export, seals what it finds to the caller's key
 * and audits counts only. What the log holds is {@code AccessLogViewTest}'s.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccessLogCommandTest
{

    /** The caller's key pair. */
    private KeyPair caller;

    /** Whether the context refuses, as a stage other than transform. */
    private boolean refuses;

    /** Whether archives were asked of the context. */
    private final List<Boolean> archives = new ArrayList<>();

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccessLogCommandTest()
    {
    }

    /**
     * Makes the caller's key.
     *
     * @throws Exception if it can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        caller = generator.generateKeyPair();
    }

    /** It is a sealed export, needing PHI export. */
    @Test
    void needsPhiExportAndSeals()
    {
        AccessLogCommand<Context> command = new AccessLogCommand<>();

        assertThat(command.permission()).isEqualTo(Permission.PHI_EXPORT);
        assertThat(command.kind()).isEqualTo(Operation.Kind.SEALED);
        assertThat(command.name()).isEqualTo("access-log");
    }

    /**
     * A patient's log with nothing found is one sealed, empty, last part;
     * the output and the audit give counts and the key's fingerprint only.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void sealsWhatItFindsAndAuditsCounts() throws Exception
    {
        AuditRecord audit = new AuditRecord("ops");

        String out = run(audit, "urn:mrn|998991\n", "--patient");

        assertThat(out).contains("records found 0, events 0")
                .doesNotContain("998991");
        List<String> parts = parts(out);
        assertThat(parts).singleElement().satisfies(part ->
        {
            JWEObject jwe = JWEObject.parse(part);
            jwe.decrypt(new ECDHDecrypter((ECPrivateKey) caller.getPrivate()));
            assertThat(jwe.getHeader().getCustomParam("sdh_last"))
                    .isEqualTo(true);
            assertThat(jwe.getPayload().toString()).isEmpty();
        });
        assertThat(audit.fields().toStrings())
                .containsKey(Attr.RECIPIENT_KEY.key())
                .containsEntry(Attr.COUNT.key(), "0")
                .containsEntry(Attr.OUTCOME.key(), "patient");
        assertThat(audit.fields().toStrings().toString())
                .doesNotContain("998991");
        assertThat(archives).containsExactly(false);
    }

    /**
     * Without {@code --patient}, without identifiers, with a span the
     * wrong way round, or with the archive and no span of at most 31 days,
     * it refuses; at a stage that doesn't give the log, too.
     */
    @Test
    void refusesWhatItCantDo()
    {
        assertThatThrownBy(() -> run(new AuditRecord("ops"),
                "urn:mrn|1\n"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("--patient");
        assertThatThrownBy(() -> run(new AuditRecord("ops"), "",
                "--patient"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("identifiers");
        assertThatThrownBy(() -> run(new AuditRecord("ops"), "urn:mrn|1\n",
                "--patient", "--from", "2026-12-02", "--to", "2026-12-01"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run(new AuditRecord("ops"), "urn:mrn|1\n",
                "--patient", "--archive"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("31 days");
        assertThatThrownBy(() -> run(new AuditRecord("ops"), "urn:mrn|1\n",
                "--patient", "--archive", "--from", "2026-10-01", "--to",
                "2026-12-01"))
                .isInstanceOf(AdminArgs.UsageException.class);
        refuses = true;
        assertThatThrownBy(() -> run(new AuditRecord("ops"), "urn:mrn|1\n",
                "--patient"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("transform");
    }

    /**
     * Runs the command, the caller's key and the identifiers on its
     * standard input.
     *
     * @param audit       the audit event
     * @param identifiers what follows the key
     * @param args        its options
     * @return what it printed
     * @throws Exception if it fails
     */
    private String run(AuditRecord audit, String identifiers, String... args)
            throws Exception
    {
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(
                        caller.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        List<String> all = new ArrayList<>(List.of("access-log"));
        all.addAll(List.of(args));
        AccessLogCommand<Context> command = new AccessLogCommand<>();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        command.run(AdminArgs.parse(all, command.flags()).withInput(
                new ByteArrayInputStream((pem + identifiers)
                        .getBytes(UTF_8))), new Context(), audit,
                new PrintStream(out, true, UTF_8));
        return out.toString(UTF_8);
    }

    /**
     * The sealed parts printed.
     *
     * @param out what was printed
     * @return the parts, compact JWE
     */
    private static List<String> parts(String out)
    {
        List<String> parts = new ArrayList<>();
        for (String line : out.split("\n"))
        {
            if (line.startsWith(ExportSealer.LINE_PREFIX))
            {
                parts.add(line.substring(ExportSealer.LINE_PREFIX.length()));
            }
        }
        return parts;
    }

    /** A stage with no registers and no journals. */
    private final class Context implements AccessLogAdmin
    {

        /** Creates the context. */
        Context()
        {
        }

        @Override
        public String stage()
        {
            return "transform";
        }

        @Override
        public List<AccessLogView.Register> accessRegisters()
        {
            if (refuses)
            {
                throw new AdminArgs.UsageException("access-log runs at the"
                        + " transform stage");
            }
            return List.of();
        }

        @Override
        public List<AccessLogView.Journal> accessJournals(boolean archive)
        {
            archives.add(archive);
            return List.of();
        }

        @Override
        public Optional<String> accountable()
        {
            return Optional.empty();
        }
    }
}
