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
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link PatientsCommand}: it finds the patients FHIR records
 * name, or the records naming given patients, and shows only counts, with
 * everything found sealed to the operator's key.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PatientsCommandTest
{

    /** A bundle naming one patient by two identifiers. */
    private static final String ALICE = """
            {"resourceType":"Bundle","entry":[
             {"resource":{"resourceType":"Patient","identifier":[
              {"system":"urn:oid:2.16.840.1.113883.19.5","value":"998991"},
              {"system":"http://hl7.org/fhir/sid/us-ssn","value":"111-00-2330"}
             ]}},
             {"resource":{"resourceType":"Condition","subject":
              {"reference":"Patient/1"}}}]}""";

    /** A resource with a contained patient. */
    private static final String BOB = """
            {"resourceType":"Encounter","contained":[
             {"resourceType":"Patient","identifier":[
              {"system":"urn:oid:2.16.840.1.113883.19.5","value":"12345"}]}]}
            """;

    /** The operator's key pair. */
    private KeyPair operator;

    /** The records the stage holds. */
    private final List<Stored> stored = new ArrayList<>();

    /** How many records were read. */
    private int reads;

    /** The stage's patient index; null for none. */
    private PatientAdmin.Index index;

    /** The span the index was last asked for, from and to. */
    private final List<Instant> asked = new ArrayList<>();

    /** Creates the tests; JUnit runs each test on a new instance. */
    PatientsCommandTest()
    {
    }

    /**
     * A stored record and its content.
     *
     * @param record  the record
     * @param content its content
     */
    private record Stored(PatientAdmin.StoredRecord record, String content)
    {
    }

    /**
     * Makes the operator's key and the stage's records: two FHIR, one
     * not.
     *
     * @throws Exception if the key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        operator = generator.generateKeyPair();
        UUID item = UUID.randomUUID();
        stored.add(new Stored(new PatientAdmin.StoredRecord(item, 0, "r0",
                PatientsCommand.FHIR_JSON), ALICE));
        stored.add(new Stored(new PatientAdmin.StoredRecord(item, 1, "r1",
                PatientsCommand.FHIR_JSON + ";fhirVersion=4.0"), BOB));
        stored.add(new Stored(new PatientAdmin.StoredRecord(item, 2, "r2",
                "application/json"), "{}"));
    }

    /**
     * Listing names every FHIR record with its patients' identifiers,
     * sealed; the clear output and the audit show counts only.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void listsEveryRecordsPatientsSealed() throws Exception
    {
        AuditRecord audit = new AuditRecord("alice");
        String out = run(audit, "", "--item-id",
                stored.getFirst().record().itemId().toString());

        assertThat(out).doesNotContain("998991").doesNotContain("12345")
                .contains("records read 2, not FHIR 1, with patients 2,"
                        + " listed 2, in 1 sealed parts");
        String found = unseal(out);
        assertThat(found).contains("\"record\":\"r0\"")
                .contains("{\"system\":\"urn:oid:2.16.840.1.113883.19.5\","
                        + "\"value\":\"998991\"}")
                .contains("\"record\":\"r1\"").contains("\"value\":\"12345\"")
                .doesNotContain("r2");
        assertThat(reads).isEqualTo(2);
        assertThat(audit.fields().toStrings())
                .containsEntry("sdh.outcome", "list")
                .containsEntry("sdh.count", "2")
                .containsKey("sdh.recipient_key")
                .doesNotContainValue("998991");
    }

    /**
     * Finding lists only the records naming an identifier given, by system
     * and value or by value alone.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findsOnlyTheRecordsNamingAPatient() throws Exception
    {
        String bySystem = unseal(run(new AuditRecord("alice"),
                "urn:oid:2.16.840.1.113883.19.5|12345\n", "--from",
                "2026-11-01", "--to", "2026-11-02"));
        String byValue = unseal(run(new AuditRecord("alice"),
                "# comment\n111-00-2330\n", "--from", "2026-11-01", "--to",
                "2026-11-02"));
        String none = unseal(run(new AuditRecord("alice"),
                "other|12345\n", "--from", "2026-11-01", "--to",
                "2026-11-02"));

        assertThat(bySystem).contains("\"record\":\"r1\"")
                .doesNotContain("\"record\":\"r0\"");
        assertThat(byValue).contains("\"record\":\"r0\"")
                .doesNotContain("\"record\":\"r1\"");
        assertThat(none).isEmpty();
    }

    /**
     * Without a key, or with both selections, or too long a span, nothing
     * runs.
     */
    @Test
    void refusesWhatItCantSeal()
    {
        assertThatThrownBy(() -> run(new AuditRecord("alice"), null,
                "--item-id", UUID.randomUUID().toString()))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run(new AuditRecord("alice"), "",
                "--from", "2026-01-01", "--to", "2026-03-01"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("31 days");
        assertThatThrownBy(() -> run(new AuditRecord("alice"), "",
                "--item-id", UUID.randomUUID().toString(), "--from",
                "2026-01-01", "--to", "2026-01-02"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThat(reads).isZero();
    }

    /**
     * With an index, a patient's records are found through it over any
     * span, or all time, and each is still read to check it names the
     * patient; the output says from when the index holds every record.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findsThroughTheIndexOverAnySpan() throws Exception
    {
        index = new FakeIndex(stored.subList(0, 2));
        AuditRecord audit = new AuditRecord("alice");
        String out = run(audit, "111-00-2330\n");
        String found = unseal(out);
        String years = unseal(run(new AuditRecord("alice"),
                "111-00-2330\n", "--from", "2020-01-01", "--to",
                "2026-11-30"));

        // The index pointed at r1 too, which doesn't name the patient.
        assertThat(found).contains("\"record\":\"r0\"")
                .doesNotContain("\"record\":\"r1\"");
        assertThat(years).isEqualTo(found);
        assertThat(out).contains("records read 2, not FHIR 0, with"
                + " patients 2, listed 1")
                .contains("holds every record from 2026-11-01T00:00:00Z")
                .doesNotContain("111-00-2330");
        assertThat(asked).containsExactly(null, null,
                Instant.parse("2020-01-01T00:00:00Z"),
                Instant.parse("2026-11-30T00:00:00Z"));
        assertThat(audit.fields().toStrings())
                .containsEntry("sdh.outcome", "find-indexed")
                .doesNotContainValue("111-00-2330");
    }

    /**
     * Listing every record's patients reads every record, so its span is
     * at most 31 days even where there is an index; so is a lookup where
     * there is none.
     */
    @Test
    void listingAndLookingWithoutAnIndexStayWithinAMonth()
    {
        index = new FakeIndex(stored);
        assertThatThrownBy(() -> run(new AuditRecord("alice"), "",
                "--from", "2026-01-01", "--to", "2026-03-01"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("31 days");
        index = null;
        assertThatThrownBy(() -> run(new AuditRecord("alice"),
                "111-00-2330\n", "--from", "2026-01-01", "--to",
                "2026-03-01"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("31 days");
        assertThatThrownBy(() -> run(new AuditRecord("alice"),
                "111-00-2330\n"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("--from");
        assertThat(asked).isEmpty();
        assertThat(reads).isZero();
    }

    /**
     * {@code patients-index} indexes the span asked and shows counts only;
     * a stage without an index refuses it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void indexesASpanShowingCountsOnly() throws Exception
    {
        index = new FakeIndex(stored);
        PatientsIndexCommand<Context> command = new PatientsIndexCommand<>();
        AuditRecord audit = new AuditRecord("dana");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        command.run(AdminArgs.parse(List.of("patients-index", "--from",
                "2026-10-01", "--to", "2026-11-01"), command.flags()),
                new Context(new byte[0]), audit,
                new PrintStream(out, true, UTF_8));

        assertThat(out.toString(UTF_8)).isEqualTo("records read 2, not"
                + " FHIR 1, with patients 2; the index holds every record"
                + " from 2026-10-01T00:00:00Z\n");
        assertThat(asked).containsExactly(
                Instant.parse("2026-10-01T00:00:00Z"),
                Instant.parse("2026-11-01T00:00:00Z"));
        assertThat(audit.fields().toStrings())
                .containsEntry("sdh.count", "2");
        assertThat(command.permission()).isEqualTo(Permission.DATA_ADMIN);

        index = null;
        assertThatThrownBy(() -> command.run(AdminArgs.parse(List.of(
                "patients-index", "--from", "2026-10-01", "--to",
                "2026-11-01"), command.flags()), new Context(new byte[0]),
                new AuditRecord("dana"), new PrintStream(
                        new ByteArrayOutputStream(), true, UTF_8)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no patient index");
    }

    /**
     * A record its source blocked is in the person's own list
     * ({@code patients}), but {@code find-items} leaves it unread and
     * unlisted, and counts it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void leavesABlockedRecordOutOfTheFoundItems() throws Exception
    {
        UUID item = stored.getFirst().record().itemId();
        stored.add(new Stored(new PatientAdmin.StoredRecord(item, 3, "r3",
                PatientsCommand.FHIR_JSON, null, true), ALICE));

        assertThat(unseal(run(new AuditRecord("alice"), "", "--item-id",
                item.toString()))).contains("\"record\":\"r3\"");

        AuditRecord audit = new AuditRecord("alice");
        String found = unseal(find(audit, "111-00-2330\n", "--from",
                "2026-11-01", "--to", "2026-11-02"));
        assertThat(found).contains("\"record\":\"r0\"")
                .doesNotContain("\"record\":\"r3\"");
        assertThat(audit.fields().toStrings())
                .containsEntry("sdh.refused_count", "1");
    }

    /**
     * {@code find-items} lists the records naming a patient, or holding a
     * FHIR resource, by item, seq and record only, sealed; the clear
     * output and the audit show counts only.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findsTheItemsOfAPatientOrAResource() throws Exception
    {
        UUID item = UUID.randomUUID();
        stored.add(new Stored(new PatientAdmin.StoredRecord(item, 3, "r3",
                PatientsCommand.FHIR_JSON), """
                {"resourceType":"Bundle","entry":[
                 {"fullUrl":"urn:uuid:5a1e0b9c-0000-4000-8000-000000000001",
                  "resource":{"resourceType":"AllergyIntolerance",
                   "id":"5a1e0b9c-0000-4000-8000-000000000001"}}]}"""));
        AuditRecord audit = new AuditRecord("alice");
        String byPatient = find(audit, "111-00-2330\n", "--from",
                "2026-11-01", "--to", "2026-11-02");
        assertThat(byPatient).contains("records read 3, found 1")
                .doesNotContain("111-00-2330");
        assertThat(unseal(byPatient)).contains("\"record\":\"r0\"",
                "\"kind\":\"found-items\"")
                .doesNotContain("998991", "\"record\":\"r1\"");
        assertThat(audit.fields().toStrings())
                .containsEntry("sdh.outcome", "patient")
                .containsEntry("sdh.rows", "1")
                .doesNotContainValue("111-00-2330");

        String byResource = unseal(find(new AuditRecord("alice"), "",
                "--from", "2026-11-01", "--to", "2026-11-02", "--resource",
                "AllergyIntolerance/5a1e0b9c-0000-4000-8000-000000000001"));
        assertThat(byResource).contains("\"record\":\"r3\"",
                "\"item\":\"" + item + "\"")
                .doesNotContain("\"record\":\"r0\"");
        byte[] patient = "{\"resourceType\":\"Patient\",\"id\":\"p1\"}"
                .getBytes(UTF_8);
        assertThat(FindItemsCommand.holds(patient, "Patient/p1")).isTrue();
        assertThat(FindItemsCommand.holds(patient, "Condition/p1"))
                .isFalse();

        assertThatThrownBy(() -> find(new AuditRecord("alice"), "",
                "--from", "2026-11-01", "--to", "2026-11-02"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("not both");
        assertThatThrownBy(() -> find(new AuditRecord("alice"),
                "111-00-2330\n", "--resource", "Patient/p1", "--from",
                "2026-11-01", "--to", "2026-11-02"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> find(new AuditRecord("alice"), "",
                "--resource", "not a resource"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThat(new FindItemsCommand<Context>().permission())
                .isEqualTo(Permission.DATA_SHAPE);
    }

    /**
     * Runs {@code find-items}.
     *
     * @param audit       the audit event
     * @param identifiers what follows the key on standard input
     * @param args        its options
     * @return what it printed
     * @throws Exception if it fails
     */
    private String find(AuditRecord audit, String identifiers,
            String... args) throws Exception
    {
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        List<String> all = new ArrayList<>(List.of("find-items"));
        all.addAll(List.of(args));
        FindItemsCommand<Context> command = new FindItemsCommand<>();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        command.run(AdminArgs.parse(all, command.flags()),
                new Context((pem + identifiers).getBytes(UTF_8)), audit,
                new PrintStream(out, true, UTF_8));
        return out.toString(UTF_8);
    }

    /**
     * Runs the command.
     *
     * @param audit       the audit event
     * @param identifiers what follows the key on standard input; null for
     *                    no key at all
     * @param args        its options
     * @return what it printed
     * @throws Exception if it fails
     */
    private String run(AuditRecord audit, String identifiers, String... args)
            throws Exception
    {
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        byte[] input = (identifiers == null ? "nothing\n"
                : pem + identifiers).getBytes(UTF_8);
        List<String> all = new ArrayList<>(List.of("patients"));
        all.addAll(List.of(args));
        PatientsCommand<Context> command = new PatientsCommand<>();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        command.run(AdminArgs.parse(all, command.flags()),
                new Context(input), audit, new PrintStream(out, true, UTF_8));
        return out.toString(UTF_8);
    }

    /**
     * Decrypts the sealed parts with the operator's private key.
     *
     * @param out what the command printed
     * @return the parts' lines, in order
     * @throws Exception if a part can't be decrypted
     */
    private String unseal(String out) throws Exception
    {
        StringBuilder found = new StringBuilder();
        for (String line : out.split("\n"))
        {
            if (line.startsWith(ExportSealer.LINE_PREFIX))
            {
                JWEObject jwe = JWEObject.parse(line.substring(
                        ExportSealer.LINE_PREFIX.length()));
                jwe.decrypt(new ECDHDecrypter(
                        (ECPrivateKey) operator.getPrivate()));
                assertThat(jwe.getHeader().getCustomParam("sdh_part"))
                        .isNotNull();
                found.append(jwe.getPayload().toString());
            }
        }
        return found.toString();
    }

    /**
     * An index pointing at some of the records, whatever is looked for:
     * the command must still check each names the patient.
     */
    private final class FakeIndex implements PatientAdmin.Index
    {

        /** The records it points at. */
        private final List<Stored> points;

        /**
         * Creates the index.
         *
         * @param points the records it points at
         */
        FakeIndex(List<Stored> points)
        {
            this.points = List.copyOf(points);
        }

        @Override
        public Instant indexedFrom()
        {
            return Instant.parse("2026-11-01T00:00:00Z");
        }

        @Override
        public void records(List<PatientIdentifiers.Identifier> wanted,
                Instant from, Instant to, PatientAdmin.Visitor visitor)
                throws Exception
        {
            asked.add(from);
            asked.add(to);
            for (Stored each : points)
            {
                visitor.visit(each.record(), () ->
                {
                    reads++;
                    return each.content().getBytes(UTF_8);
                });
            }
        }

        @Override
        public PatientAdmin.Indexed index(Instant from, Instant to)
        {
            asked.add(from);
            asked.add(to);
            return new PatientAdmin.Indexed(2, 1, 2, from);
        }
    }

    /** The stage, holding {@link #stored}. */
    private final class Context implements PatientAdmin
    {

        /** Standard input. */
        private final byte[] input;

        /**
         * Creates the context.
         *
         * @param input standard input
         */
        Context(byte[] input)
        {
            this.input = input;
        }

        @Override
        public String stage()
        {
            return "transform";
        }

        @Override
        public InputStream patientInput()
        {
            return new ByteArrayInputStream(input);
        }

        @Override
        public Optional<PatientAdmin.Index> patientIndex()
        {
            return Optional.ofNullable(index);
        }

        @Override
        public void records(List<UUID> itemIds, Visitor visitor)
                throws Exception
        {
            Set<UUID> items = Set.copyOf(itemIds);
            for (Stored each : stored)
            {
                if (items.contains(each.record().itemId()))
                {
                    visit(each, visitor);
                }
            }
        }

        @Override
        public void records(Instant from, Instant to, Visitor visitor)
                throws Exception
        {
            for (Stored each : stored)
            {
                visit(each, visitor);
            }
        }

        /**
         * Visits one record, counting its reads.
         *
         * @param each    the record
         * @param visitor the visitor
         * @throws Exception if it fails
         */
        private void visit(Stored each, Visitor visitor) throws Exception
        {
            visitor.visit(each.record(), () ->
            {
                reads++;
                return each.content().getBytes(UTF_8);
            });
        }
    }
}
