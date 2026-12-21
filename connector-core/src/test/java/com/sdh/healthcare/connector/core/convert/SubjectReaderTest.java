/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.convert;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link SubjectReader} (ACCESS-LOG.md §5.2, AL1): the subject of
 * each form it reads, and a damaged or absent subject read as unresolved,
 * never a failure.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SubjectReaderTest
{

    /** A C-CDA sample whose patient has an SSN and a guardian. */
    private static final Path ALICE =
            Path.of("src/test/resources/ccda/alice-newman-uscdi-v3.xml");

    /** The pipeline's ID key, for the tests. */
    private static final RecordIds IDS = new RecordIds(new byte[32]);

    /** CSV settings without a header. */
    private static final SplitConfig CSV = SplitConfig.defaults("csv");

    /** A reader with no CSV columns. */
    private static final SubjectReader READER =
            new SubjectReader(IDS, CSV, List.of(), null);

    /** Creates the tests; JUnit runs each test on a new instance. */
    SubjectReaderTest()
    {
    }

    /**
     * A C-CDA document's patient is its {@code recordTarget}'s: the
     * patient role's ids, the first name and the birth time, and none of
     * the ids elsewhere in the header. Its types are the document's code
     * and its sections' codes.
     *
     * @throws Exception if the sample can't be read
     */
    @Test
    void readsTheRecordTargetOfACcdaDocument() throws Exception
    {
        Subject subject = READER.read("ccda", Files.readAllBytes(ALICE));

        assertThat(subject.resolved()).isTrue();
        assertThat(subject.people()).hasSize(1);
        Person alice = subject.people().get(0);
        assertThat(alice.identifiers()).containsExactly(new Identifier(
                "urn:oid:2.16.840.1.113883.4.1", "111223333"));
        assertThat(alice.name()).isEqualTo("Alice Jones Newman");
        assertThat(alice.birthDate()).isEqualTo("19700501");
        assertThat(subject.categories()).first().asString()
                .startsWith("http://loinc.org|");
        assertThat(subject.categories().size()).isGreaterThan(5);
    }

    /**
     * A C-CDA document with no {@code recordTarget} id names a person with
     * no identifier, and is unresolved.
     */
    @Test
    void aCcdaDocumentWithoutAnIdIsUnresolved()
    {
        String xml = "<ClinicalDocument xmlns=\"urn:hl7-org:v3\">"
                + "<code code=\"34133-9\""
                + " codeSystem=\"2.16.840.1.113883.6.1\"/>"
                + "<recordTarget><patientRole><id nullFlavor=\"UNK\"/>"
                + "<patient><name><given>Pat</given></name></patient>"
                + "</patientRole></recordTarget></ClinicalDocument>";

        Subject subject = READER.read("ccda", xml.getBytes(UTF_8));

        assertThat(subject.resolved()).isFalse();
        assertThat(subject.categories())
                .containsExactly("http://loinc.org|34133-9");
        assertThat(READER.keys(subject)).isEmpty();
    }

    /**
     * Every Patient in a FHIR Bundle is a subject, with its identifiers,
     * first name and birth date; the types are the resources it holds.
     */
    @Test
    void readsEveryPatientInAFhirBundle()
    {
        String json = """
                {"resourceType":"Bundle","entry":[
                 {"resource":{"resourceType":"Patient",
                  "identifier":[{"system":"urn:mrn","value":"M1"},
                   {"value":"  "}],
                  "name":[{"given":["Ann","B"],"family":"Lee"}],
                  "birthDate":"1980-02-03"}},
                 {"resource":{"resourceType":"Observation",
                  "contained":[{"resourceType":"Patient",
                   "identifier":[{"system":"urn:mrn","value":"M2"}],
                   "name":[{"text":"Bo Chan"}]}]}}]}
                """;

        Subject subject = READER.read("fhir", json.getBytes(UTF_8));

        assertThat(subject.people()).containsExactlyInAnyOrder(
                new Person(List.of(new Identifier("urn:mrn", "M1")),
                        "Ann B Lee", "1980-02-03"),
                new Person(List.of(new Identifier("urn:mrn", "M2")),
                        "Bo Chan", null));
        assertThat(subject.categories()).containsExactlyInAnyOrder(
                "fhir:Patient", "fhir:Observation");
    }

    /**
     * A CSV row's identifiers are in the columns named, by place or, with
     * a header, by name, each under its system; quotes are read as the
     * converter reads them.
     */
    @Test
    void readsTheNamedColumnsOfACsvRow()
    {
        SubjectReader byPlace = new SubjectReader(IDS, CSV,
                List.of("2=urn:mrn", "0"), "lab-results");
        Subject subject = byPlace.read("csv",
                "H1,\"Lee, Ann\",\"M\"\"1\"\r\n".getBytes(UTF_8));
        assertThat(subject.people()).containsExactly(new Person(List.of(
                new Identifier("urn:mrn", "M\"1"), new Identifier("", "H1")),
                null, null));
        assertThat(subject.categories()).containsExactly("lab-results");

        SubjectReader byName = new SubjectReader(IDS,
                CSV.withOption("csv.header", "true"), List.of("mrn"), null);
        Subject named = byName.read("csv",
                "name,mrn\nAnn,M7\n".getBytes(UTF_8));
        assertThat(named.people().get(0).identifiers())
                .containsExactly(new Identifier("", "M7"));
        assertThat(named.categories()).containsExactly("csv");
    }

    /**
     * A named column needs a header, and a blank one is refused at start.
     */
    @Test
    void refusesColumnsItCantRead()
    {
        assertThatThrownBy(() -> new SubjectReader(IDS, CSV,
                List.of("mrn"), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("csv.header");
        assertThatThrownBy(() -> new SubjectReader(IDS, CSV,
                List.of("=urn:mrn"), null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * An X12 claim's subscriber and patient are its subjects, each with
     * the identifier under its qualifier, name and the date in its
     * {@code DMG}; other parties are not. The type is the transaction set.
     */
    @Test
    void readsTheSubscriberAndPatientOfAnX12Claim()
    {
        String x12 = FlatConvertersTest.ISA
                + "GS*HC*S*R*20261028*1200*1*X*005010X222A1~\n"
                + "ST*837*0001~\n"
                + "NM1*41*2*SUBMITTER*****46*S1~\n"
                + "NM1*IL*1*LEE*ANN****MI*W123~\n"
                + "DMG*D8*19800203*F~\n"
                + "NM1*PR*2*PAYER*****PI*P1~\n"
                + "NM1*QC*1*LEE*BO****MI*W124~\n"
                + "DMG*D8*20100506*M~\n"
                + "CLM*C1*100***11:B:1*Y*A*Y*Y~\n"
                + "SE*9*0001~\nGE*1*1~\nIEA*1*000000001~\n";

        Subject subject = READER.read("x12", x12.getBytes(UTF_8));

        assertThat(subject.people()).containsExactly(
                new Person(List.of(new Identifier(
                        SubjectReader.X12_SYSTEM + "MI", "W123")),
                        "ANN LEE", "19800203"),
                new Person(List.of(new Identifier(
                        SubjectReader.X12_SYSTEM + "MI", "W124")),
                        "BO LEE", "20100506"));
        assertThat(subject.categories()).containsExactly("x12:837");
    }

    /**
     * Each identifier has a key for its system and value and one for its
     * value alone, made with the ID key, so a patient named without a
     * system is still found; the keys are no record ID.
     */
    @Test
    void keysEachIdentifierWithAndWithoutItsSystem()
    {
        Subject subject = new Subject(List.of(new Person(List.of(
                new Identifier("urn:mrn", "M1")), null, null)), List.of());

        Set<String> keys = READER.keys(subject);

        assertThat(keys).containsExactly(
                READER.key(new Identifier("urn:mrn", "M1")),
                READER.key(new Identifier("", "M1")));
        assertThat(keys).doesNotContain(IDS.of("M1".getBytes(UTF_8)));
        assertThat(new SubjectReader(new RecordIds(filled(1)), CSV,
                List.of(), null).keys(subject)).doesNotContainAnyElementsOf(
                        keys);
    }

    /**
     * Damaged records, other shapes and formats with no reader are
     * unresolved, never a failure. A CSV row keeps its type even when no
     * identifier is found in it.
     */
    @Test
    void anythingItCantReadIsUnresolved()
    {
        byte[] garbage = {0, (byte) 0xff, '<', '{', '"'};
        for (String format : List.of("ccda", "fhir", "csv", "x12", "edifact"))
        {
            assertThat(READER.read(format, garbage).resolved()).isFalse();
        }
        assertThat(READER.read("ccda", "<html/>".getBytes(UTF_8)))
                .isEqualTo(Subject.UNRESOLVED);
        assertThat(READER.read("ccda", "<ClinicalDocument><recordTarget>"
                .getBytes(UTF_8)).resolved()).isFalse();
        assertThat(READER.read("fhir", "[1]".getBytes(UTF_8)))
                .isEqualTo(Subject.UNRESOLVED);
        assertThat(READER.read("x12", "ISA*short~".getBytes(UTF_8)))
                .isEqualTo(Subject.UNRESOLVED);
        assertThat(READER.read("csv", "\"open".getBytes(UTF_8)))
                .isEqualTo(Subject.UNRESOLVED);
        assertThat(READER.read("ccda", new byte[0]))
                .isEqualTo(Subject.UNRESOLVED);
        assertThat(READER.read(null, garbage)).isEqualTo(Subject.UNRESOLVED);
    }

    /**
     * A key of 32 bytes, each the value given.
     *
     * @param value the byte
     * @return the key
     */
    private static byte[] filled(int value)
    {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) value);
        return key;
    }
}
