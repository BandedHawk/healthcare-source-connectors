/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.convert;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link DocumentIdentity}: the same document gives the same identity
 * in each form a stage has it in, and a damaged one gives none.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DocumentIdentityTest
{

    /** A sample with a {@code setId}. */
    private static final Path ALICE =
            Path.of("src/test/resources/ccda/alice-newman-uscdi-v3.xml");

    /** A sample with only an {@code id}. */
    private static final Path MYRA =
            Path.of("src/test/resources/ccda/myra-jones-v7.xml");

    /** The pipeline's ID key, for the tests. */
    private static final RecordIds IDS = new RecordIds(new byte[32]);

    /** Creates the tests; JUnit runs each test on a new instance. */
    DocumentIdentityTest()
    {
    }

    /**
     * A C-CDA document's {@code setId} is its identity, the same from its
     * XML and from its JSON, so convert and transform agree.
     *
     * @throws Exception if a sample can't be read or converted
     */
    @Test
    void readsTheSetIdFromTheXmlAndItsJson() throws Exception
    {
        byte[] xml = Files.readAllBytes(ALICE);
        byte[] json = new CcdaConverter().convert(xml.clone(),
                SplitConfig.defaults("ccda"));
        assertThat(DocumentIdentity.identity("ccda", null, xml, null))
                .contains("ccda\u00002.16.840.1.113883.19.5.99999.19"
                        + "\u0000sTT101");
        assertThat(DocumentIdentity.identity("ccda", CcdaConverter.MAPPING,
                json, null)).isEqualTo(DocumentIdentity.identity("ccda", null,
                        xml, null));
        DocumentIdentity identities = new DocumentIdentity(IDS, null);
        assertThat(identities.digest("ccda", null, xml))
                .isEqualTo(identities.digest("ccda", CcdaConverter.MAPPING,
                        json))
                .isNotEqualTo(java.util.Optional.of(IDS.of(xml)));
    }

    /**
     * Without a {@code setId}, the document's {@code id} is its identity,
     * the same from both forms.
     *
     * @throws Exception if a sample can't be read or converted
     */
    @Test
    void fallsBackOnTheDocumentId() throws Exception
    {
        byte[] xml = Files.readAllBytes(MYRA);
        byte[] json = new CcdaConverter().convert(xml.clone(),
                SplitConfig.defaults("ccda"));
        assertThat(DocumentIdentity.identity("ccda", null, xml, null))
                .isPresent()
                .isEqualTo(DocumentIdentity.identity("ccda",
                        CcdaConverter.MAPPING, json, null));
    }

    /**
     * A damaged document, or one of another shape, has no identity, and
     * reading it never fails.
     */
    @Test
    void aDamagedDocumentHasNone()
    {
        byte[] cut = "<ClinicalDocument><setId root=\"1.2"
                .getBytes(UTF_8);
        assertThat(DocumentIdentity.identity("ccda", null, cut, null))
                .isEmpty();
        assertThat(DocumentIdentity.identity("ccda", null,
                "<Other><setId root=\"1.2\"/></Other>".getBytes(UTF_8),
                null)).isEmpty();
        assertThat(DocumentIdentity.identity("ccda", "ccda/2",
                "{\"ClinicalDocument\":{\"setId\":".getBytes(UTF_8), null))
                .isEmpty();
        assertThat(DocumentIdentity.identity("ccda", null,
                "<ClinicalDocument><setId/></ClinicalDocument>"
                        .getBytes(UTF_8), null)).isEmpty();
        assertThat(DocumentIdentity.identity("parquet", "parquet/1",
                "{}".getBytes(UTF_8), null)).isEmpty();
    }

    /**
     * An X12 transaction's identity is its first claim's {@code CLM01}.
     *
     * @throws Exception if it can't be converted
     */
    @Test
    void readsAClaimIdentifier() throws Exception
    {
        String input = FlatConvertersTest.ISA
                + "GS*HC*S*R*20261028*1200*1*X*005010X222A1~\n"
                + "ST*837*0001~\nCLM*PCN-0042*150***11:B:1~\n"
                + "SE*3*0001~\nGE*1*1~\nIEA*1*000000001~\n";
        byte[] json = new X12Converter().convert(input.getBytes(UTF_8),
                SplitConfig.defaults("x12"));
        assertThat(DocumentIdentity.identity("x12", X12Converter.MAPPING,
                json, null)).contains("x12\u0000PCN-0042");
    }

    /**
     * A FHIR Bundle's identity is its identifier; another resource has
     * none.
     */
    @Test
    void readsABundleIdentifier()
    {
        byte[] bundle = ("{\"resourceType\":\"Bundle\",\"type\":\"document\","
                + "\"entry\":[{\"resource\":{\"identifier\":{\"value\":\"x\"}"
                + "}}],\"identifier\":{\"system\":\"urn:ietf:rfc:3986\","
                + "\"value\":\"urn:uuid:1\"}}").getBytes(UTF_8);
        assertThat(DocumentIdentity.identity("fhir", null, bundle, null))
                .contains("fhir\u0000urn:ietf:rfc:3986\u0000urn:uuid:1");
        assertThat(DocumentIdentity.identity("fhir", null,
                "{\"resourceType\":\"Patient\",\"identifier\":{\"value\":\"1\"}}"
                        .getBytes(UTF_8), null)).isEmpty();
        // Its parts, for the producer's failure report, without the format.
        assertThat(DocumentIdentity.parts("fhir", null, bundle, null))
                .contains(List.of("urn:ietf:rfc:3986", "urn:uuid:1"));
        assertThat(DocumentIdentity.parts("fhir", null, new byte[0], null))
                .isEmpty();
    }

    /**
     * A CSV row's identity is its key column's field, only when the stage
     * names one.
     *
     * @throws Exception if it can't be converted
     */
    @Test
    void readsACsvKeyColumnWhenNamed() throws Exception
    {
        byte[] json = new CsvConverter().convert(
                "A-17,\"Smith, J\",1970-01-01".getBytes(UTF_8),
                SplitConfig.defaults("csv"));
        assertThat(DocumentIdentity.identity("csv", CsvConverter.MAPPING,
                json, 0)).contains("csv\u0000A-17");
        assertThat(DocumentIdentity.identity("csv", CsvConverter.MAPPING,
                json, null)).isEmpty();
        assertThat(DocumentIdentity.identity("csv", CsvConverter.MAPPING,
                json, 9)).isEmpty();
        byte[] copy = Arrays.copyOf(json, json.length);
        assertThat(new DocumentIdentity(IDS, 0).digest("csv",
                CsvConverter.MAPPING, copy)).isPresent();
    }
}
