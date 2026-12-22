/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link RecordCoverage}: what of a gold record each part of a
 * restriction's scope covers, a doubt covering for a deny and not for a
 * permit, and exceptions that name no reader taken out (LOCKBOX.md §6.3,
 * LB2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RecordCoverageTest
{

    /** The HIV label, as the register keeps a label. */
    static final String HIV =
            "http://terminology.hl7.org/CodeSystem/v3-ActCode|HIV";

    /** A discharge summary's type, as the register keeps a code. */
    static final String DISCHARGE = "http://loinc.org|18842-5";

    /**
     * A document Bundle: a 2019 discharge summary from one organization,
     * made from a C-CDA, with an observation from 2018, one from 2020
     * labelled HIV, and a condition from 2019. The patient and the
     * organization have no time of their own.
     */
    static final String BUNDLE = """
            {"resourceType":"Bundle","type":"document",
             "identifier":{"system":"urn:ietf:rfc:3986",
                           "value":"urn:uuid:b1"},
             "entry":[
              {"fullUrl":"urn:uuid:comp","resource":{
                "resourceType":"Composition","id":"comp","date":"2019-05-04",
                "type":{"coding":[{"system":"http://loinc.org",
                                   "code":"18842-5"}]},
                "custodian":{"reference":"urn:uuid:org"},
                "relatesTo":[{"code":"transforms","targetIdentifier":{
                  "system":"urn:oid:2.16.840.1.113883.19.5.99",
                  "value":"doc-1"}}]}},
              {"fullUrl":"urn:uuid:pat","resource":{
                "resourceType":"Patient","id":"pat"}},
              {"fullUrl":"urn:uuid:o1","resource":{
                "resourceType":"Observation","id":"o1",
                "effectiveDateTime":"2018-03"}},
              {"fullUrl":"urn:uuid:o2","resource":{
                "resourceType":"Observation","id":"o2",
                "effectiveDateTime":"2020-01-02T10:00:00Z",
                "meta":{"security":[{
                  "system":"http://terminology.hl7.org/CodeSystem/v3-ActCode",
                  "code":"HIV"}]}}},
              {"fullUrl":"urn:uuid:c1","resource":{
                "resourceType":"Condition","id":"c1","onsetDateTime":"2019"}},
              {"fullUrl":"urn:uuid:org","resource":{
                "resourceType":"Organization","id":"org",
                "identifier":[{"system":"urn:oid:1.2.3","value":"ORG-1"}]}}
             ]}
            """;

    /** The pipeline's ID key. */
    final RecordIds ids = new RecordIds(new byte[32]);

    /** Makes identity digests. */
    final DocumentIdentity identities = new DocumentIdentity(ids, null);

    /** What is tested. */
    final RecordCoverage coverage = new RecordCoverage(identities);

    /** Creates the tests. */
    RecordCoverageTest()
    {
    }

    /**
     * What a scope covers of the Bundle.
     *
     * @param scope the scope
     * @return what it covers
     */
    RecordCoverage.Coverage of(String scope)
    {
        return coverage.of(scope, BUNDLE.getBytes(StandardCharsets.UTF_8),
                List.of());
    }

    /** A scope with no list covers all of the record. */
    @Test
    void coversAllWithNoList()
    {
        RecordCoverage.Coverage all = of("{\"type\":\"deny\"}");

        assertThat(all.all()).isTrue();
        assertThat(all.resources()).isEqualTo(RecordCoverage.ALL);
    }

    /**
     * Resource types, labels on a resource, and the period of the data each
     * pick entries; an entry with no time of its own takes the document's.
     */
    @Test
    void picksEntriesByTypeLabelAndTime()
    {
        assertThat(of("{\"type\":\"deny\",\"classes\":[\"Observation\"]}")
                .entries()).containsExactly("urn:uuid:o1", "urn:uuid:o2");
        assertThat(of("{\"type\":\"deny\",\"labels\":[\"" + HIV + "\"]}")
                .resources()).isEqualTo("[\"urn:uuid:o2\"]");
        assertThat(of("{\"type\":\"deny\","
                + "\"dataStart\":\"2019-01-01T00:00:00Z\","
                + "\"dataEnd\":\"2019-12-31T23:59:59Z\"}").entries())
                .containsExactly("urn:uuid:c1", "urn:uuid:comp",
                        "urn:uuid:org", "urn:uuid:pat");
        assertThat(of("{\"type\":\"deny\",\"classes\":[\"Observation\"],"
                + "\"dataStart\":\"2020-01-01T00:00:00Z\"}").entries())
                .containsExactly("urn:uuid:o2");
        assertThat(of("{\"type\":\"deny\",\"classes\":[\"Encounter\"]}")
                .none()).isTrue();
    }

    /**
     * The document's type and its sources decide whether it is covered at
     * all; where a record doesn't say, a deny covers it and a permit
     * doesn't.
     */
    @Test
    void decidesTheRecordByTypeAndSource()
    {
        assertThat(of("{\"type\":\"deny\",\"codes\":[\"" + DISCHARGE
                + "\"]}").all()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"codes\":"
                + "[\"http://loinc.org|11488-4\"]}").none()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"sources\":[{\"type\":"
                + "\"Organization\",\"identifier\":\"urn:oid:1.2.3|ORG-1\"}]}")
                .all()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"sources\":[{\"type\":"
                + "\"Organization\",\"identifier\":\"urn:oid:1.2.3|ORG-2\"}]}")
                .none()).isTrue();

        byte[] noComposition = ("{\"resourceType\":\"Bundle\",\"type\":"
                + "\"collection\",\"entry\":[{\"fullUrl\":\"urn:uuid:p\","
                + "\"resource\":{\"resourceType\":\"Patient\"}}]}")
                .getBytes(StandardCharsets.UTF_8);
        assertThat(coverage.of("{\"type\":\"deny\",\"codes\":[\"" + DISCHARGE
                + "\"]}", noComposition, List.of()).all()).isTrue();
        assertThat(coverage.of("{\"type\":\"permit\",\"codes\":[\""
                + DISCHARGE + "\"]}", noComposition, List.of()).none())
                .isTrue();
    }

    /**
     * A specific document is found by the Bundle's identifier, by the
     * C-CDA it was made from (its Composition's relatesTo), or by the
     * digest its making gave.
     */
    @Test
    void findsASpecificDocument()
    {
        String ccda = identities.digestOf("ccda",
                "2.16.840.1.113883.19.5.99", "doc-1").orElseThrow();
        String fhir = identities.digestOf("fhir", "urn:ietf:rfc:3986",
                "urn:uuid:b1").orElseThrow();
        String other = identities.digestOf("ccda", "1.2.3", "doc-9")
                .orElseThrow();

        assertThat(of("{\"type\":\"deny\",\"documents\":[\"" + ccda + "\"]}")
                .all()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"documents\":[\"" + fhir + "\"]}")
                .all()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"documents\":[\"" + other
                + "\"]}").none()).isTrue();
        assertThat(coverage.of("{\"type\":\"deny\",\"documents\":[\"" + other
                + "\"]}", BUNDLE.getBytes(StandardCharsets.UTF_8),
                List.of(other)).all()).isTrue();
    }

    /**
     * An exception that names no reader is taken out; one naming a reader
     * is the reader's, and is left in.
     */
    @Test
    void takesOutAnExceptionNamingNoReader()
    {
        assertThat(of("{\"type\":\"deny\",\"exceptions\":[{\"type\":"
                + "\"permit\",\"classes\":[\"Observation\"]}]}").entries())
                .containsExactly("urn:uuid:c1", "urn:uuid:comp",
                        "urn:uuid:org", "urn:uuid:pat");
        assertThat(of("{\"type\":\"deny\",\"exceptions\":[{\"type\":"
                + "\"permit\",\"purposes\":[\"TREAT\"],"
                + "\"classes\":[\"Observation\"]}]}").all()).isTrue();
        assertThat(of("{\"type\":\"deny\",\"classes\":[\"Observation\"],"
                + "\"exceptions\":[{\"type\":\"permit\"}]}").none()).isTrue();
    }

    /**
     * A record that isn't a Bundle, or a scope that can't be read, is all
     * a deny's and none of a permit's; a coverage of nothing has no
     * column value.
     */
    @Test
    void failsClosedOnWhatItCantRead()
    {
        byte[] notABundle = "{\"resourceType\":\"Patient\"}"
                .getBytes(StandardCharsets.UTF_8);

        assertThat(coverage.of("{\"type\":\"deny\"}", notABundle, List.of())
                .all()).isTrue();
        assertThat(coverage.of("{\"type\":\"permit\"}", notABundle,
                List.of()).none()).isTrue();
        assertThat(of("not json").all()).isTrue();
        assertThatThrownBy(RecordCoverage.Coverage.NONE::resources)
                .isInstanceOf(IllegalStateException.class);
    }
}
