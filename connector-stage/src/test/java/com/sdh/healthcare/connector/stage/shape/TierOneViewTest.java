/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.util.JSONObjectUtils;
import java.io.ByteArrayInputStream;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;

/**
 * A record at tier 1 (DEBUG-ACCESS.md §5, build step DA6): codes, code
 * systems and units shown, names, identifiers, free text and comments not,
 * the structure kept and the result still well-formed.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public class TierOneViewTest
{

    /**
     * A synthetic C-CDA fragment: a made-up patient, an identifier under a
     * private arc, a coded observation with a quantity, and a comment.
     */
    public static final String CDA = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ClinicalDocument xmlns="urn:hl7-org:v3"
                xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
              <!-- made for Zed Example -->
              <templateId root="2.16.840.1.113883.10.20.22.1.1"/>
              <recordTarget><patientRole>
                <id root="2.16.840.1.113883.19.5" extension="998877"/>
                <patient><name><given>Zed</given><family>Example</family>
                </name></patient>
              </patientRole></recordTarget>
              <component><observation classCode="OBS" moodCode="EVN">
                <code code="8480-6" codeSystem="2.16.840.1.113883.6.1"
                    codeSystemName="LOINC" displayName="Systolic pressure"/>
                <value xsi:type="PQ" value="120" unit="mm[Hg]"/>
                <effectiveTime value="20240101"/>
                <text><![CDATA[Zed felt well]]></text>
              </observation></component>
            </ClinicalDocument>
            """;

    /**
     * A synthetic FHIR Observation: restricted, coded, about a made-up
     * patient with an identifier and a quantity.
     */
    public static final String FHIR = """
            {"resourceType": "Observation", "status": "final",
             "meta": {"security": [{"system":
               "http://terminology.hl7.org/CodeSystem/v3-Confidentiality",
               "code": "R"}]},
             "code": {"coding": [{"system": "http://loinc.org",
               "code": "8480-6", "display": "Systolic pressure"}],
               "text": "Systolic"},
             "subject": {"reference": "Patient/zed-1",
               "display": "Zed Example"},
             "identifier": [{"system": "urn:oid:2.16.840.1.113883.19.5",
               "value": "998877"}],
             "valueQuantity": {"value": 120, "unit": "mm[Hg]",
               "system": "http://unitsofmeasure.org", "code": "mm[Hg]"},
             "issued": "2024-01-01T10:00:00Z", "draft": false,
             "note": [{"text": "line one\\nsays \\"Zed\\""}]}
            """;

    /** Creates the tests. */
    public TierOneViewTest()
    {
    }

    /**
     * An XML record keeps its codes, units and template IDs; its name,
     * identifier, display name, text and comment are masked or left out,
     * a date and a number showing only their digits; and what is written
     * parses as XML.
     *
     * @throws Exception if the view doesn't parse
     */
    @Test
    void showsAnXmlRecordsCodesOnly() throws Exception
    {
        TierOneView view = TierOneView.of(CDA.getBytes(UTF_8));
        String xml = new String(view.content(), UTF_8);
        assertThat(view.format()).isEqualTo("xml");
        assertThat(view.refused()).isFalse();
        assertThat(xml).contains("code=\"8480-6\"",
                "codeSystem=\"2.16.840.1.113883.6.1\"",
                "codeSystemName=\"LOINC\"", "unit=\"mm[Hg]\"",
                "root=\"2.16.840.1.113883.10.20.22.1.1\"",
                "classCode=\"OBS\"", "xsi:type=\"PQ\"", "value=\"999\"",
                "value=\"99999999\"", "<given>A</given>",
                "extension=\"999999\"", "root=\"oid\"");
        assertThat(xml).doesNotContain("Zed", "Example", "998877",
                "Systolic", "<!--", "felt", "20240101");
        assertThat(view.shown()).isGreaterThan(0);
        assertThat(view.masked()).isGreaterThan(0);
        assertThat(view.restricted()).isFalse();
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        assertThat(factory.newDocumentBuilder().parse(
                new ByteArrayInputStream(view.content())).getDocumentElement()
                .getLocalName()).isEqualTo("ClinicalDocument");
    }

    /**
     * A FHIR record keeps its systems, codes, units, status and resource
     * type; its display texts, reference, identifier value and dates are
     * masked, a number written as its form; a restrictive label is told;
     * and what is written parses as JSON.
     *
     * @throws Exception if the view doesn't parse
     */
    @Test
    void showsAFhirRecordsCodesOnly() throws Exception
    {
        TierOneView view = TierOneView.of(FHIR.getBytes(UTF_8));
        String json = new String(view.content(), UTF_8);
        assertThat(view.format()).isEqualTo("json");
        assertThat(json).contains("\"resourceType\":\"Observation\"",
                "\"status\":\"final\"", "\"system\":\"http://loinc.org\"",
                "\"code\":\"8480-6\"", "\"unit\":\"mm[Hg]\"",
                "\"system\":\"urn:oid:2.16.840.1.113883.19.5\"",
                "\"value\":\"999\"", "\"draft\":false");
        assertThat(json).doesNotContain("Zed", "998877", "Systolic",
                "2024-01-01", "says");
        assertThat(view.restricted()).isTrue();
        assertThat(JSONObjectUtils.parse(json)).containsKey("meta");
    }

    /**
     * A value in a code's place that doesn't look like a code is masked:
     * a sentence in a {@code code} attribute, or a code past its length.
     */
    @Test
    void masksWhatOnlySitsWhereACodeWould()
    {
        assertThat(TierOneView.shown("code", "code", "Zed has a cold"))
                .isFalse();
        assertThat(TierOneView.shown("code", "code", "A".repeat(65)))
                .isFalse();
        assertThat(TierOneView.shown("code", "code", "  44054006"))
                .isFalse();
        assertThat(TierOneView.shown("coding", "code", "44054006"))
                .isTrue();
        assertThat(TierOneView.shown("code", "displayName", "Diabetes"))
                .isFalse();
        assertThat(TierOneView.shown("identifier", "value", "998877"))
                .isFalse();
    }

    /**
     * A format with no tier 1 rule is refused, giving nothing; a record
     * that isn't the format it starts as is refused naming no value.
     */
    @Test
    void refusesTextAndWhatDoesNotParse()
    {
        TierOneView text = TierOneView.of("MSH|^~\\&|Zed".getBytes(UTF_8));
        assertThat(text.refused()).isTrue();
        assertThat(text.content()).isEmpty();
        assertThatThrownBy(() -> TierOneView.of("{\"name\": \"Zed\""
                .getBytes(UTF_8))).isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("Zed");
        assertThatThrownBy(() -> TierOneView.of("<a><b>Zed</a>"
                .getBytes(UTF_8))).isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("Zed");
        // An undeclared entity is found only as the text is read, which
        // Woodstox reports unchecked (DEBUG-ACCESS.md §13.11).
        assertThatThrownBy(() -> TierOneView.of(
                "<a><title>Zed&nbsp;(amended)</title></a>".getBytes(UTF_8)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageNotContaining("Zed");
    }
}
