/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.util.JSONObjectUtils;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Tests for a record's tier 0 view ({@link RecordShape}, DEBUG-ACCESS.md
 * §5.1): what is masked, what is shown, the text features, restricted
 * records, records that aren't well formed, and the bounds. Every record is
 * synthetic.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RecordShapeTest
{

    /** A synthetic C-CDA fragment, with values that must never show. */
    static final String CCDA = """
            <ClinicalDocument xmlns="urn:hl7-org:v3"
                xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
              <templateId root="2.16.840.1.113883.10.20.22.1.1"
                  extension="2015-08-01"/>
              <id root="1.2.3.4.5.6789" extension="MRN-12345"/>
              <recordTarget><patientRole><patient>
                <name><given>Synthetica</given><family>Testperson</family>
                </name>
                <birthTime value="19800101"/>
              </patient></patientRole></recordTarget>
              <component><structuredBody><component><section>
                <code code="48765-2" codeSystem="2.16.840.1.113883.6.1"/>
                <text><table><tr><td>Penicillin G</td></tr></table>
                <paragraph><![CDATA[a <b>bold</b> note]]></paragraph></text>
                <entry><observation classCode="OBS" moodCode="EVN"
                    negationInd="true">
                  <value xsi:type="PQ" value="5.10" unit="mg"/>
                </observation></entry>
              </section></component></structuredBody></component>
            </ClinicalDocument>
            """;

    /** Creates the tests; JUnit runs each test on a new instance. */
    RecordShapeTest()
    {
    }

    /**
     * A C-CDA record's paths are shown, with each value's form: digits as
     * {@code 9}, letters as {@code A}, separators kept; its content never.
     */
    @Test
    void masksAnXmlRecordsValuesAndKeepsItsStructure()
    {
        ShapeReport report = RecordShape.of(CCDA.getBytes(UTF_8));
        String json = new String(report.toJson(), UTF_8);
        assertThat(report.format()).isEqualTo("xml");
        assertThat(report.parseError()).isNull();
        assertThat(report.restricted()).isFalse();
        for (String value : List.of("Synthetica", "Testperson", "MRN-12345",
                "12345", "19800101", "1.2.3.4.5.6789", "Penicillin", "bold",
                "48765-2"))
        {
            assertThat(json).as(value).doesNotContain(value);
        }
        assertThat(forms(json, "/ClinicalDocument/recordTarget/patientRole"
                + "/patient/name/given/#text")).containsExactly("A");
        assertThat(forms(json, "/ClinicalDocument/recordTarget/patientRole"
                + "/patient/birthTime/@value")).containsExactly("99999999");
        assertThat(forms(json, "/ClinicalDocument/id/@extension"))
                .containsExactly("A-99999");
        assertThat(forms(json, "/ClinicalDocument/id/@root"))
                .containsExactly("oid");
        String section = "/ClinicalDocument/component/structuredBody"
                + "/component/section";
        assertThat(forms(json, section + "/code/@code"))
                .containsExactly("99999-9");
        assertThat(forms(json, section + "/entry/observation/value/@value"))
                .containsExactly("9.99");
        assertThat(forms(json, section + "/entry/observation/value/@unit"))
                .containsExactly("A");
    }

    /**
     * Template IDs, HL7's structural attributes and OIDs under HL7's public
     * arcs are shown as written; other OIDs aren't.
     */
    @Test
    void showsTemplatesStructuralCodesAndPublicOids()
    {
        String json = new String(RecordShape.of(CCDA.getBytes(UTF_8))
                .toJson(), UTF_8);
        assertThat(values(json, "/ClinicalDocument/templateId/@root"))
                .containsExactly("2.16.840.1.113883.10.20.22.1.1");
        assertThat(values(json, "/ClinicalDocument/templateId/@extension"))
                .containsExactly("2015-08-01");
        String entry = "/ClinicalDocument/component/structuredBody/component"
                + "/section/entry/observation";
        assertThat(values(json, entry + "/@moodCode"))
                .containsExactly("EVN");
        assertThat(values(json, entry + "/@negationInd"))
                .containsExactly("true");
        assertThat(values(json, entry + "/value/@xsi:type"))
                .containsExactly("PQ");
        assertThat(values(json, "/ClinicalDocument/component/structuredBody"
                + "/component/section/code/@codeSystem"))
                .containsExactly("2.16.840.1.113883.6.1");
        assertThat(values(json, "/ClinicalDocument/id/@root")).isEmpty();
    }

    /**
     * Text features show what a parser or mapping trips on: invisible
     * characters by name, CDATA, markup, base64, mojibake, mixed scripts,
     * and spaces at either end.
     */
    @Test
    void namesTextFeatures()
    {
        String json = new String(RecordShape.of(CCDA.getBytes(UTF_8))
                .toJson(), UTF_8);
        String text = "/ClinicalDocument/component/structuredBody/component"
                + "/section/text";
        assertThat(forms(json, text + "/table/tr/td/#text"))
                .containsExactly("A⟨NBSP⟩A");
        assertThat(features(json, text + "/table/tr/td/#text"))
                .contains("NBSP", "non-ascii");
        assertThat(features(json, text + "/paragraph/#text"))
                .contains("cdata", "markup");

        assertThat(ValueForm.of("x".repeat(40) + "Ab9+/".repeat(20))
                .features()).contains("base64");
        assertThat(ValueForm.of("CafÃ©").features())
                .contains("mojibake");
        assertThat(ValueForm.of("Paѕsword").features())
                .contains("mixed-scripts");
        assertThat(ValueForm.of(" 5 ").features())
                .contains("leading-space", "trailing-space");
        assertThat(ValueForm.of("   ").features()).contains("blank");
        assertThat(ValueForm.of("<5").form()).isEqualTo("<9");
        assertThat(ValueForm.of("12345678901234").form())
                .isEqualTo("9{14}");
        assertThat(ValueForm.of("1f0e9c4e-8a1b-4c3d-9e2f-0a1b2c3d4e5f")
                .form()).isEqualTo("uuid");
        ValueForm prose = ValueForm.of("a;b ".repeat(30));
        assertThat(prose.form()).isNull();
        assertThat(prose.length()).isEqualTo("51-200");
        assertThat(prose.features()).contains("delimiter:;");
    }

    /**
     * A JSON record's members and array items have paths, numbers keep
     * their written form, literals are shown, an array's key reaches its
     * items' members, and a key that doesn't look like a name is masked.
     */
    @Test
    void readsAJsonRecord()
    {
        String record = """
                {"templateId": [{"root": "2.16.840.1.113883.10.20.22.4.7"}],
                 "id": {"root": "1.2.3.4", "extension": "A123"},
                 "value": {"value": 5.10, "unit": "mg"},
                 "negationInd": true, "note": null,
                 "Jane Q Synthetic": "x"}
                """;
        ShapeReport report = RecordShape.of(record.getBytes(UTF_8));
        String json = new String(report.toJson(), UTF_8);
        assertThat(report.format()).isEqualTo("json");
        assertThat(values(json, "/templateId[]/root"))
                .containsExactly("2.16.840.1.113883.10.20.22.4.7");
        assertThat(forms(json, "/id/root")).containsExactly("oid");
        assertThat(forms(json, "/id/extension")).containsExactly("A999");
        assertThat(forms(json, "/value/value")).containsExactly("9.99");
        assertThat(values(json, "/negationInd")).containsExactly("true");
        assertThat(values(json, "/note")).containsExactly("null");
        assertThat(json).doesNotContain("Jane", "Synthetic", "A123")
                .contains("/⟨A A A⟩");
    }

    /**
     * A restrictive confidentiality code, or a DS4P privacy template, marks
     * the record restricted, in XML and in JSON.
     */
    @Test
    void marksRestrictedRecords()
    {
        assertThat(RecordShape.of("""
                <ClinicalDocument><confidentialityCode code="R"
                  codeSystem="2.16.840.1.113883.5.25"/></ClinicalDocument>
                """.getBytes(UTF_8)).restricted()).isTrue();
        assertThat(RecordShape.of("""
                <ClinicalDocument><confidentialityCode code="N"/>
                </ClinicalDocument>""".getBytes(UTF_8)).restricted())
                .isFalse();
        assertThat(RecordShape.of("""
                <a><templateId root="2.16.840.1.113883.3.3251.1.11"/></a>
                """.getBytes(UTF_8)).restricted()).isTrue();
        assertThat(RecordShape.of("""
                {"confidentialityCode": {"code": "V"}}
                """.getBytes(UTF_8)).restricted()).isTrue();
        assertThat(RecordShape.of("""
                {"meta": {"security": [{"code": "R"}]}}
                """.getBytes(UTF_8)).restricted()).isTrue();
        assertThat(RecordShape.of(CCDA.getBytes(UTF_8)).restricted())
                .isFalse();
    }

    /**
     * A record that isn't well formed gives what was read and where it
     * stopped, with the parser's class but not its message, which can
     * quote the text.
     */
    @Test
    void placesWhereARecordStopsBeingReadable()
    {
        ShapeReport xml = RecordShape.of(
                "<a>\n<b secret=\"Synthetica>\n</a>".getBytes(UTF_8));
        assertThat(xml.parseError()).isNotNull();
        assertThat(xml.parseError().line()).isPositive();
        String written = new String(xml.toJson(), UTF_8);
        assertThat(written).contains("\"complete\":false", "\"/a\"")
                .doesNotContain("Synthetica");

        ShapeReport json = RecordShape.of(
                "{\"a\": [1,\n 2,, 3]}".getBytes(UTF_8));
        assertThat(json.parseError()).isEqualTo(
                new ShapeReport.ParseError(2, 4, "BadValue"));
        assertThat(RecordShape.of("{\"a\": 1} x".getBytes(UTF_8))
                .parseError().error()).isEqualTo("TrailingContent");
    }

    /**
     * An entity the document declares is never read: DTDs are off, so an
     * external entity can't pull a file in.
     */
    @Test
    void readsNoDtdOrExternalEntity()
    {
        ShapeReport report = RecordShape.of("""
                <!DOCTYPE a [<!ENTITY x SYSTEM "file:///etc/passwd">]>
                <a>&x;</a>""".getBytes(UTF_8));
        assertThat(new String(report.toJson(), UTF_8))
                .doesNotContain("root:");
        assertThat(report.parseError()).isNotNull();
    }

    /**
     * Other text is read a line at a time, with delimiters, CRLF ends, a
     * byte order mark and invalid UTF-8 noted.
     */
    @Test
    void readsOtherRecordsALineAtATime()
    {
        byte[] bom = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
        byte[] text = "ISA*00*Synthetica~\r\nGS*HC*1~\r\n".getBytes(UTF_8);
        byte[] record = new byte[bom.length + text.length + 1];
        System.arraycopy(bom, 0, record, 0, bom.length);
        System.arraycopy(text, 0, record, bom.length, text.length);
        record[record.length - 1] = (byte) 0xC3;
        ShapeReport report = RecordShape.of(record);
        String json = new String(report.toJson(), UTF_8);
        assertThat(report.format()).isEqualTo("text");
        assertThat(json).doesNotContain("Synthetica", "ISA", "GS")
                .contains("\"BOM\"", "\"invalid-utf-8\"", "\"crlf\"");
        assertThat(forms(json, "/line")).contains("A*99*A~", "A*A*9~");
    }

    /**
     * The view is bounded: paths past the limit, and forms past a path's
     * limit, are counted, not kept.
     */
    @Test
    void staysBounded()
    {
        StringBuilder wide = new StringBuilder("<a>");
        for (int index = 0; index < ShapeReport.MAX_PATHS + 10; index++)
        {
            wide.append("<e").append(index).append("/>");
        }
        ShapeReport paths = RecordShape.of(wide.append("</a>").toString()
                .getBytes(UTF_8));
        assertThat(paths.pathCount()).isEqualTo(ShapeReport.MAX_PATHS);
        assertThat(new String(paths.toJson(), UTF_8))
                .contains("\"pathsNotKept\":11");

        StringBuilder varied = new StringBuilder("<a>");
        for (int index = 0; index < ShapeReport.MAX_FORMS + 5; index++)
        {
            varied.append("<v x=\"").append("9".repeat(index + 1))
                    .append("\"/>");
        }
        String json = new String(RecordShape.of(varied.append("</a>")
                .toString().getBytes(UTF_8)).toJson(), UTF_8);
        assertThat(forms(json, "/a/v/@x")).hasSize(ShapeReport.MAX_FORMS);
        assertThat(json).contains("\"formsNotKept\":5");
    }

    /**
     * Length buckets.
     */
    @Test
    void bucketsLengths()
    {
        assertThat(ValueForm.bucket(0)).isEqualTo("0");
        assertThat(ValueForm.bucket(1)).isEqualTo("1-10");
        assertThat(ValueForm.bucket(10)).isEqualTo("1-10");
        assertThat(ValueForm.bucket(11)).isEqualTo("11-50");
        assertThat(ValueForm.bucket(10_000)).isEqualTo("1001-10000");
        assertThat(ValueForm.bucket(10_001)).isEqualTo("10001+");
    }

    /**
     * A path's entry in a view.
     *
     * @param json the view
     * @param path the path
     * @return its entry, if it has one
     */
    @SuppressWarnings("unchecked")
    static Optional<Map<String, Object>> entry(String json, String path)
    {
        try
        {
            List<Object> paths = (List<Object>) JSONObjectUtils.parse(json)
                    .get("paths");
            return paths.stream().map(each -> (Map<String, Object>) each)
                    .filter(each -> path.equals(each.get("path")))
                    .findFirst();
        }
        catch (java.text.ParseException unreadable)
        {
            throw new AssertionError(unreadable);
        }
    }

    /**
     * The values at a path, by one field of each.
     *
     * @param json  the view
     * @param path  the path
     * @param field {@code form} or {@code value}
     * @return that field of each value that has it
     */
    @SuppressWarnings("unchecked")
    static List<String> field(String json, String path, String field)
    {
        Map<String, Object> entry = entry(json, path).orElseThrow(
                () -> new AssertionError("no path " + path + " in " + json));
        List<Object> values = (List<Object>) entry.getOrDefault("values",
                List.of());
        return values.stream().map(each -> (Map<String, Object>) each)
                .filter(each -> each.containsKey(field))
                .map(each -> String.valueOf(each.get(field))).toList();
    }

    /**
     * The forms at a path.
     *
     * @param json the view
     * @param path the path
     * @return the forms
     */
    static List<String> forms(String json, String path)
    {
        return field(json, path, "form");
    }

    /**
     * The values shown at a path.
     *
     * @param json the view
     * @param path the path
     * @return the values
     */
    static List<String> values(String json, String path)
    {
        return field(json, path, "value");
    }

    /**
     * The features of the values at a path, together.
     *
     * @param json the view
     * @param path the path
     * @return the features
     */
    @SuppressWarnings("unchecked")
    static List<String> features(String json, String path)
    {
        Map<String, Object> entry = entry(json, path).orElseThrow();
        return ((List<Object>) entry.get("values")).stream()
                .map(each -> (Map<String, Object>) each)
                .flatMap(each -> ((List<Object>) each.getOrDefault(
                        "features", List.of())).stream())
                .map(String::valueOf).toList();
    }
}
