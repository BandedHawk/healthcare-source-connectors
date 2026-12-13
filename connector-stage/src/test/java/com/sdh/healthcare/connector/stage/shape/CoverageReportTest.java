/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.table.RecordIssue;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link CoverageReport}'s note of how each record was stored: the
 * names of its content type and mapping, which say why a stage refuses a
 * record as one it doesn't read.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CoverageReportTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    CoverageReportTest()
    {
    }

    /**
     * Each record carries its content type and mapping where they were
     * noted; a name that isn't plain is written {@code other}, and a
     * record never noted carries neither.
     */
    @Test
    void namesHowEachRecordWasStored()
    {
        CoverageReport report = new CoverageReport("1.0");
        report.stored(0, "application/json", "ccda-json/1");
        report.record(0, "mapped");
        report.stored(1, "text/xml", "Synthetica Jones 1980");
        report.record(1, "TRANSFORM_UNSUPPORTED");
        report.record(2, "mapped");
        String json = new String(report.toJson(), StandardCharsets.UTF_8);
        assertThat(json).contains("{\"seq\":0,\"outcome\":\"mapped\","
                + "\"contentType\":\"application/json\",\"mapping\":"
                + "\"ccda-json/1\"}", "{\"seq\":1,\"outcome\":"
                + "\"TRANSFORM_UNSUPPORTED\",\"contentType\":\"text/xml\","
                + "\"mapping\":\"other\"}", "{\"seq\":2,\"outcome\":"
                + "\"mapped\"}").doesNotContain("Synthetica");
    }

    /**
     * Each output path is counted, with no value shown: a value read and
     * lost shows as one fewer at its output path (DEBUG-ACCESS.md §13.17).
     * Summed, each output path is an entry.
     */
    @Test
    void countsTheOutputsPaths()
    {
        TierZeroSum sum = new TierZeroSum("coverage", 2);
        for (int each = 0; each < 2; each++)
        {
            CoverageReport report = new CoverageReport("1.0");
            report.record(0, "mapped");
            report.output(".onsetDateTime", null, "onsetDateTime",
                    "1999-07");
            report.output(".onsetDateTime", null, "onsetDateTime",
                    "2006");
            report.output(".code.text", "code", "text", "Synthetica");
            String json = new String(report.toJson(),
                    StandardCharsets.UTF_8);
            assertThat(json).contains("\"output\":[{\"path\":\".code.text\","
                    + "\"values\":1},{\"path\":\".onsetDateTime\","
                    + "\"values\":2}]").doesNotContain("1999", "2006",
                            "Synthetica");
            sum.add(report);
        }
        assertThat(new String(sum.toJson(), StandardCharsets.UTF_8))
                .contains("\"output\":[{", ".onsetDateTime")
                .doesNotContain("Synthetica");
    }

    /**
     * Issues are counted by rule ID and severity, one with no rule as
     * {@code none}, and summed as entries; a rule that isn't a rule ID is
     * refused, so no value can be counted in its place.
     */
    @Test
    void countsTheIssuesByRule()
    {
        TierZeroSum sum = new TierZeroSum("coverage", 2);
        for (int each = 0; each < 2; each++)
        {
            CoverageReport report = new CoverageReport("1.0");
            report.record(0, "mapped");
            report.issue(RecordIssue.Severity.WARNING, "DATE-1");
            report.issue(RecordIssue.Severity.WARNING, "DATE-1");
            report.issue(RecordIssue.Severity.ERROR, null);
            assertThat(new String(report.toJson(), StandardCharsets.UTF_8))
                    .contains("\"issues\":[{\"rule\":\"none\",\"severity\":"
                            + "\"error\",\"count\":1},{\"rule\":\"DATE-1\","
                            + "\"severity\":\"warning\",\"count\":2}]");
            sum.add(report);
        }
        assertThat(new String(sum.toJson(), StandardCharsets.UTF_8))
                .contains("DATE-1");
        assertThatThrownBy(() -> new CoverageReport("1.0").issue(
                RecordIssue.Severity.WARNING, "Jane Doe"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageNotContaining("Jane");
    }

    /**
     * Summed, each mapping is an entry with how many items had it, as
     * outcomes are.
     */
    @Test
    void sumsTheMappings()
    {
        TierZeroSum sum = new TierZeroSum("coverage", 2);
        for (int each = 0; each < 2; each++)
        {
            CoverageReport report = new CoverageReport("1.0");
            report.stored(0, "application/json", "ccda-json/1");
            report.record(0, "mapped");
            sum.add(report);
        }
        assertThat(new String(sum.toJson(), StandardCharsets.UTF_8))
                .contains("\"mapping\":[{", "ccda-json/1");
    }
}
