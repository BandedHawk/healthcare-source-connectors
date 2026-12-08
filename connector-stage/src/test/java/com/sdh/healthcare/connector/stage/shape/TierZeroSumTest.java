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
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link TierZeroSum}: summed tier 0 views, small counts left out
 * (DEBUG-ACCESS.md §5.1, build step DA3).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class TierZeroSumTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    TierZeroSumTest()
    {
    }

    /**
     * Records' shapes sum: a path in every record is shown with how many
     * it was seen in; one seen in fewer than the minimum is left out, and
     * only how many were left out is said. No value shows.
     *
     * @throws Exception if the sum isn't JSON
     */
    @Test
    void leavesOutWhatFewRecordsHave() throws Exception
    {
        TierZeroSum sum = new TierZeroSum("shape");
        for (int each = 0; each < 12; each++)
        {
            String rare = each < 3 ? "<rare>Rarevalue</rare>" : "";
            sum.add(RecordShape.of(("<doc><name>Synthetica</name>" + rare
                    + "</doc>").getBytes(UTF_8)));
        }
        Map<String, Object> json = parse(sum.toJson());
        assertThat(json).containsEntry("kind", "shape-sum")
                .containsEntry("views", 12L)
                .containsEntry("minimum", 11L)
                .containsEntry("restrictedLeftOut", "0");
        List<String> paths = keys(json, "path");
        assertThat(paths).contains("/doc/name/#text")
                .doesNotContain("/doc/rare/#text");
        assertThat(section(json, "path").getFirst())
                .containsEntry("views", 12L);
        @SuppressWarnings("unchecked")
        Map<String, Object> suppressed =
                (Map<String, Object>) json.get("suppressed");
        assertThat((Long) suppressed.get("path")).isPositive();
        assertThat(new String(sum.toJson(), UTF_8))
                .doesNotContain("Synthetica", "Rarevalue");
    }

    /**
     * Where entries split the records between them, one left out alone
     * could be had from the total less the others, so a second is left
     * out with it.
     *
     * @throws Exception if the sum isn't JSON
     */
    @Test
    void leavesOutASecondWhereOneCouldBeWorkedOut() throws Exception
    {
        TierZeroSum sum = new TierZeroSum("shape", 3);
        for (int each = 0; each < 10; each++)
        {
            sum.add(RecordShape.of("<doc><a>x</a></doc>".getBytes(UTF_8)));
        }
        for (int each = 0; each < 4; each++)
        {
            sum.add(RecordShape.of("{\"a\":\"x\"}".getBytes(UTF_8)));
        }
        sum.add(RecordShape.of("plain text".getBytes(UTF_8)));
        Map<String, Object> json = parse(sum.toJson());
        // text, seen once, is left out; json, the next smallest, with it.
        assertThat(keys(json, "format")).containsExactly("xml");
    }

    /**
     * Fewer records than the minimum give no sum; restricted ones are
     * left out of it and counted, as a range below the minimum.
     */
    @Test
    void refusesTooFewAndCountsTheRestricted()
    {
        TierZeroSum sum = new TierZeroSum("shape");
        for (int each = 0; each < 10; each++)
        {
            sum.add(RecordShape.of("<doc><a>x</a></doc>".getBytes(UTF_8)));
        }
        sum.add(RecordShape.of(
                "<doc><confidentialityCode code=\"R\"/></doc>"
                        .getBytes(UTF_8)));
        assertThat(sum.views()).isEqualTo(10);
        assertThat(sum.restricted()).isEqualTo(1);
        assertThatThrownBy(sum::toJson)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least 11");
        sum.add(RecordShape.of("<doc><a>x</a></doc>".getBytes(UTF_8)));
        assertThat(new String(sum.toJson(), UTF_8))
                .contains("\"restrictedLeftOut\":\"1-10\"");
    }

    /**
     * Items' coverage sums: each input path with the values it held and
     * how many were read, and each resource type, with how many items.
     *
     * @throws Exception if the sum isn't JSON
     */
    @Test
    void sumsCoverage() throws Exception
    {
        TierZeroSum sum = new TierZeroSum("coverage", 2);
        for (int each = 0; each < 2; each++)
        {
            CoverageReport report = new CoverageReport("1.0");
            report.record(1, "mapped");
            report.input(".name", "", "name", "Synthetica", true);
            report.input(".note", "", "note", "Unread", false);
            report.resource("Patient");
            sum.add(report);
        }
        Map<String, Object> json = parse(sum.toJson());
        assertThat(json).containsEntry("kind", "coverage-sum")
                .containsEntry("versions", List.of("1.0"));
        assertThat(section(json, "input")).anySatisfy(entry ->
                assertThat(entry).containsEntry("key", ".note")
                        .containsEntry("views", 2L)
                        .containsEntry("count", 2L)
                        .containsEntry("read", 0L));
        assertThat(keys(json, "resource")).containsExactly("Patient");
        assertThat(keys(json, "outcome")).containsExactly("mapped");
    }

    /**
     * Parses a sum.
     *
     * @param json the sum
     * @return its fields
     * @throws Exception if it isn't JSON
     */
    private static Map<String, Object> parse(byte[] json) throws Exception
    {
        return JSONObjectUtils.parse(new String(json, UTF_8));
    }

    /**
     * A section's entries.
     *
     * @param json    the sum
     * @param section the section
     * @return its entries
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> section(
            Map<String, Object> json, String section)
    {
        Map<String, Object> sections =
                (Map<String, Object>) json.get("sections");
        return (List<Map<String, Object>>) sections.getOrDefault(section,
                List.of());
    }

    /**
     * A section's shown keys.
     *
     * @param json    the sum
     * @param section the section
     * @return the keys
     */
    private static List<String> keys(Map<String, Object> json,
            String section)
    {
        return section(json, section).stream()
                .map(entry -> (String) entry.get("key")).toList();
    }
}
