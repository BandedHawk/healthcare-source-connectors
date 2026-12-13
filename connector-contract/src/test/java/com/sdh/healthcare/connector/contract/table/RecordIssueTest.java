/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.table;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.position.SourcePosition;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link RecordIssue}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RecordIssueTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    RecordIssueTest()
    {
    }

    /**
     * Issues are kept as severity, rule and place, and read back the same;
     * no issues are kept as nothing.
     */
    @Test
    void keepsIssuesAsSeverityRuleAndPlace()
    {
        List<RecordIssue> issues = List.of(
                new RecordIssue(RecordIssue.Severity.WARNING, "DATE-1",
                        new SourcePosition(955, 41)),
                new RecordIssue(RecordIssue.Severity.WARNING, null, null),
                new RecordIssue(RecordIssue.Severity.ERROR, "PATIENT-5",
                        new SourcePosition(14, 9)));
        String kept = RecordIssue.encode(issues);
        assertThat(kept).isEqualTo("w DATE-1 955:41;w - -;e PATIENT-5 14:9");
        assertThat(RecordIssue.decode(kept)).isEqualTo(issues);
        assertThat(RecordIssue.encode(List.of())).isNull();
        assertThat(RecordIssue.encode(null)).isNull();
        assertThat(RecordIssue.decode(null)).isEmpty();
        assertThat(RecordIssue.decode("")).isEmpty();
    }

    /** A row keeps the first issues only, up to its limit. */
    @Test
    void keepsTheFirstIssuesOnly()
    {
        List<RecordIssue> many = new ArrayList<>();
        for (int i = 1; i <= RecordIssue.MAX_KEPT + 10; i++)
        {
            many.add(new RecordIssue(RecordIssue.Severity.WARNING, "DATE-1",
                    new SourcePosition(i, 1)));
        }
        List<RecordIssue> kept = RecordIssue.decode(RecordIssue.encode(many));
        assertThat(kept).hasSize(RecordIssue.MAX_KEPT)
                .isEqualTo(many.subList(0, RecordIssue.MAX_KEPT));
    }

    /**
     * A rule must be a rule ID, so no value can be kept in its place; text
     * not of the kept form isn't read.
     */
    @Test
    void refusesWhatIsntARuleId()
    {
        for (String bad : List.of("date-1", "DATE 1", "1DATE", "DATE-1;e",
                "A".repeat(41), "", "DATE--1", "A-B-C-D-E"))
        {
            assertThat(RecordIssue.isRule(bad)).as(bad).isFalse();
            assertThatThrownBy(() -> new RecordIssue(
                    RecordIssue.Severity.ERROR, bad, null)).as(bad)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageNotContaining(bad.isEmpty() ? "\u0000"
                            : bad);
        }
        assertThat(RecordIssue.isRule("WSTL-GUARD")).isTrue();
        assertThat(RecordIssue.isRule("A-B-C-D")).isTrue();
        assertThatThrownBy(() -> RecordIssue.decode("x DATE-1 1:1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RecordIssue.decode("w John 1:1"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
