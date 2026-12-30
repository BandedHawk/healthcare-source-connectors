/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.Refusal;
import com.sdh.healthcare.connector.stage.control.DebugCases;
import com.sdh.healthcare.connector.stage.control.DebugCases.Phase;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Debug cases and their grants (DEBUG-ACCESS.md §6, §7, §9; build step
 * DA5), on the database: who may open, approve, hold, review, attest and
 * close, the separation of duties between them, and what ends on its own.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DebugCasesTest
{

    /** A reason, synthetic, within the reason's characters. */
    private static final String REASON = "Ticket OPS-91: mapping fault";

    /** The debugger, who opens the case and diagnoses. */
    private static final String DANA = "dana";

    /** The security official, who approves. */
    private static final String SAM = "sam";

    /** A second approver. */
    private static final String RAY = "ray";

    /** The buyer's verifier. */
    private static final String VERA = "vera";

    /** Captures each test's audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** The database. */
    private final DataSource database = StageTestSupport.database();

    /** This test's schema. */
    private String schema;

    /** The cases, in this test's schema. */
    private DebugCases cases;

    /** The item the case covers. */
    private final UUID item = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    DebugCasesTest()
    {
    }

    /** Opens the cases in a schema of the test's own. */
    @BeforeEach
    void open()
    {
        schema = StageTestSupport.freshSchema();
        cases = new DebugCases(database, schema, Duration.ofHours(24),
                Duration.ofDays(30));
    }

    /**
     * A case is opened, approved by someone else, a grant asked for and
     * approved by someone else, read under, revoked and attested; the
     * diagnoser can't verify or close; a verifier who held no other grant
     * can, and its closing keeps the summary of every grant and read.
     */
    @Test
    void runsACaseFromOpeningToItsSummary()
    {
        DebugCases.Case opened = openCase();
        assertThat(opened.state()).isEqualTo(
                DebugCases.CaseState.AWAITING_APPROVAL);
        refused(() -> cases.decide(opened.id(), true, DANA),
                "not-for-yourself");
        refused(() -> cases.request(opened.id(), DANA, 2, Phase.DIAGNOSE,
                Duration.ofHours(8), REASON, null, DANA), "case-not-open");
        DebugCases.Case approved = cases.decide(opened.id(), true, SAM);
        assertThat(approved.state()).isEqualTo(DebugCases.CaseState.OPEN);
        assertThat(approved.reviewDue()).isAfter(approved.decidedAt()
                .plus(Duration.ofDays(29)));

        DebugCases.Grant asked = cases.request(opened.id(), DANA, 2,
                Phase.DIAGNOSE, Duration.ofHours(8), REASON, null, DANA);
        refused(() -> cases.request(opened.id(), DANA, 1, Phase.DIAGNOSE,
                Duration.ofHours(8), REASON, null, DANA), "grant-pending");
        refused(() -> cases.decide(opened.id(), asked.id(), true, DANA),
                "not-for-yourself");
        assertThat(cases.active(opened.id(), DANA, 1, item, null)).isEmpty();
        DebugCases.Grant active = cases.decide(opened.id(), asked.id(), true,
                SAM);
        assertThat(active.state()).isEqualTo(DebugCases.GrantState.ACTIVE);
        assertThat(Duration.between(active.decidedAt(), active.until()))
                .isEqualTo(Duration.ofHours(8));

        assertThat(cases.active(opened.id(), DANA, 2, item, 1L)).isPresent();
        assertThat(cases.active(opened.id(), DANA, 2, UUID.randomUUID(),
                null)).isEmpty();
        assertThat(cases.active(opened.id(), SAM, 1, item, null)).isEmpty();
        cases.read(active.id(), "lineage", item, 1L);
        refused(() -> cases.close(opened.id(), SAM), "attestation-owed");
        refused(() -> cases.attest(opened.id(), active.id(), SAM),
                "not-ended");

        DebugCases.Grant revoked = cases.revoke(opened.id(), active.id(),
                SAM);
        assertThat(revoked.state()).isEqualTo(DebugCases.GrantState.REVOKED);
        assertThat(revoked.attestationOwed()).isTrue();
        refused(() -> cases.read(active.id(), "lineage", item, 1L),
                "grant-ended");
        refused(() -> cases.attest(opened.id(), active.id(), DANA),
                "separation-of-duties");
        assertThat(cases.attest(opened.id(), active.id(), SAM)
                .attestedBy()).isEqualTo(SAM);

        refused(() -> cases.request(opened.id(), DANA, 1, Phase.VERIFY,
                Duration.ofHours(2), REASON, null, DANA), "separate-verifier");
        DebugCases.Grant verify = cases.request(opened.id(), VERA, 1,
                Phase.VERIFY, Duration.ofHours(2), REASON, null, VERA);
        cases.decide(opened.id(), verify.id(), true, SAM);
        refused(() -> cases.close(opened.id(), DANA),
                "separation-of-duties");

        DebugCases.Case closed = cases.close(opened.id(), VERA);
        assertThat(closed.state()).isEqualTo(DebugCases.CaseState.CLOSED);
        assertThat(cases.grants(opened.id())).extracting(
                DebugCases.Grant::state).containsExactly(
                        DebugCases.GrantState.REVOKED,
                        DebugCases.GrantState.REVOKED);
        assertThat(cases.active(opened.id(), VERA, 1, item, null)).isEmpty();
        List<?> grants = (List<?>) closed.summary().get("grants");
        assertThat(grants).hasSize(2);
        Map<?, ?> first = (Map<?, ?>) grants.get(0);
        assertThat(first.get("grantee")).isEqualTo(DANA);
        assertThat(first.get("attestedBy")).isEqualTo(SAM);
        assertThat((List<?>) first.get("readList")).singleElement()
                .satisfies(read ->
                {
                    Map<?, ?> fields = (Map<?, ?>) read;
                    assertThat(fields.get("operation")).isEqualTo("lineage");
                    assertThat(fields.get("itemId")).isEqualTo(
                            item.toString());
                });
        assertThat(closed.summary()).containsEntry("closedBy", VERA)
                .containsEntry("ticket", "OPS-91");
        refused(() -> cases.review(opened.id(), SAM), "case-not-open");
    }

    /**
     * Whoever acts as an approver in a case holds no grant in it, and the
     * reverse; a tier 1 grant needs one approver, who may have asked for
     * it, and a tier 2 grant someone other than who asked.
     */
    @Test
    void keepsApproversAndGranteesApart()
    {
        DebugCases.Case opened = openCase();
        cases.decide(opened.id(), true, SAM);
        refused(() -> cases.request(opened.id(), SAM, 1, Phase.DIAGNOSE,
                Duration.ofHours(8), REASON, null, SAM),
                "separation-of-duties");

        DebugCases.Grant tierOne = cases.request(opened.id(), DANA, 1,
                Phase.DIAGNOSE, Duration.ofHours(8), REASON, null, RAY);
        assertThat(cases.decide(opened.id(), tierOne.id(), true, RAY)
                .state()).isEqualTo(DebugCases.GrantState.ACTIVE);
        cases.revoke(opened.id(), tierOne.id(), SAM);

        DebugCases.Grant tierTwo = cases.request(opened.id(), DANA, 2,
                Phase.DIAGNOSE, Duration.ofHours(8), REASON, null, RAY);
        refused(() -> cases.decide(opened.id(), tierTwo.id(), true, RAY),
                "four-eyes");
        cases.decide(opened.id(), tierTwo.id(), false, SAM);

        refused(() -> cases.review(opened.id(), DANA),
                "separation-of-duties");
        refused(() -> cases.waive(opened.id(), DebugCases.SEPARATE_VERIFIER,
                REASON, DANA), "separation-of-duties");
        assertThatThrownBy(() -> cases.request(opened.id(), DANA, 1,
                Phase.FIX_CHECK, Duration.ofHours(8), REASON, null, DANA))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> cases.request(opened.id(), DANA, 2,
                Phase.DIAGNOSE, Duration.ofHours(25), REASON, null, DANA))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> cases.open("OPS-91", REASON,
                List.of("transform"), java.util.stream.LongStream.range(0,
                        DebugCases.MAX_ITEMS + 1).mapToObj(seq ->
                                new DebugCases.Item(item, seq)).toList(),
                DANA)).isInstanceOf(AdminArgs.UsageException.class);
    }

    /**
     * Waived for a case by the security official, the diagnoser may
     * verify, as at a buyer too small to have two qualified people; the
     * waiver is in the case.
     */
    @Test
    void waivedTheDiagnoserMayVerify()
    {
        DebugCases.Case opened = openCase();
        cases.decide(opened.id(), true, SAM);
        DebugCases.Grant diagnose = cases.request(opened.id(), DANA, 2,
                Phase.DIAGNOSE, Duration.ofHours(8), REASON, null, DANA);
        cases.decide(opened.id(), diagnose.id(), true, SAM);
        cases.revoke(opened.id(), diagnose.id(), SAM);

        DebugCases.Case waived = cases.waive(opened.id(),
                DebugCases.SEPARATE_VERIFIER, REASON, SAM);
        assertThat(waived.waivers()).singleElement().satisfies(waiver ->
        {
            assertThat(waiver.by()).isEqualTo(SAM);
            assertThat(waiver.reason()).isEqualTo(REASON);
        });
        refused(() -> cases.waive(opened.id(), DebugCases.SEPARATE_VERIFIER,
                REASON, RAY), "waived-already");
        DebugCases.Grant verify = cases.request(opened.id(), DANA, 1,
                Phase.VERIFY, Duration.ofHours(2), REASON, null, DANA);
        assertThat(cases.decide(opened.id(), verify.id(), true, SAM)
                .state()).isEqualTo(DebugCases.GrantState.ACTIVE);
    }

    /**
     * What runs out ends on its own, audited once: a grant past its
     * length, a request not approved in time, and a case whose review
     * fell due, which gives no grant until it is reviewed.
     *
     * @throws SQLException if the times can't be moved
     */
    @Test
    void endsWhatRanOutAndHoldsAnOverdueCase() throws SQLException
    {
        DebugCases.Case opened = openCase();
        cases.decide(opened.id(), true, SAM);
        DebugCases.Grant ran = cases.request(opened.id(), DANA, 2,
                Phase.DIAGNOSE, Duration.ofHours(1), REASON, null, DANA);
        cases.decide(opened.id(), ran.id(), true, SAM);
        DebugCases.Grant waiting = cases.request(opened.id(), VERA, 1,
                Phase.VERIFY, Duration.ofHours(1), REASON, null, VERA);
        execute("UPDATE " + schema + ".sdh_debug_grants SET until = now() -"
                + " interval '1 minute' WHERE id = '" + ran.id() + "'");
        execute("UPDATE " + schema + ".sdh_debug_grants SET approve_by ="
                + " now() - interval '1 minute' WHERE id = '" + waiting.id()
                + "'");
        execute("UPDATE " + schema + ".sdh_debug_cases SET review_due ="
                + " now() - interval '1 minute' WHERE id = '" + opened.id()
                + "'");
        assertThat(cases.active(opened.id(), DANA, 1, item, null)).isEmpty();
        refused(() -> cases.request(opened.id(), RAY, 1, Phase.DIAGNOSE,
                Duration.ofHours(1), REASON, null, RAY), "review-overdue");

        cases.sweep();
        cases.sweep();
        assertThat(cases.grants(opened.id())).extracting(
                DebugCases.Grant::state).containsExactly(
                        DebugCases.GrantState.EXPIRED,
                        DebugCases.GrantState.LAPSED);
        assertThat(audit.all("debug.grant_expired")).singleElement()
                .satisfies(event -> assertThat(event)
                        .containsEntry("sdh.grant_id", ran.id().toString())
                        .containsEntry("sdh.grantee", DANA));
        assertThat(audit.all("debug.grant_lapsed")).hasSize(1);
        assertThat(audit.all("debug.case_review_overdue")).singleElement()
                .satisfies(event -> assertThat(event).containsEntry(
                        "sdh.case_id", opened.id().toString()));
        assertThat(cases.find(opened.id()).orElseThrow().overdue()).isTrue();

        DebugCases.Case reviewed = cases.review(opened.id(), SAM);
        assertThat(reviewed.overdue()).isFalse();
        assertThat(reviewed.reviewedBy()).isEqualTo(SAM);
        assertThat(cases.request(opened.id(), RAY, 1, Phase.DIAGNOSE,
                Duration.ofHours(1), REASON, null, RAY).state()).isEqualTo(
                        DebugCases.GrantState.AWAITING_APPROVAL);
    }

    /**
     * Opens a case over the test's item, by the debugger.
     *
     * @return it
     */
    private DebugCases.Case openCase()
    {
        return cases.open("OPS-91", REASON, List.of("convert", "transform"),
                List.of(new DebugCases.Item(item, null)), DANA);
    }

    /**
     * Checks that something is refused with a code.
     *
     * @param call the call
     * @param code the refusal's code
     */
    private static void refused(ThrowingCallable call, String code)
    {
        assertThatThrownBy(call).isInstanceOfSatisfying(Refusal.class,
                refusal -> assertThat(refusal.code()).isEqualTo(code));
    }

    /**
     * Runs a statement on the database, to move a time.
     *
     * @param sql the statement
     * @throws SQLException if it fails
     */
    private void execute(String sql) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        sql))
        {
            statement.executeUpdate();
        }
    }
}
