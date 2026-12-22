/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link RestrictionCheck} on PostgreSQL, through a login holding
 * only the restrictions reader role: a resolving version is decided as
 * though active, a deny must hold back what it covers and nothing else, a
 * permit must open what it covers and nothing else (LOCKBOX.md §6.3, LB2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RestrictionCheckTest
{

    /** The v3 ActReason system and its bar, as the register keeps it. */
    static final String AR =
            "http://terminology.hl7.org/CodeSystem/v3-ActReason|";

    /** The register and reader login, as the lockbox's tests make them. */
    final LockboxTest box = new LockboxTest();

    /** Creates the tests. */
    RestrictionCheckTest()
    {
    }

    /**
     * Makes the register and the reader login.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void register() throws Exception
    {
        box.register();
    }

    /**
     * Keeps a resolving version covering the lockbox tests' record.
     *
     * @param id    the restriction
     * @param kind  {@code deny} or {@code permit}
     * @param basis its basis
     * @param scope its scope
     * @throws Exception if it can't be kept
     */
    void resolving(String id, String kind, String basis, String scope)
            throws Exception
    {
        box.keep(id, RestrictionRegister.RESOLVING, kind, basis, scope,
                Lockbox.ALL, box.now.minus(Duration.ofHours(1)), null);
    }

    /**
     * Tests a version over the lockbox tests' record.
     *
     * @param id     the restriction
     * @param permit whether it permits
     * @param basis  its basis
     * @param scope  its scope
     * @param sample the records sampled
     * @return what the test found
     */
    RestrictionCheck.Result run(String id, boolean permit, String basis,
            String scope, List<String> sample)
    {
        return RestrictionCheck.run(box.readerLogin, box.schema, id, 1,
                permit, basis, scope, sample, box.now);
    }

    /**
     * A resolving deny for one purpose, decided as though active, holds
     * back the record it covers from a reader declaring that purpose, and
     * not a record it doesn't cover.
     *
     * @throws Exception if the register can't be written
     */
    @Test
    void passesADenyThatHoldsBackWhatItCovers() throws Exception
    {
        String scope = "{\"type\":\"deny\",\"purposes\":[\"" + AR
                + "HPAYMT\"],\"recipients\":["
                + LockboxTest.recipient(LockboxTest.OTHER) + "]}";
        resolving("r-1", "deny", "ontario-phipa", scope);

        RestrictionCheck.Result result = run("r-1", false, "ontario-phipa",
                scope, List.of(LockboxTest.RECORD));

        assertThat(result.ok()).isTrue();
        assertThat(result.sampled()).isEqualTo(1);
    }

    /**
     * A sampled record the register doesn't list for the version, as a
     * matching gone wrong would leave it, fails the test.
     *
     * @throws Exception if the register can't be written
     */
    @Test
    void failsWhenACoveredRecordIsNotHeldBack() throws Exception
    {
        String scope = "{\"type\":\"deny\"}";
        resolving("r-1", "deny", "ontario-phipa", scope);

        RestrictionCheck.Result result = run("r-1", false, "ontario-phipa",
                scope, List.of(LockboxTest.RECORD, "rec-not-listed"));

        assertThat(result.ok()).isFalse();
        assertThat(result.passed()).isEqualTo(1);
        assertThat(result.control()).isTrue();
    }

    /**
     * A permit is tested against a record closed as its basis closes
     * them: a Part 2 consent's as Part 2, a consent directive's as blocked
     * at its source. One listing no purpose opens nothing, and fails.
     *
     * @throws Exception if the register can't be written
     */
    @Test
    void testsAPermitAgainstWhatItsBasisCloses() throws Exception
    {
        String scope = "{\"type\":\"permit\",\"purposes\":[\"" + AR
                + "TREAT\"]}";
        resolving("p-part2", "permit", Lockbox.PART2_CONSENT, scope);

        assertThat(run("p-part2", true, Lockbox.PART2_CONSENT, scope,
                List.of(LockboxTest.RECORD)).ok()).isTrue();

        box.keep("rec-2", "p-directive", RestrictionRegister.RESOLVING,
                "permit", Lockbox.CONSENT_DIRECTIVE, scope, Lockbox.ALL,
                box.now.minus(Duration.ofHours(1)), null);
        assertThat(run("p-directive", true, Lockbox.CONSENT_DIRECTIVE,
                scope, List.of("rec-2")).ok()).isTrue();

        String none = "{\"type\":\"permit\"}";
        box.keep("rec-3", "p-none", RestrictionRegister.RESOLVING, "permit",
                Lockbox.CONSENT_DIRECTIVE, none, Lockbox.ALL,
                box.now.minus(Duration.ofHours(1)), null);
        assertThat(run("p-none", true, Lockbox.CONSENT_DIRECTIVE, none,
                List.of("rec-3")).ok()).isFalse();
    }
}
