/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link StatedLocation}: with a data boundary set, where someone
 * will see data must be stated, and what allows it if that is outside
 * (DATA-BOUNDARY.md, R6).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StatedLocationTest
{

    /** Canada, with a site the operator declared there. */
    private static final Map<String, String> CANADA = Map.of(
            "sdh.compliance.boundary", "CA",
            "sdh.compliance.locations", "toronto-dc=CA");

    /** Creates the tests; JUnit runs each test on a new instance. */
    StatedLocationTest()
    {
    }

    /** Inside: the country, a region of it, or a declared site. */
    @Test
    void takesALocationInside()
    {
        assertThat(stated(CANADA, "ca", null)).isEqualTo(
                new StatedLocation("CA", "CA", "inside", null));
        assertThat(stated(CANADA, "ca-central-1", null).standing())
                .isEqualTo("inside");
        assertThat(stated(CANADA, "toronto-dc", null).country())
                .isEqualTo("CA");
    }

    /** Outside it needs a basis; unstated or unknown, it is refused. */
    @Test
    void needsABasisOutsideAndALocationAlways()
    {
        assertThat(stated(CANADA, "US", "TIA-2026-7")).isEqualTo(
                new StatedLocation("US", "US", "outside", "TIA-2026-7"));
        refused(CANADA, "US", null, "location-basis is required");
        refused(CANADA, null, null, "where is required");
        refused(CANADA, "Dana's house", null, "two-letter code");
        refused(CANADA, "US", "see <a>", "must be a reference");
    }

    /** With no boundary, a location may be given, and is recorded. */
    @Test
    void asksForNothingWithNoBoundary()
    {
        assertThat(stated(Map.of(), null, null)).isNull();
        assertThat(stated(Map.of(), "US", null).standing())
                .isEqualTo("no-boundary");
        refused(Map.of(), null, "TIA-1", "goes with");
    }

    /**
     * What a request states.
     *
     * @param settings the settings in force
     * @param location the location; null for none
     * @param basis    its basis; null for none
     * @return it
     */
    private static StatedLocation stated(Map<String, String> settings,
            String location, String basis)
    {
        List<String> args = new ArrayList<>(List.of("shape"));
        if (location != null)
        {
            args.addAll(List.of("--where", location));
        }
        if (basis != null)
        {
            args.addAll(List.of("--location-basis", basis));
        }
        return StatedLocation.of(AdminArgs.parse(args, Set.of())
                .withBoundary(settings), "where");
    }

    /**
     * Checks that a request is refused.
     *
     * @param settings the settings in force
     * @param location the location; null for none
     * @param basis    its basis; null for none
     * @param why      a part of the refusal
     */
    private static void refused(Map<String, String> settings,
            String location, String basis, String why)
    {
        assertThatThrownBy(() -> stated(settings, location, basis))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining(why);
    }
}
