/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary;
import java.util.regex.Pattern;

/**
 * Where someone who will be shown the pipeline's data is, as the request
 * states it (DATA-BOUNDARY.md, B5, R6): a debug grant's grantee, or who
 * gets a tier 0x export. With a data boundary set, it must be stated,
 * and one outside the boundary needs its basis: the reference of the
 * assessment, contract or approval that allows it. It is recorded as
 * stated: nothing here proves where a person is.
 *
 * @param location the cloud region or country, as stated
 * @param country  its country
 * @param standing {@code inside} or {@code outside} the boundary, or
 *                 {@code no-boundary} if none is set
 * @param basis    what allows it; null if not given
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record StatedLocation(String location, String country,
        String standing, String basis)
{

    /** The option giving the basis. */
    public static final String BASIS_OPTION = "location-basis";

    /** A basis: a reference and a few words, never a document's text. */
    private static final Pattern BASIS =
            Pattern.compile("[A-Za-z0-9 .,:_#/-]{1,200}");

    /**
     * The location a request states.
     *
     * @param arguments the request's arguments
     * @param option    the option giving the location
     * @return it; null if none is stated and no boundary is set
     * @throws AdminArgs.UsageException if a boundary is set and none is
     *                                  stated, it isn't a region or
     *                                  country, or it is outside with no
     *                                  basis
     */
    public static StatedLocation of(AdminArgs arguments, String option)
    {
        String location = arguments.option(option).orElse(null);
        String basis = arguments.option(BASIS_OPTION).orElse(null);
        DataBoundary boundary = arguments.boundary();
        if (location == null)
        {
            if (boundary.set())
            {
                throw new AdminArgs.UsageException(option + " is required:"
                        + " this pipeline has a data boundary, so say which"
                        + " country or region they will be in");
            }
            if (basis != null)
            {
                throw new AdminArgs.UsageException(BASIS_OPTION + " goes"
                        + " with " + option);
            }
            return null;
        }
        if (basis != null && (basis.isBlank()
                || !BASIS.matcher(basis).matches()))
        {
            throw new AdminArgs.UsageException(BASIS_OPTION + " must be a"
                    + " reference: 1 to 200 letters, digits, spaces or"
                    + " . , : _ # / -");
        }
        DataBoundary.Location at = boundary.locate(location).orElseThrow(
                () -> new AdminArgs.UsageException(option + " must be a"
                        + " country's two-letter code, a cloud region, or a"
                        + " location this stage's settings declare"));
        String standing = !boundary.set() ? "no-boundary"
                : boundary.allows(at) ? "inside" : "outside";
        if ("outside".equals(standing) && basis == null)
        {
            throw new AdminArgs.UsageException(option + " is outside this"
                    + " pipeline's data boundary, so " + BASIS_OPTION
                    + " is required: the reference of what allows it");
        }
        return new StatedLocation(at.name(), at.country(), standing, basis);
    }

    /**
     * Adds a stated location to an audit event.
     *
     * @param audit  the event
     * @param stated the location; null for none
     */
    public static void audit(AuditRecord audit, StatedLocation stated)
    {
        if (stated != null)
        {
            audit.add(Attr.VIEWER_LOCATION, stated.location());
            audit.add(Attr.LOCATION_STANDING, stated.standing());
            if (stated.basis() != null)
            {
                audit.add(Attr.CROSSING_BASIS, stated.basis());
            }
        }
    }
}
