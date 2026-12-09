/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.regex.Pattern;

/**
 * Tier 0x: a tier 0 view in its export form, for use outside the buyer's
 * organization (DEBUG-ACCESS.md §5.2, build step DA4). The view's masks
 * already give what the form asks: no item ID or other link to the item,
 * lengths bucketed, facility OIDs masked, a record or item with a
 * restrictive security label refused or left out, and small counts
 * suppressed in a sum. The export form adds the reference of the buyer's
 * privacy official's sign-off of the form, and says it is tier 0x, so
 * whoever receives it can tell what was approved for them to hold.
 * <p>
 * The reference is the buyer's own, such as a record number in its
 * contract or privacy records; the signed form itself is kept there,
 * never in the product (docs/agreements/README.md).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ExportForm
{

    /**
     * A sign-off's reference: a letter or digit, then letters, digits and
     * {@code . _ : / -}, at most 64 in all.
     */
    public static final Pattern SIGN_OFF =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/-]{0,63}");

    /** How every tier 0 view begins. */
    private static final byte[] TIER_ZERO =
            "{\"tier\":0,".getBytes(StandardCharsets.UTF_8);

    /** Not made: static functions only. */
    private ExportForm()
    {
    }

    /**
     * Checks a sign-off's reference.
     *
     * @param reference the reference
     * @return it, as given
     * @throws IllegalArgumentException if it is missing or isn't a plain
     *                                  reference
     */
    public static String signOff(String reference)
    {
        if (reference == null || !SIGN_OFF.matcher(reference).matches())
        {
            throw new IllegalArgumentException("A sign-off's reference is a"
                    + " letter or digit, then letters, digits and . _ : / -,"
                    + " at most 64 in all: the buyer's record number, never"
                    + " a name");
        }
        return reference;
    }

    /**
     * A tier 0 view in its export form.
     *
     * @param tierZero the view's JSON, UTF-8, which is neither kept nor
     *                 changed
     * @param signOff  the sign-off's reference
     * @return the export form's JSON, UTF-8
     * @throws IllegalArgumentException if the view isn't tier 0, or the
     *                                  reference isn't plain
     */
    public static byte[] of(byte[] tierZero, String signOff)
    {
        signOff(signOff);
        if (tierZero.length < TIER_ZERO.length || !Arrays.equals(tierZero,
                0, TIER_ZERO.length, TIER_ZERO, 0, TIER_ZERO.length))
        {
            throw new IllegalArgumentException("Not a tier 0 view");
        }
        byte[] head = ("{\"tier\":\"0x\",\"signOff\":"
                + ShapeReport.quote(signOff) + ",")
                .getBytes(StandardCharsets.UTF_8);
        byte[] form = new byte[head.length + tierZero.length
                - TIER_ZERO.length];
        System.arraycopy(head, 0, form, 0, head.length);
        System.arraycopy(tierZero, TIER_ZERO.length, form, head.length,
                tierZero.length - TIER_ZERO.length);
        return form;
    }
}
