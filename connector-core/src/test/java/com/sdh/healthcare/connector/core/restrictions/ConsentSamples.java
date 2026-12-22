/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Consents the profile takes, for other modules' tests (the consent feed,
 * LB6).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ConsentSamples
{

    /** Not created: a holder of samples. */
    private ConsentSamples()
    {
    }

    /**
     * A PHIPA lockbox Consent the profile takes, as
     * {@code ConsentProfileTest} has it, under its own identifier.
     *
     * @param value its identifier's value, under {@code urn:ietf:rfc:3986}
     * @return it
     */
    public static ObjectNode lockbox(String value)
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        ((ObjectNode) consent.path("identifier").get(0)).put("value", value);
        return consent;
    }
}
