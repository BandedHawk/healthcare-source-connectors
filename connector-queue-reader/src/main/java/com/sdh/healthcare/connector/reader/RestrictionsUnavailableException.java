/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

/**
 * The restrictions register can't be read, so no record is opened (fail
 * closed, LOCKBOX.md L8): a leaked restricted record can't be undone, a
 * delayed read can. Retry later; the runbooks treat it as an availability
 * incident.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public class RestrictionsUnavailableException extends RuntimeException
{

    /** For serialization. */
    private static final long serialVersionUID = 1L;

    /**
     * Creates the exception.
     *
     * @param cause why the register couldn't be read
     */
    public RestrictionsUnavailableException(Throwable cause)
    {
        super("The restrictions register can't be read", cause);
    }
}
