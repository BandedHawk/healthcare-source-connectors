/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

/**
 * The lockbox holds back the whole record from this reader (LOCKBOX.md
 * §6.4, §6.5): a person's restriction covers all of it, or it is closed
 * (Part 2, or blocked at its source) and no consent opens it to this
 * reader. For a reader set to the {@code PHIPA} notice it is the notice
 * that something was held back, and it says no more: not what, nor why. A
 * reader set to {@code NONE} gets {@link RecordNotFoundException} instead.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public class RecordRestrictedException extends RuntimeException
{

    /** For serialization. */
    private static final long serialVersionUID = 1L;

    /**
     * Creates the exception.
     */
    public RecordRestrictedException()
    {
        super("The record is restricted");
    }
}
