/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

/**
 * What came of a run of one of a stage's duties, as the counter {@code
 * sdh.duties.runs} keeps it (DESIGN.md (lw)).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum DutyResult
{
    /** It did its work. */
    OK,

    /** It failed, and is tried again at its next interval. */
    FAILED,

    /** It had to give way, as while an item is being written. */
    SKIPPED
}
