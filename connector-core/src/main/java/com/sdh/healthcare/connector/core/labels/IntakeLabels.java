/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.List;

/**
 * An intake's labels and its facilities' (DS4P-TAGGING.md §5.1).
 *
 * @param labels     the intake's own labels
 * @param facilities its facilities with labels of their own, in the order
 *                   configured
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record IntakeLabels(Labels labels, List<Facility> facilities)
{

    /**
     * Keeps the facilities unchangeable.
     *
     * @param labels     as in the record, above
     * @param facilities as in the record, above
     */
    public IntakeLabels
    {
        facilities = List.copyOf(facilities);
    }
}
