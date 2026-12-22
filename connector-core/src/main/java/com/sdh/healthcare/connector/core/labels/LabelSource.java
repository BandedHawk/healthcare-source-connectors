/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;

/**
 * Labels inferred from a record's content, such as a security labelling
 * service gives from its clinical codes (DS4P-TAGGING.md §5.3): the step
 * between the mapping, where the codes become standard ones, and the
 * floor of declared labels. None is built (§6): the step is empty unless
 * one is given.
 *
 * <p>What it gives is only added, by the floor's rule (T2): a code added,
 * a confidentiality raised, nothing the sender or the configuration set
 * ever removed or lowered. The floor applies after it, so the configured
 * labels stay the minimum whatever it says. A source that can't answer
 * for a record throws, and the record fails with its batch's failures and
 * is kept in the fail store, so nothing reaches gold labelled only by what
 * it would have missed.
 *
 * <p>Called from several threads at once. Must never log a record's
 * content.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@FunctionalInterface
public interface LabelSource
{

    /**
     * The labels inferred for a record's resources.
     *
     * @param output the record's output, a FHIR Bundle or one resource: a
     *               copy, so what is done to it is lost
     * @return labels to add, by the resource's place: its entry's index in
     *         a Bundle, 0 for a lone resource; a resource not given gets
     *         none. Declarations and reasons are ignored
     * @throws RuntimeException if it can't answer for the record, which
     *                          then fails
     */
    Map<Integer, Labels> infer(JsonNode output);
}
