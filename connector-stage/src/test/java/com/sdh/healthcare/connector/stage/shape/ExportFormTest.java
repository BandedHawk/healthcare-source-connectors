/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link ExportForm}: tier 0x is the tier 0 view, marked, with the
 * sign-off's reference (DEBUG-ACCESS.md §5.2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ExportFormTest
{

    /** Creates the test. */
    ExportFormTest()
    {
    }

    /**
     * A record's view and a sum each keep all they held, marked 0x with
     * the reference, and still parse as one object.
     */
    @Test
    void marksAViewWithItsSignOff()
    {
        byte[] view = RecordShape.of("<doc><n>Synthetica</n></doc>"
                .getBytes(StandardCharsets.UTF_8)).toJson();
        String tierZero = new String(view, StandardCharsets.UTF_8);
        String form = new String(ExportForm.of(view, "PO-2026/14"),
                StandardCharsets.UTF_8);
        assertThat(form).isEqualTo("{\"tier\":\"0x\",\"signOff\":"
                + "\"PO-2026/14\"," + tierZero.substring(
                        "{\"tier\":0,".length()));
        assertThat(form).doesNotContain("Synthetica");
    }

    /**
     * Only a tier 0 view is made into the form, and only with a plain
     * reference: a name, a blank or quotes are refused.
     */
    @Test
    void refusesWhatIsNotTierZeroOrAPlainReference()
    {
        byte[] view = "{\"tier\":0,\"x\":1}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> ExportForm.of("{\"tier\":1,\"x\":1}"
                .getBytes(StandardCharsets.UTF_8), "PO-1"))
                .isInstanceOf(IllegalArgumentException.class);
        for (String wrong : new String[] {"", " PO-1", "Dana Smith",
                "PO\"1", "-PO", "A".repeat(65)})
        {
            assertThatThrownBy(() -> ExportForm.of(view, wrong))
                    .as(wrong).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> ExportForm.signOff(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(ExportForm.signOff("BAA-7:sched.2")).isEqualTo(
                "BAA-7:sched.2");
    }
}
