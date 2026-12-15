/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * Tests how {@link DeliveryCommands} reads a loader's receipts.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DeliveryCommandsTest
{
    /** Receipts are read one a line; a blank line is skipped. */
    @Test
    void readsReceiptsOneALine()
    {
        assertThat(DeliveryCommands.DeliveredCommand.receipts(input(
                "r1 accepted 201\n\nr2 rejected 422\n")))
                .containsExactly(
                        new AccountingReceipts.Receipt("r1", true, 201),
                        new AccountingReceipts.Receipt("r2", false, 422));
    }

    /** A line that isn't a receipt, or none at all, is refused. */
    @Test
    void refusesWhatIsntAReceipt()
    {
        for (String wrong : new String[] {"r1 delivered 201\n",
                "r1 accepted\n", "r1 accepted 7\n", "\n"})
        {
            assertThatThrownBy(() -> DeliveryCommands.DeliveredCommand
                    .receipts(input(wrong)))
                    .isInstanceOf(AdminArgs.UsageException.class);
        }
    }

    /**
     * Standard input holding some text.
     *
     * @param text the text
     * @return the input
     */
    private static ByteArrayInputStream input(String text)
    {
        return new ByteArrayInputStream(
                text.getBytes(StandardCharsets.US_ASCII));
    }
}
