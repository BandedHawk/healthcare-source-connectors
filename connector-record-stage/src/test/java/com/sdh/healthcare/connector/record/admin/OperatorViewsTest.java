/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.stage.admin.LockboxAdmin;
import org.junit.jupiter.api.Test;

/**
 * Every command of the record stages (convert, transform) that reads PHI
 * says how it stands to the lockbox (LOCKBOX.md §6.4, LB4): a view
 * added without asking fails here.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class OperatorViewsTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    OperatorViewsTest()
    {
    }

    /** Each command that reads PHI declares how it stands to the lockbox. */
    @Test
    void eachCommandThatReadsPhiDeclares()
    {
        assertThat(LockboxAdmin.undeclared(RecordStageAdmin.commands()))
                .isEmpty();
    }
}
