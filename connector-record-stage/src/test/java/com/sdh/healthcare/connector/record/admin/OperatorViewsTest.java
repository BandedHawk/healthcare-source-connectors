/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.Caller;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.LockboxAdmin;
import com.sdh.healthcare.connector.stage.admin.Operation;
import com.sdh.healthcare.connector.stage.admin.Permission;
import java.util.List;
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

    /**
     * The override grants' operations read no record, need the lockbox's
     * permissions, and refuse the CLI, whose operator is only asserted
     * (LOCKBOX.md §6.6).
     */
    @Test
    void overrideOperationsAreTheControlApisOnly()
    {
        List<AdminCommand<RecordStageAdmin<RecordStageSettings>>> grants =
                OverrideCommands.all();

        assertThat(grants).extracting(AdminCommand::name).containsExactly(
                "overrides", "override-request", "override-approve",
                "override-reject", "override-revoke", "override-review");
        List<Operation<?, ?, ?>> operations = grants.stream()
                .<Operation<?, ?, ?>>map(each -> (Operation<?, ?, ?>) each)
                .toList();
        assertThat(operations).allSatisfy(each -> assertThat(each
                .lockbox()).isEqualTo(Operation.Lockbox.NO_RECORD_CONTENT));
        assertThat(operations).extracting(Operation::permission)
                .containsOnly(Permission.RESTRICTION_OVERRIDE,
                        Permission.RESTRICTION_REVIEW);
        assertThat(RecordStageAdmin.commands()).extracting(
                AdminCommand::name).contains("override-request");
        assertThatThrownBy(() -> OverrideCommands.controlApiOnly(
                new Invocation(new Caller("alice", Caller.Auth.CLI), null,
                        null))).isInstanceOf(AdminArgs.UsageException.class);
        OverrideCommands.controlApiOnly(new Invocation(new Caller("alice",
                Caller.Auth.MTLS), null, null));
    }
}
