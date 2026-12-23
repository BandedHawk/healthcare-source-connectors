/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static java.nio.charset.StandardCharsets.UTF_8;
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
import java.io.ByteArrayInputStream;
import java.util.List;
import java.util.Set;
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

    /**
     * The register's operations by hand read no record, need
     * {@code consent.manage}, and answer no scope or Consent (LOCKBOX.md
     * §6.2, LB6; the rematch, §6.11).
     */
    @Test
    void consentOperationsNeedConsentManage()
    {
        List<AdminCommand<RecordStageAdmin<RecordStageSettings>>> consents =
                ConsentCommands.all();

        assertThat(consents).extracting(AdminCommand::name).containsExactly(
                "restrictions", "restriction-add", "restriction-withdraw",
                "restriction-rematch", "consent-feed");
        assertThat(consents).allSatisfy(each -> {
            Operation<?, ?, ?> operation = (Operation<?, ?, ?>) each;
            assertThat(operation.permission())
                    .isEqualTo(Permission.CONSENT_MANAGE);
            assertThat(operation.lockbox())
                    .isEqualTo(Operation.Lockbox.NO_RECORD_CONTENT);
        });
        assertThat(RecordStageAdmin.commands()).extracting(
                AdminCommand::name).contains("restriction-add");
    }

    /**
     * {@code restriction-add} reads its Consent only when it runs: the CLI
     * binds a command once to check its rules and again to run it, and
     * standard input can be read only once.
     *
     * @throws Exception never
     */
    @Test
    void aConsentIsReadOnlyWhenItRuns() throws Exception
    {
        byte[] consent = "{}".getBytes(UTF_8);
        AdminArgs arguments = AdminArgs.parse(List.of("restriction-add"),
                Set.of()).withInput(new ByteArrayInputStream(consent));
        ConsentCommands.AddRestriction<RecordStageSettings> command =
                new ConsentCommands.AddRestriction<>();

        command.bind(arguments, null);

        assertThat(command.bind(arguments, null).get())
                .isEqualTo(consent);
    }
}
