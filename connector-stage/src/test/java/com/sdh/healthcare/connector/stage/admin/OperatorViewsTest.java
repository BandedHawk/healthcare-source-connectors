/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.restrictions.RestrictedRecords;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Every shared command that reads PHI says how it stands to the lockbox
 * (LOCKBOX.md §6.4, LB4), and a view of a record a person's restriction
 * holds back is refused before it is read. Each stage's own test asks the
 * same of the commands it adds.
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

    /**
     * Each shared command that reads PHI declares how it stands to the
     * lockbox, and the person's own requests are the only ones let
     * through without asking that show a record.
     */
    @Test
    void eachSharedCommandThatReadsPhiDeclares()
    {
        List<AdminCommand<?>> commands = new ArrayList<>();
        commands.add(new PatientsCommand<>());
        commands.add(new AccessLogCommand<>());
        commands.add(new FindItemsCommand<>());
        commands.add(new ShapeCommand<>());
        commands.add(new LineageCommand<>());
        commands.add(new ReplayCommand<>());
        commands.add(new PatientsIndexCommand<>());
        commands.addAll(FailureCommands.all());
        commands.addAll(AccountingCommands.all());
        commands.addAll(DeliveryCommands.all());
        commands.addAll(KeyCommands.all());
        commands.addAll(DataCommands.all());
        commands.addAll(RestoreCommands.all());
        commands.addAll(AuditCommands.all());
        commands.addAll(ControlStateCommands.all());
        commands.addAll(SupportCommands.all());

        assertThat(LockboxAdmin.undeclared(commands)).isEmpty();
        assertThat(new PatientsCommand<>().lockbox())
                .isEqualTo(Operation.Lockbox.OWN_REQUEST);
        assertThat(new AccessLogCommand<>().lockbox())
                .isEqualTo(Operation.Lockbox.OWN_REQUEST);
        assertThat(new ShapeCommand<>().lockbox())
                .isEqualTo(Operation.Lockbox.ASKS);
        assertThat(new LineageCommand<>().lockbox())
                .isEqualTo(Operation.Lockbox.ASKS);
    }

    /** A command added that reads PHI without saying how fails the test. */
    @Test
    void aCommandThatDoesntSayIsFound()
    {
        assertThat(LockboxAdmin.undeclared(List.of(new Silent())))
                .containsExactly("silent");
    }

    /**
     * A record held back is refused before it is read, audited without
     * naming the restriction; one not held back passes; one an override
     * grant opens to the operator passes, audited with the grant.
     *
     * @throws Exception if the check fails
     */
    @Test
    void aHeldRecordIsRefused() throws Exception
    {
        UUID held = UUID.randomUUID();
        UUID overridden = UUID.randomUUID();
        LockboxAdmin context = new LockboxAdmin()
        {
            @Override
            public RestrictedRecords.Decision lockbox(UUID itemId, Long seq,
                    String principal)
            {
                if (overridden.equals(itemId))
                {
                    return new RestrictedRecords.Decision(false,
                            List.of("grant-1"));
                }
                return held.equals(itemId) && (seq == null || seq == 2L)
                        ? RestrictedRecords.Decision.HELD
                        : RestrictedRecords.Decision.OPEN;
            }
        };
        AuditRecord audit = new AuditRecord("operator");

        LockboxAdmin.refuseHeld(context, audit, UUID.randomUUID(), 2L);
        LockboxAdmin.refuseHeld(context, audit, held, 1L);
        assertThat(audit.fields().toStrings())
                .doesNotContainKey(Attr.OUTCOME.key());

        assertThatThrownBy(() -> LockboxAdmin.refuseHeld(context, audit,
                held, null)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("restriction holds");
        assertThat(audit.fields().toStrings())
                .containsEntry(Attr.OUTCOME.key(), "lockboxed");

        AuditRecord opened = new AuditRecord("operator");
        LockboxAdmin.refuseHeld(context, opened, overridden, null);
        assertThat(opened.fields().toStrings())
                .containsEntry(Attr.OVERRIDE_ID.key(), "grant-1")
                .doesNotContainKey(Attr.OUTCOME.key());
        assertThat(context.lockboxed(held, null)).isTrue();
    }

    /**
     * A record its source blocked is refused before it is read, whatever
     * grant the operator holds, and audited as one held back.
     *
     * @throws Exception if the check fails
     */
    @Test
    void aBlockedRecordIsRefused() throws Exception
    {
        LockboxAdmin context = new LockboxAdmin()
        {
            @Override
            public RestrictedRecords.Decision lockbox(UUID itemId, Long seq,
                    String principal)
            {
                return new RestrictedRecords.Decision(false,
                        List.of("grant-1"));
            }

            @Override
            public boolean sourceBlocked(UUID itemId, Long seq)
            {
                return seq == null || seq == 2L;
            }
        };
        LockboxAdmin.refuseHeld(context, new AuditRecord("operator"),
                UUID.randomUUID(), 1L);
        AuditRecord audit = new AuditRecord("operator");
        assertThatThrownBy(() -> LockboxAdmin.refuseHeld(context, audit,
                UUID.randomUUID(), 2L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("source blocked it");
        assertThat(audit.fields().toStrings())
                .containsEntry(Attr.OUTCOME.key(), "lockboxed");
    }

    /**
     * A stage with no register holds nothing back.
     *
     * @throws Exception if the check fails
     */
    @Test
    void noRegisterHoldsNothing() throws Exception
    {
        LockboxAdmin none = new LockboxAdmin()
        {
        };
        assertThat(none.lockboxed(UUID.randomUUID(), null)).isFalse();
    }

    /** A sealed command that says nothing of the lockbox. */
    private static final class Silent
            implements CliOperation<Object, Object, Object>
    {

        /** Creates it. */
        Silent()
        {
        }

        @Override
        public String name()
        {
            return "silent";
        }

        @Override
        public String usage()
        {
            return "silent";
        }

        @Override
        public Set<String> options()
        {
            return Set.of();
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Permission permission()
        {
            return Permission.PHI_EXPORT;
        }

        @Override
        public Kind kind()
        {
            return Kind.SEALED;
        }

        @Override
        public Object bind(AdminArgs arguments, Object context)
        {
            return null;
        }

        @Override
        public Object run(Object request, Object context,
                Invocation invocation)
        {
            return null;
        }

        @Override
        public void print(Object result, PrintStream out)
        {
        }
    }
}
