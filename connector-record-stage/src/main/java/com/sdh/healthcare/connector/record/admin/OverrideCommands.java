/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.core.restrictions.OverrideGround;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.Answering;
import com.sdh.healthcare.connector.stage.admin.Answers;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.Caller;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.Permission;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The lockbox's override grants, at the transform stage, which holds the
 * register (LOCKBOX.md §6.6, L7, LB5): asked for, approved or refused,
 * revoked, listed and reviewed. Through the control API only, where the
 * caller is proved and, for a grant on one person's word, has just signed
 * in again; the CLI's operator is only asserted. No event names the
 * person a restriction protects.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class OverrideCommands
{

    /** The most a reason may be, in bytes. */
    private static final int MAX_REASON = 500;

    /** A grantee's name: a principal, or a reader's identifier. */
    private static final Pattern NAME =
            Pattern.compile("[^\\p{Cntrl}]{1,256}");

    /** Not created: a holder of the operations. */
    private OverrideCommands()
    {
    }

    /**
     * The operations.
     *
     * @param <P> the stage's settings
     * @return them
     */
    static <P extends RecordStageSettings>
            List<AdminCommand<RecordStageAdmin<P>>> all()
    {
        return List.of(new ListOverrides<>(), new RequestOverride<>(),
                new DecideOverride<>(true), new DecideOverride<>(false),
                new RevokeOverride<>(), new ReviewOverride<>());
    }

    /**
     * Refuses a run from the CLI, whose operator is only asserted.
     *
     * @param invocation the run
     * @throws AdminArgs.UsageException if it is the CLI's
     */
    static void controlApiOnly(Invocation invocation)
    {
        if (invocation.caller().auth() == Caller.Auth.CLI)
        {
            throw new AdminArgs.UsageException("Override grants are made"
                    + " and decided through the control API only, where"
                    + " the caller is proved (LOCKBOX.md §6.6)");
        }
    }

    /**
     * A grant's answer: who holds it, for what, its ground and state;
     * never the person.
     *
     * @param grant the grant
     * @return its fields
     */
    static Map<String, Object> answer(RestrictionOverrides.Override grant)
    {
        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("id", grant.id().toString());
        answer.put("restriction", grant.restrictionId());
        answer.put("records", grant.records());
        answer.put("granteeKind", grant.grantee().wire());
        answer.put("grantee", grant.name());
        answer.put("ground", grant.ground().wire());
        answer.put("basis", grant.basis());
        answer.put("consentFrom", grant.consentFrom());
        answer.put("minutes", grant.length().toMinutes());
        answer.put("reason", grant.reason());
        answer.put("state", grant.state().wire());
        answer.put("requestedBy", grant.requestedBy());
        answer.put("requestedAt", text(grant.requestedAt()));
        answer.put("decidedBy", grant.decidedBy());
        answer.put("decidedAt", text(grant.decidedAt()));
        answer.put("until", text(grant.until()));
        answer.put("endedBy", grant.endedBy());
        answer.put("endedAt", text(grant.endedAt()));
        answer.put("reviewedBy", grant.reviewedBy());
        answer.put("reviewedAt", text(grant.reviewedAt()));
        return answer;
    }

    /**
     * A time as text.
     *
     * @param at the time
     * @return its ISO form; null for none
     */
    private static String text(Instant at)
    {
        return at == null ? null : at.toString();
    }

    /**
     * Adds a grant's fields to an audit event, and, once it is in force,
     * emits {@code restriction.overridden} for the custodian's privacy
     * official (L7): no patient named.
     *
     * @param audit the operation's audit record
     * @param grant the grant
     */
    static void audit(AuditRecord audit, RestrictionOverrides.Override grant)
    {
        audit.add(Attr.OVERRIDE_ID, grant.id());
        audit.add(Attr.GROUND, grant.ground().wire());
        audit.add(Attr.GRANTEE_KIND, grant.grantee().wire());
        audit.add(Attr.GRANTEE, grant.name());
        audit.add(Attr.STATE, grant.state().wire());
        if (grant.state() == RestrictionOverrides.State.ACTIVE)
        {
            Fields fields = Fields.of(Attr.OVERRIDE_ID, grant.id())
                    .with(Attr.GROUND, grant.ground().wire())
                    .with(Attr.GRANTEE_KIND, grant.grantee().wire())
                    .with(Attr.GRANTEE, grant.name())
                    .with(Attr.MINUTES, grant.length().toMinutes())
                    .with(Attr.OPERATOR, grant.decidedBy());
            if (grant.basis() != null)
            {
                fields = fields.with(Attr.BASIS, grant.basis());
            }
            if (grant.consentFrom() != null)
            {
                fields = fields.with(Attr.CONSENT_FROM, grant.consentFrom());
            }
            Telemetry.get().auditWarn("restriction.overridden", fields);
            Telemetry.get().restrictionOverridden(grant.ground().wire());
        }
    }

    /**
     * Tells that a grant has ended, early or at its time.
     *
     * @param grant the grant
     * @param how   {@code revoked} or {@code expired}
     */
    static void ended(RestrictionOverrides.Override grant, String how)
    {
        Telemetry.get().audit("restriction.override_ended", Fields.of(
                Attr.OVERRIDE_ID, grant.id()).with(Attr.OUTCOME, how)
                .with(Attr.GROUND, grant.ground().wire()));
    }

    /**
     * A grant's ID, from its path.
     *
     * @param arguments the arguments
     * @return the ID
     * @throws AdminArgs.UsageException if it isn't one
     */
    static UUID id(AdminArgs arguments)
    {
        try
        {
            return UUID.fromString(arguments.required("override"));
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("overrideId must be a UUID");
        }
    }

    /**
     * An operation on the grants.
     *
     * @param <P> the stage's settings
     * @param <Q> what it is asked
     * @param <R> what it gives
     */
    abstract static class Base<P extends RecordStageSettings, Q, R>
            implements CliOperation<RecordStageAdmin<P>, Q, R>, Answering<R>
    {

        /** Its name. */
        private final String name;

        /** How it is asked. */
        private final String usage;

        /** Its options. */
        private final Set<String> options;

        /** The permission it needs. */
        private final Permission permission;

        /**
         * Names it.
         *
         * @param name       its name
         * @param usage      how it is asked
         * @param options    its options
         * @param permission the permission it needs
         */
        Base(String name, String usage, Set<String> options,
                Permission permission)
        {
            this.name = name;
            this.usage = usage;
            this.options = options;
            this.permission = permission;
        }

        @Override
        public String name()
        {
            return name;
        }

        @Override
        public String usage()
        {
            return usage;
        }

        @Override
        public Set<String> options()
        {
            return options;
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Permission permission()
        {
            return permission;
        }

        @Override
        public Kind kind()
        {
            return Kind.ACTION;
        }

        @Override
        public Lockbox lockbox()
        {
            // Reads no record: it says who may.
            return Lockbox.NO_RECORD_CONTENT;
        }
    }

    /**
     * An operation that gives one grant.
     *
     * @param <P> the stage's settings
     * @param <Q> what it is asked
     */
    abstract static class One<P extends RecordStageSettings, Q>
            extends Base<P, Q, RestrictionOverrides.Override>
    {

        /**
         * Names it.
         *
         * @param name       its name
         * @param usage      how it is asked
         * @param options    its options
         * @param permission the permission it needs
         */
        One(String name, String usage, Set<String> options,
                Permission permission)
        {
            super(name, usage, options, permission);
        }

        @Override
        public Map<String, Object> answer(
                RestrictionOverrides.Override grant)
        {
            return OverrideCommands.answer(grant);
        }

        @Override
        public void print(RestrictionOverrides.Override grant,
                PrintStream out)
        {
            out.println(grant.id() + " " + grant.state().wire());
        }
    }

    /**
     * {@code overrides}: the grants, newest first, or the custodian's
     * review list.
     *
     * @param <P> the stage's settings
     */
    static final class ListOverrides<P extends RecordStageSettings>
            extends Base<P, ListOverrides.Request,
                    List<RestrictionOverrides.Override>>
    {

        /**
         * What is asked.
         *
         * @param unreviewed only the review list
         * @param limit      the most to list
         */
        record Request(boolean unreviewed, int limit)
        {
        }

        /** Created by {@link OverrideCommands#all()}. */
        ListOverrides()
        {
            super("overrides", "GET /restriction-overrides?unreviewed=true"
                    + "&limit=n", Set.of("unreviewed", "limit"),
                    Permission.RESTRICTION_REVIEW);
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public Request bind(AdminArgs arguments,
                RecordStageAdmin<P> context)
        {
            try
            {
                return new Request(arguments.option("unreviewed")
                        .map(Boolean::parseBoolean).orElse(false),
                        arguments.option("limit").map(Integer::parseInt)
                                .orElse(100));
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("limit must be a number");
            }
        }

        @Override
        public List<RestrictionOverrides.Override> run(Request request,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            controlApiOnly(invocation);
            List<RestrictionOverrides.Override> found = context.overrides()
                    .list(request.unreviewed(), request.limit());
            invocation.audit().add(Attr.COUNT, found.size());
            return found;
        }

        @Override
        public Map<String, Object> answer(
                List<RestrictionOverrides.Override> found)
        {
            return Answers.object("overrides", Answers.list(found,
                    OverrideCommands::answer));
        }

        @Override
        public void print(List<RestrictionOverrides.Override> found,
                PrintStream out)
        {
            for (RestrictionOverrides.Override each : found)
            {
                out.println(each.id() + " " + each.ground().wire() + " "
                        + each.state().wire());
            }
        }
    }

    /**
     * {@code override-request}: asks for a grant.
     *
     * @param <P> the stage's settings
     */
    static final class RequestOverride<P extends RecordStageSettings>
            extends One<P, RestrictionOverrides.Request>
    {

        /** Created by {@link OverrideCommands#all()}. */
        RequestOverride()
        {
            super("override-request", "POST /restriction-overrides"
                    + " {restriction | records, granteeKind, grantee,"
                    + " ground, minutes, consentFrom, reason}",
                    Set.of("restriction", "records", "grantee-kind",
                            "grantee", "ground", "minutes", "consent-from"),
                    Permission.RESTRICTION_OVERRIDE);
        }

        @Override
        public RestrictionOverrides.Request bind(AdminArgs arguments,
                RecordStageAdmin<P> context)
        {
            String grantee = arguments.required("grantee");
            if (!NAME.matcher(grantee).matches())
            {
                throw new AdminArgs.UsageException("grantee must be 1 to"
                        + " 256 characters, none a control character");
            }
            List<String> records = arguments.option("records")
                    .map(text -> Arrays.stream(text.split(","))
                            .map(String::strip)
                            .filter(each -> !each.isEmpty()).toList())
                    .orElse(List.of());
            try
            {
                OverrideGround ground = OverrideGround.of(
                        arguments.required("ground"));
                Duration length = Duration.ofMinutes(Long.parseLong(
                        arguments.required("minutes")));
                return new RestrictionOverrides.Request(arguments.option(
                        "restriction").orElse(null), records,
                        RestrictionOverrides.Grantee.of(arguments.required(
                                "grantee-kind")), grantee, ground,
                        arguments.option("consent-from").orElse(null),
                        length, reason(arguments));
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("minutes must be a"
                        + " number");
            }
            catch (IllegalArgumentException wrong)
            {
                throw new AdminArgs.UsageException(wrong.getMessage());
            }
        }

        @Override
        public RestrictionOverrides.Override run(
                RestrictionOverrides.Request request,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            controlApiOnly(invocation);
            AuditRecord audit = invocation.audit();
            audit.add(Attr.GROUND, request.ground().wire());
            audit.add(Attr.GRANTEE_KIND, request.grantee().wire());
            RestrictionOverrides.Override grant;
            try
            {
                grant = context.overrides().request(request,
                        invocation.principal(), invocation.caller()
                                .signedInAgain(Instant.now()));
            }
            catch (IllegalArgumentException refused)
            {
                throw new AdminArgs.UsageException(refused.getMessage());
            }
            audit(audit, grant);
            context.journalLockbox();
            return grant;
        }

        /**
         * The reason, from the body.
         *
         * @param arguments the arguments
         * @return it
         * @throws AdminArgs.UsageException if there is none
         */
        private static String reason(AdminArgs arguments)
        {
            try
            {
                String reason = new String(FailureCommands.input(
                        arguments.input(() -> new ByteArrayInputStream(
                                new byte[0])), MAX_REASON, "reason"), UTF_8)
                        .strip();
                if (reason.isEmpty())
                {
                    throw new AdminArgs.UsageException("A reason is"
                            + " required");
                }
                return reason;
            }
            catch (IOException unread)
            {
                throw new UncheckedIOException(unread);
            }
        }
    }

    /**
     * {@code override-approve} and {@code override-reject}: a second
     * person decides a grant waiting for them.
     *
     * @param <P> the stage's settings
     */
    static final class DecideOverride<P extends RecordStageSettings>
            extends One<P, UUID>
    {

        /** Whether it approves. */
        private final boolean approve;

        /**
         * Created by {@link OverrideCommands#all()}.
         *
         * @param approve true to approve, false to refuse
         */
        DecideOverride(boolean approve)
        {
            super(approve ? "override-approve" : "override-reject",
                    "POST /restriction-overrides/{overrideId}/"
                            + (approve ? "approve" : "reject"),
                    Set.of("override"), Permission.RESTRICTION_REVIEW);
            this.approve = approve;
        }

        @Override
        public UUID bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            return id(arguments);
        }

        @Override
        public RestrictionOverrides.Override run(UUID id,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            controlApiOnly(invocation);
            RestrictionOverrides.Override grant;
            try
            {
                grant = context.overrides().decide(id, approve,
                        invocation.principal());
            }
            catch (IllegalArgumentException refused)
            {
                throw new AdminArgs.UsageException(refused.getMessage());
            }
            audit(invocation.audit(), grant);
            context.journalLockbox();
            return grant;
        }
    }

    /**
     * {@code override-revoke}: ends a grant in force early.
     *
     * @param <P> the stage's settings
     */
    static final class RevokeOverride<P extends RecordStageSettings>
            extends One<P, UUID>
    {

        /** Created by {@link OverrideCommands#all()}. */
        RevokeOverride()
        {
            super("override-revoke", "POST /restriction-overrides/"
                    + "{overrideId}/revoke", Set.of("override"),
                    Permission.RESTRICTION_REVIEW);
        }

        @Override
        public UUID bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            return id(arguments);
        }

        @Override
        public RestrictionOverrides.Override run(UUID id,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            controlApiOnly(invocation);
            RestrictionOverrides.Override grant;
            try
            {
                grant = context.overrides().revoke(id,
                        invocation.principal());
            }
            catch (IllegalArgumentException refused)
            {
                throw new AdminArgs.UsageException(refused.getMessage());
            }
            invocation.audit().add(Attr.OVERRIDE_ID, grant.id());
            ended(grant, "revoked");
            context.journalLockbox();
            return grant;
        }
    }

    /**
     * {@code override-review}: records a grant's review afterwards.
     *
     * @param <P> the stage's settings
     */
    static final class ReviewOverride<P extends RecordStageSettings>
            extends One<P, UUID>
    {

        /** Created by {@link OverrideCommands#all()}. */
        ReviewOverride()
        {
            super("override-review", "POST /restriction-overrides/"
                    + "{overrideId}/review", Set.of("override"),
                    Permission.RESTRICTION_REVIEW);
        }

        @Override
        public UUID bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            return id(arguments);
        }

        @Override
        public RestrictionOverrides.Override run(UUID id,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            controlApiOnly(invocation);
            RestrictionOverrides.Override grant;
            try
            {
                grant = context.overrides().review(id,
                        invocation.principal());
            }
            catch (IllegalArgumentException refused)
            {
                throw new AdminArgs.UsageException(refused.getMessage());
            }
            invocation.audit().add(Attr.OVERRIDE_ID, grant.id());
            context.journalLockbox();
            return grant;
        }
    }
}
