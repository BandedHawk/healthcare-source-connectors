/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.Answering;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.Permission;
import com.sdh.healthcare.connector.stage.admin.Refusal;
import com.sdh.healthcare.connector.stage.admin.StatedLocation;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The control API's own operations on debug cases and their grants
 * (DEBUG-ACCESS.md §6, §7, §9; build step DA5). They aren't the CLI's: a
 * case spans the pipeline's stages and needs the approvals the control API
 * records. Opening a case and asking for a grant need {@code
 * debug.request}; deciding, reviewing, waiving, revoking, attesting and
 * closing need {@code debug.approve}; reading the cases needs {@code
 * pipeline.view}, as they hold no PHI. Who may do which in a case is kept
 * by {@link DebugCases}, not here.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DebugCaseCommands
{

    /** A ticket: a reference to a change or incident, never free text. */
    private static final Pattern TICKET =
            Pattern.compile("[A-Za-z0-9._:/-]{1,64}");

    /** A principal's name: no control characters, at most 256. */
    private static final Pattern PRINCIPAL =
            Pattern.compile("[^\\p{Cntrl}]{1,256}");

    /** The most a reason read from the body may be, in bytes. */
    private static final int MAX_REASON = 1024;

    /** Not created: a holder of the operations. */
    private DebugCaseCommands()
    {
    }

    /**
     * The operations.
     *
     * @return each, by name
     */
    public static List<CliOperation<DebugCases, ?, ?>> all()
    {
        return List.of(new ListCases(), new ShowCase(), new OpenCase(),
                new DecideCase(true), new DecideCase(false),
                new ReviewCase(), new WaiveRule(), new CloseCase(),
                new RequestGrant(), new DecideGrant(true),
                new DecideGrant(false), new RevokeGrant(),
                new AttestGrant());
    }

    /**
     * A case and its grants, as one case is answered.
     *
     * @param found  the case
     * @param grants its grants
     */
    record CaseView(DebugCases.Case found, List<DebugCases.Grant> grants)
    {
    }

    /**
     * What names a case, or a grant in one.
     *
     * @param caseId  the case
     * @param grantId the grant; null for the case itself
     */
    record Target(UUID caseId, UUID grantId)
    {
    }

    /**
     * An ID, as given.
     *
     * @param name what it is
     * @param text the ID
     * @return it
     * @throws AdminArgs.UsageException if it isn't a UUID
     */
    static UUID id(String name, String text)
    {
        try
        {
            return UUID.fromString(text);
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException(name + " must be a UUID");
        }
    }

    /**
     * The reason the API gave as the command's input.
     *
     * @param arguments the arguments
     * @return it
     * @throws AdminArgs.UsageException if there is none
     */
    static String reason(AdminArgs arguments)
    {
        try
        {
            String reason = new String(FailureCommands.input(arguments.input(
                    () -> new ByteArrayInputStream(new byte[0])), MAX_REASON,
                    "reason"), UTF_8).strip();
            if (reason.isEmpty())
            {
                throw new AdminArgs.UsageException("A reason is required");
            }
            return reason;
        }
        catch (IOException unread)
        {
            throw new UncheckedIOException(unread);
        }
    }

    /**
     * A case's target, from its path.
     *
     * @param arguments the arguments
     * @param grant     whether a grant is named too
     * @return the target
     */
    static Target target(AdminArgs arguments, boolean grant)
    {
        return new Target(id("caseId", arguments.required("case")),
                grant ? id("grantId", arguments.required("grant")) : null);
    }

    /**
     * Adds a case's target to the audit.
     *
     * @param audit  the audit event
     * @param target what is named
     */
    static void audit(AuditRecord audit, Target target)
    {
        audit.add(Attr.CASE_ID, target.caseId());
        if (target.grantId() != null)
        {
            audit.add(Attr.GRANT_ID, target.grantId());
        }
    }

    /**
     * Adds a grant to the audit.
     *
     * @param audit the audit event
     * @param grant the grant
     */
    static void audit(AuditRecord audit, DebugCases.Grant grant)
    {
        audit.add(Attr.GRANTEE, grant.grantee());
        audit.add(Attr.TIER, grant.tier());
        audit.add(Attr.GRANT_PHASE, grant.phase().wire());
        audit.add(Attr.STATE, grant.state().wire());
        StatedLocation.audit(audit, grant.at());
    }

    /**
     * What every operation here has: its name, how it is asked, its
     * options and permission, and no flags.
     *
     * @param <Q> what it is asked
     * @param <R> what it gives
     */
    abstract static class Base<Q, R>
            implements CliOperation<DebugCases, Q, R>, Answering<R>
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
            return permission == Permission.PIPELINE_VIEW ? Kind.QUERY
                    : Kind.ACTION;
        }
    }

    /**
     * An operation that gives a case.
     *
     * @param <Q> what it is asked
     */
    abstract static class CaseResult<Q> extends Base<Q, DebugCases.Case>
    {

        /**
         * Names it.
         *
         * @param name       its name
         * @param usage      how it is asked
         * @param options    its options
         * @param permission the permission it needs
         */
        CaseResult(String name, String usage, Set<String> options,
                Permission permission)
        {
            super(name, usage, options, permission);
        }

        @Override
        public Map<String, Object> answer(DebugCases.Case found)
        {
            return DebugCases.answer(found);
        }

        @Override
        public void print(DebugCases.Case found, PrintStream out)
        {
            out.println(found.id() + " " + found.state().wire());
        }
    }

    /**
     * An operation that gives a grant.
     *
     * @param <Q> what it is asked
     */
    abstract static class GrantResult<Q> extends Base<Q, DebugCases.Grant>
    {

        /**
         * Names it.
         *
         * @param name       its name
         * @param usage      how it is asked
         * @param options    its options
         * @param permission the permission it needs
         */
        GrantResult(String name, String usage, Set<String> options,
                Permission permission)
        {
            super(name, usage, options, permission);
        }

        @Override
        public Map<String, Object> answer(DebugCases.Grant grant)
        {
            return DebugCases.answer(grant);
        }

        @Override
        public void print(DebugCases.Grant grant, PrintStream out)
        {
            out.println(grant.id() + " " + grant.state().wire());
        }
    }

    /**
     * {@code debug-cases}: the cases, newest first, or those in a state.
     */
    static final class ListCases extends Base<ListCases.Request,
            List<DebugCases.Case>>
    {

        /**
         * What is asked.
         *
         * @param state only those in this state; null for all
         * @param limit the most
         */
        record Request(DebugCases.CaseState state, int limit)
        {
        }

        /** Created by {@link #all()}. */
        ListCases()
        {
            super("debug-cases", "GET /debug-cases[?state=&limit=]",
                    Set.of("state", "limit"), Permission.PIPELINE_VIEW);
        }

        @Override
        public Request bind(AdminArgs arguments, DebugCases context)
        {
            int limit;
            try
            {
                limit = arguments.option("limit").map(Integer::parseInt)
                        .orElse(100);
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("limit must be a"
                        + " number");
            }
            if (limit < 1 || limit > DebugCases.MAX_LIST)
            {
                throw new AdminArgs.UsageException("limit must be 1 to "
                        + DebugCases.MAX_LIST);
            }
            return new Request(arguments.option("state")
                    .map(DebugCases.CaseState::of).orElse(null), limit);
        }

        @Override
        public List<DebugCases.Case> run(Request request,
                DebugCases context, Invocation invocation)
        {
            List<DebugCases.Case> found = context.list(request.state(),
                    request.limit());
            invocation.audit().add(Attr.COUNT, found.size());
            return found;
        }

        @Override
        public Map<String, Object> answer(List<DebugCases.Case> found)
        {
            List<Object> cases = new ArrayList<>();
            for (DebugCases.Case each : found)
            {
                Map<String, Object> answer = new LinkedHashMap<>(
                        DebugCases.answer(each));
                answer.remove("summary");
                cases.add(answer);
            }
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("cases", cases);
            return answer;
        }

        @Override
        public void print(List<DebugCases.Case> found, PrintStream out)
        {
            found.forEach(each -> out.println(each.id() + " "
                    + each.state().wire()));
        }
    }

    /** {@code debug-case}: one case, with its grants and summary. */
    static final class ShowCase extends Base<Target, CaseView>
    {

        /** Created by {@link #all()}. */
        ShowCase()
        {
            super("debug-case", "GET /debug-cases/{caseId}", Set.of("case"),
                    Permission.PIPELINE_VIEW);
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, false);
        }

        @Override
        public CaseView run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Case found = context.find(target.caseId())
                    .orElseThrow(() -> new Refusal(404, "case-not-found",
                            "No debug case has this ID"));
            return new CaseView(found, context.grants(found.id()));
        }

        @Override
        public Map<String, Object> answer(CaseView view)
        {
            Map<String, Object> answer = new LinkedHashMap<>(
                    DebugCases.answer(view.found()));
            List<Object> grants = new ArrayList<>();
            view.grants().forEach(each -> grants.add(DebugCases.answer(
                    each)));
            answer.put("grants", grants);
            return answer;
        }

        @Override
        public void print(CaseView view, PrintStream out)
        {
            out.println(view.found().id() + " "
                    + view.found().state().wire());
        }
    }

    /**
     * {@code debug-case-open}: opens a case over items found as §4 finds
     * them, to wait for the security official's approval.
     */
    static final class OpenCase extends CaseResult<OpenCase.Request>
    {

        /**
         * What is asked.
         *
         * @param ticket the ticket
         * @param stages the stages
         * @param items  the items
         * @param reason why
         */
        record Request(String ticket, List<String> stages,
                List<DebugCases.Item> items, String reason)
        {
        }

        /** Created by {@link #all()}. */
        OpenCase()
        {
            super("debug-case-open", "POST /debug-cases {ticket, stages,"
                    + " items, reason}", Set.of("ticket", "stage", "item"),
                    Permission.DEBUG_REQUEST);
        }

        @Override
        public Request bind(AdminArgs arguments, DebugCases context)
        {
            String ticket = arguments.required("ticket");
            if (!TICKET.matcher(ticket).matches())
            {
                throw new AdminArgs.UsageException("ticket must be 1 to 64"
                        + " letters, digits or . _ : / -");
            }
            Set<String> stages = new LinkedHashSet<>();
            for (String each : arguments.required("stage").split(","))
            {
                stages.add(DebugCases.stage(each.strip()));
            }
            Set<DebugCases.Item> items = new LinkedHashSet<>();
            for (String each : arguments.required("item").split(","))
            {
                items.add(item(each.strip()));
            }
            return new Request(ticket, List.copyOf(stages),
                    List.copyOf(items), reason(arguments));
        }

        /**
         * An item, as given: its ID, or its ID and a record's number.
         *
         * @param text {@code <itemId>} or {@code <itemId>/<seq>}
         * @return the item
         * @throws AdminArgs.UsageException if it isn't one
         */
        static DebugCases.Item item(String text)
        {
            int slash = text.indexOf('/');
            UUID itemId = id("item", slash < 0 ? text
                    : text.substring(0, slash));
            if (slash < 0)
            {
                return new DebugCases.Item(itemId, null);
            }
            try
            {
                long seq = Long.parseLong(text.substring(slash + 1));
                if (seq < 0)
                {
                    throw new NumberFormatException();
                }
                return new DebugCases.Item(itemId, seq);
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("An item is its ID, or"
                        + " its ID, a slash and a record's number");
            }
        }

        @Override
        public DebugCases.Case run(Request request, DebugCases context,
                Invocation invocation)
        {
            AuditRecord audit = invocation.audit();
            audit.add(Attr.TICKET, request.ticket());
            audit.add(Attr.COUNT, request.items().size());
            DebugCases.Case opened = context.open(request.ticket(),
                    request.reason(), request.stages(), request.items(),
                    invocation.principal());
            audit.add(Attr.CASE_ID, opened.id());
            return opened;
        }
    }

    /** {@code debug-case-approve} and {@code debug-case-reject}. */
    static final class DecideCase extends CaseResult<Target>
    {

        /** Whether it approves. */
        private final boolean approve;

        /**
         * Created by {@link #all()}.
         *
         * @param approve true to approve, false to reject
         */
        DecideCase(boolean approve)
        {
            super(approve ? "debug-case-approve" : "debug-case-reject",
                    "POST /debug-cases/{caseId}/"
                            + (approve ? "approve" : "reject") + " {reason}",
                    Set.of("case"), Permission.DEBUG_APPROVE);
            this.approve = approve;
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, false);
        }

        @Override
        public DebugCases.Case run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Case decided = context.decide(target.caseId(),
                    approve, invocation.principal());
            invocation.audit().add(Attr.TICKET, decided.ticket());
            return decided;
        }
    }

    /** {@code debug-case-review}: records the case's review. */
    static final class ReviewCase extends CaseResult<Target>
    {

        /** Created by {@link #all()}. */
        ReviewCase()
        {
            super("debug-case-review", "POST /debug-cases/{caseId}/review"
                    + " {reason}", Set.of("case"), Permission.DEBUG_APPROVE);
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, false);
        }

        @Override
        public DebugCases.Case run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            return context.review(target.caseId(), invocation.principal());
        }
    }

    /**
     * {@code debug-case-waive}: waives {@value
     * DebugCases#SEPARATE_VERIFIER} for the case.
     */
    static final class WaiveRule extends CaseResult<WaiveRule.Request>
    {

        /**
         * What is asked.
         *
         * @param target the case
         * @param rule   the rule
         * @param reason why
         */
        record Request(Target target, String rule, String reason)
        {
        }

        /** Created by {@link #all()}. */
        WaiveRule()
        {
            super("debug-case-waive", "POST /debug-cases/{caseId}/waive"
                    + " {rule, reason}", Set.of("case", "rule"),
                    Permission.DEBUG_APPROVE);
        }

        @Override
        public Request bind(AdminArgs arguments, DebugCases context)
        {
            return new Request(target(arguments, false),
                    arguments.required("rule"), reason(arguments));
        }

        @Override
        public DebugCases.Case run(Request request, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), request.target());
            invocation.audit().add(Attr.CHECK, request.rule());
            return context.waive(request.target().caseId(), request.rule(),
                    request.reason(), invocation.principal());
        }
    }

    /**
     * {@code debug-case-close}: closes the case on the buyer's approval of
     * its completion, with its summary.
     */
    static final class CloseCase extends CaseResult<Target>
    {

        /** Created by {@link #all()}. */
        CloseCase()
        {
            super("debug-case-close", "POST /debug-cases/{caseId}/close"
                    + " {reason}", Set.of("case"), Permission.DEBUG_APPROVE);
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, false);
        }

        @Override
        public DebugCases.Case run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Case closed = context.close(target.caseId(),
                    invocation.principal());
            invocation.audit().add(Attr.TICKET, closed.ticket());
            Object grants = closed.summary().get("grants");
            invocation.audit().add(Attr.COUNT, grants instanceof List<?> list
                    ? list.size() : 0);
            return closed;
        }
    }

    /** {@code debug-grant-request}: asks for a grant in a case. */
    static final class RequestGrant extends GrantResult<RequestGrant.Request>
    {

        /** The option giving where the grantee will be. */
        static final String LOCATION = "grantee-location";

        /**
         * What is asked.
         *
         * @param target  the case
         * @param grantee who it is for; null for the caller
         * @param tier    its tier
         * @param phase   its phase
         * @param length  how long it lasts
         * @param reason  why
         * @param at      where they will be, as stated; null if not stated
         */
        record Request(Target target, String grantee, int tier,
                DebugCases.Phase phase, Duration length, String reason,
                StatedLocation at)
        {
        }

        /** Created by {@link #all()}. */
        RequestGrant()
        {
            super("debug-grant-request", "POST /debug-cases/{caseId}/grants"
                    + " {grantee, tier, phase, hours, granteeLocation,"
                            + " locationBasis, reason}",
                    Set.of("case", "grantee", "tier", "phase", "hours",
                            LOCATION, StatedLocation.BASIS_OPTION),
                    Permission.DEBUG_REQUEST);
        }

        @Override
        public Request bind(AdminArgs arguments, DebugCases context)
        {
            String grantee = arguments.option("grantee").orElse(null);
            if (grantee != null && !PRINCIPAL.matcher(grantee).matches())
            {
                throw new AdminArgs.UsageException("grantee must be 1 to"
                        + " 256 characters, none a control character");
            }
            int tier;
            long hours;
            try
            {
                tier = Integer.parseInt(arguments.required("tier"));
                hours = arguments.option("hours").map(Long::parseLong)
                        .orElse(DebugCases.DEFAULT_GRANT.toHours());
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("tier and hours must be"
                        + " numbers");
            }
            return new Request(target(arguments, false), grantee, tier,
                    DebugCases.Phase.of(arguments.required("phase")),
                    Duration.ofHours(hours), reason(arguments),
                    StatedLocation.of(arguments, LOCATION));
        }

        @Override
        public DebugCases.Grant run(Request request, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), request.target());
            String grantee = request.grantee() == null
                    ? invocation.principal() : request.grantee();
            invocation.audit().add(Attr.GRANTEE, grantee);
            invocation.audit().add(Attr.TIER, request.tier());
            invocation.audit().add(Attr.GRANT_PHASE,
                    request.phase().wire());
            StatedLocation.audit(invocation.audit(), request.at());
            DebugCases.Grant grant = context.request(
                    request.target().caseId(), grantee, request.tier(),
                    request.phase(), request.length(), request.reason(),
                    request.at(), invocation.principal());
            invocation.audit().add(Attr.GRANT_ID, grant.id());
            return grant;
        }
    }

    /** {@code debug-grant-approve} and {@code debug-grant-reject}. */
    static final class DecideGrant extends GrantResult<Target>
    {

        /** Whether it approves. */
        private final boolean approve;

        /**
         * Created by {@link #all()}.
         *
         * @param approve true to approve, false to reject
         */
        DecideGrant(boolean approve)
        {
            super(approve ? "debug-grant-approve" : "debug-grant-reject",
                    "POST /debug-cases/{caseId}/grants/{grantId}/"
                            + (approve ? "approve" : "reject") + " {reason}",
                    Set.of("case", "grant"), Permission.DEBUG_APPROVE);
            this.approve = approve;
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, true);
        }

        @Override
        public DebugCases.Grant run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Grant grant = context.decide(target.caseId(),
                    target.grantId(), approve, invocation.principal());
            audit(invocation.audit(), grant);
            return grant;
        }
    }

    /** {@code debug-grant-revoke}: ends an active grant early. */
    static final class RevokeGrant extends GrantResult<Target>
    {

        /** Created by {@link #all()}. */
        RevokeGrant()
        {
            super("debug-grant-revoke", "POST /debug-cases/{caseId}/grants/"
                    + "{grantId}/revoke {reason}", Set.of("case", "grant"),
                    Permission.DEBUG_APPROVE);
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, true);
        }

        @Override
        public DebugCases.Grant run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Grant grant = context.revoke(target.caseId(),
                    target.grantId(), invocation.principal());
            audit(invocation.audit(), grant);
            return grant;
        }
    }

    /**
     * {@code debug-grant-attest}: records that an ended grant's grantee
     * deleted their copies, as the security official checked (§9).
     */
    static final class AttestGrant extends GrantResult<Target>
    {

        /** Created by {@link #all()}. */
        AttestGrant()
        {
            super("debug-grant-attest", "POST /debug-cases/{caseId}/grants/"
                    + "{grantId}/attest {reason}", Set.of("case", "grant"),
                    Permission.DEBUG_APPROVE);
        }

        @Override
        public Target bind(AdminArgs arguments, DebugCases context)
        {
            return target(arguments, true);
        }

        @Override
        public DebugCases.Grant run(Target target, DebugCases context,
                Invocation invocation)
        {
            audit(invocation.audit(), target);
            DebugCases.Grant grant = context.attest(target.caseId(),
                    target.grantId(), invocation.principal());
            audit(invocation.audit(), grant);
            invocation.audit().add(Attr.COUNT, grant.reads());
            return grant;
        }
    }
}
