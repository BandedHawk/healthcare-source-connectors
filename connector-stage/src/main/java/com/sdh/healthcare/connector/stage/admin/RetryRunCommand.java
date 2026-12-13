/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureReason;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * {@code retry-run} (STAGES.md §15.6e): retries, in one run, the stage's
 * failures that are {@code FAILED}, chosen by their error code, the version
 * that failed them and when they failed: after a fixed release or set, a
 * raised limit or a service back, the failures one fault left. Each is
 * retried as {@code retry} does, unchanged, as the next revision of its
 * place, naming the run; nothing of any content is read from the operator
 * or printed, and the selector holds none. With {@code --dry-run} it lists
 * what it would retry; with {@code --status} it counts a run's retries by
 * what they came to. Declined failures are never chosen: an operator
 * reopens one first.
 *
 * @param <C> the stage's context
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RetryRunCommand<C extends FailureAdmin>
        implements CliOperation<C, RetryRunCommand.Request,
                RetryRunCommand.Result>, Answering<RetryRunCommand.Result>
{

    /** The most failures one run retries, unless the operator says fewer. */
    static final int DEFAULT_LIMIT = 100;

    /**
     * The most failures one run may retry: each is read and submitted while
     * the command runs.
     */
    static final int MAX_LIMIT = 1_000;

    /** The most failures a dry run prints, one per line. */
    static final int MAX_PRINTED = 50;

    /** The event number a run's reason is sealed under. */
    private static final int REASON_EVENT = 1;

    /** The record number a run's reason is sealed under: none. */
    private static final long REASON_SEQ = -2;

    /** An error code as {@code --code} takes it. */
    private static final Pattern CODE = Pattern.compile("[A-Z0-9_]{1,64}");

    /** A version as {@code --failed-by} takes it: no content, short. */
    private static final Pattern VERSION =
            Pattern.compile("[A-Za-z0-9._@:/+-]{1,200}");

    /**
     * What is asked: a run's status, or a new run or dry run.
     *
     * @param status     the status of a run
     * @param runId      the run, for its status
     * @param code       only failures with this error code; null for any
     * @param failedBy   only failures this version made; null for any
     * @param failedFrom the start of when they failed, inclusive; null for
     *                   any
     * @param failedTo   its end, exclusive; null for any
     * @param limit      the most retried
     * @param dryRun     whether to list what would be retried, recording
     *                   nothing
     * @param reason     why, for a run; read only once it is to be
     *                   recorded
     */
    public record Request(boolean status, UUID runId, String code,
            String failedBy, Instant failedFrom, Instant failedTo, int limit,
            boolean dryRun, Given<String> reason)
    {

        /**
         * Whether anything chooses failures.
         *
         * @return true if a code, version or time is given
         */
        boolean chooses()
        {
            return code != null || failedBy != null || failedFrom != null
                    || failedTo != null;
        }

        /**
         * What chooses the failures, as recorded with the run: the options
         * as given, no content.
         *
         * @return such as {@code code=TRANSFORM_TIMEOUT failed-by=v1}
         */
        String selector()
        {
            StringJoiner joined = new StringJoiner(" ");
            if (code != null)
            {
                joined.add("code=" + code);
            }
            if (failedBy != null)
            {
                joined.add("failed-by=" + failedBy);
            }
            if (failedFrom != null)
            {
                joined.add("failed-from=" + failedFrom);
            }
            if (failedTo != null)
            {
                joined.add("failed-to=" + failedTo);
            }
            joined.add("limit=" + limit);
            return joined.toString();
        }
    }

    /** What was found or done. */
    public sealed interface Result permits Status, Chosen
    {
    }

    /**
     * A run, as recorded, with its retries counted.
     *
     * @param stage the stage
     * @param run   the run
     */
    public record Status(String stage, CorrectionStore.Run run)
            implements Result
    {
    }

    /**
     * The failures chosen, and what a run made of them.
     *
     * @param stage     the stage
     * @param selector  what chose them
     * @param chosen    the failures, oldest first
     * @param more      whether more matched than the limit
     * @param runId     the run recorded; null for a dry run or nothing
     *                  chosen
     * @param submitted how many retries were submitted
     * @param skipped   how many chosen were skipped: changed meanwhile, or
     *                  their content no longer kept
     */
    public record Chosen(String stage, String selector,
            List<FailureStore.Listed> chosen, boolean more, UUID runId,
            int submitted, int skipped) implements Result
    {

        /**
         * Copies the list.
         *
         * @param stage     the stage
         * @param selector  what chose them
         * @param chosen    the failures
         * @param more      whether more matched
         * @param runId     the run; null for none
         * @param submitted how many were submitted
         * @param skipped   how many were skipped
         */
        public Chosen
        {
            chosen = List.copyOf(chosen);
        }
    }

    /** Creates the command. */
    public RetryRunCommand()
    {
    }

    @Override
    public String name()
    {
        return "retry-run";
    }

    @Override
    public Permission permission()
    {
        return Permission.PIPELINE_OPERATE;
    }

    @Override
    public Set<Permission> permissions(Request request)
    {
        return EnumSet.of(request.status() || request.dryRun()
                ? Permission.PIPELINE_VIEW : Permission.PIPELINE_OPERATE);
    }

    @Override
    public Kind kind()
    {
        return Kind.ACTION;
    }

    @Override
    public String usage()
    {
        return """
                retry-run [--code <code>] [--failed-by <version>]
                          [--failed-from <time>] [--failed-to <time>]
                          [--limit <n>] [--dry-run] < reason.txt
                retry-run --status --run <id>
                    Retries, in one run, the stage's failures that are
                    FAILED, chosen by error code, the version that failed
                    them and when they failed (ISO-8601, the end
                    excluded); at least one is needed. Oldest first, at
                    most --limit (100; at most 1000). Each is retried as
                    retry does: what it failed on, unchanged, processed
                    under the version running now, the failure RETRIED and
                    then SUPERSEDED if it passes, FAILED again if not.
                    Declined failures are never chosen: reopen one first.
                    The reason is read from standard input and kept
                    encrypted; the run's ID is printed and named on every
                    retry's audit event. --dry-run lists what would be
                    retried and needs no reason; --status counts a run's
                    retries by what they came to. Nothing of any record
                    is printed.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("code", "failed-by", "failed-from", "failed-to",
                "limit", "run");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of("dry-run", "status");
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        String code = arguments.option("code").orElse(null);
        if (code != null && !CODE.matcher(code).matches())
        {
            throw new AdminArgs.UsageException("--code takes an error code,"
                    + " such as TRANSFORM_TIMEOUT");
        }
        String failedBy = arguments.option("failed-by").orElse(null);
        if (failedBy != null && !VERSION.matcher(failedBy).matches())
        {
            throw new AdminArgs.UsageException("--failed-by takes a"
                    + " version, as failures shows it");
        }
        int limit = arguments.option("limit").map(RetryRunCommand::limit)
                .orElse(DEFAULT_LIMIT);
        return new Request(arguments.flag("status"),
                arguments.option("run").map(RetryRunCommand::runId)
                        .orElse(null),
                code, failedBy,
                arguments.option("failed-from")
                        .map(text -> instant(text, "--failed-from"))
                        .orElse(null),
                arguments.option("failed-to")
                        .map(text -> instant(text, "--failed-to"))
                        .orElse(null),
                limit, arguments.flag("dry-run"),
                () -> FailureCommands.reason(
                        arguments.input(context::reasonInput)));
    }

    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        if (!context.corrects())
        {
            throw new IllegalStateException("The " + context.stage()
                    + " stage doesn't take retries");
        }
        if (request.status())
        {
            if (request.chooses() || request.dryRun())
            {
                throw new AdminArgs.UsageException("--status takes --run"
                        + " alone");
            }
            if (request.runId() == null)
            {
                throw new AdminArgs.UsageException("--run is required");
            }
            audit.add(Attr.RUN_ID, request.runId());
            CorrectionStore.Run run = context.corrections()
                    .run(request.runId())
                    .orElseThrow(() -> new IllegalStateException("The "
                            + context.stage() + " stage has no retry run "
                            + request.runId()));
            return new Status(context.stage(), run);
        }
        if (request.runId() != null)
        {
            throw new AdminArgs.UsageException("--run goes with --status");
        }
        if (!request.chooses())
        {
            throw new AdminArgs.UsageException("Choose the failures by"
                    + " --code, --failed-by, --failed-from or --failed-to");
        }
        if (request.failedFrom() != null && request.failedTo() != null
                && !request.failedFrom().isBefore(request.failedTo()))
        {
            throw new AdminArgs.UsageException("--failed-from must be"
                    + " before --failed-to");
        }
        String selector = request.selector();
        List<FailureStore.Listed> found = context.failures().listForRetry(
                request.code(), request.failedBy(), request.failedFrom(),
                request.failedTo(), request.limit() + 1);
        boolean more = found.size() > request.limit();
        List<FailureStore.Listed> chosen = more
                ? found.subList(0, request.limit()) : found;
        audit.add(Attr.COUNT, chosen.size());
        if (request.code() != null)
        {
            audit.add(Attr.ERROR_CODE, request.code());
        }
        if (chosen.isEmpty() || request.dryRun())
        {
            if (request.dryRun())
            {
                audit.add(Attr.STATE, "dry_run");
            }
            return new Chosen(context.stage(), selector, chosen, more, null,
                    0, 0);
        }
        String text = request.reason().get();
        KeyProvider keys = context.reasonKeys();
        String kek = context.reasonKek();
        CorrectionStore corrections = context.correctionsToChange();
        UUID runId = corrections.recordRun(selector, audit.operator(),
                chosen.size(), id -> FailureReason.seal(keys, kek, id,
                        REASON_SEQ, REASON_EVENT, text));
        audit.add(Attr.RUN_ID, runId);
        int submitted = 0;
        int skipped = 0;
        for (FailureStore.Listed listed : chosen)
        {
            FailureStore.Failure failure = listed.stored().failure();
            if (submit(context, corrections, failure, audit.operator(),
                    runId))
            {
                submitted++;
            }
            else
            {
                skipped++;
            }
        }
        corrections.finishRun(runId, submitted, skipped);
        audit.add(Attr.STATE, "submitted");
        return new Chosen(context.stage(), selector, chosen, more, runId,
                submitted, skipped);
    }

    /**
     * Submits one failure's retry, as {@code retry} does; one that changed
     * since it was chosen, or whose content is no longer kept, is skipped.
     *
     * @param context     the stage
     * @param corrections where retries are submitted
     * @param failure     the failure
     * @param operator    who started the run
     * @param runId       the run
     * @return true if it was submitted
     * @throws Exception if the stage can't be reached
     */
    private static boolean submit(FailureAdmin context,
            CorrectionStore corrections, FailureStore.Failure failure,
            String operator, UUID runId) throws Exception
    {
        byte[] content;
        try
        {
            content = context.failedContent(failure.itemId(),
                    failure.seq());
        }
        catch (IllegalStateException gone)
        {
            // Past retention, or purged: nothing to retry.
            return false;
        }
        try
        {
            corrections.submit(failure.itemId(), failure.seq(), content,
                    context.reasonKeys(), context.reasonKek(), operator,
                    CorrectionStore.Kind.RETRY, runId);
            return true;
        }
        catch (FailureStore.RefusedException changed)
        {
            return false;
        }
        finally
        {
            Arrays.fill(content, (byte) 0);
        }
    }

    @Override
    public Map<String, Object> answer(Result result)
    {
        if (result instanceof Status status)
        {
            CorrectionStore.Run run = status.run();
            return Answers.object("stage", status.stage(), "runId",
                    run.runId(), "selector", run.selector(), "operator",
                    run.operator(), "createdAt", run.createdAt(), "chosen",
                    run.chosen(), "submitted", run.submitted(), "skipped",
                    run.skipped(), "retries", run.states());
        }
        Chosen chosen = (Chosen) result;
        List<Map<String, Object>> failures = new ArrayList<>();
        for (FailureStore.Listed listed : chosen.chosen())
        {
            FailureStore.Failure failure = listed.stored().failure();
            failures.add(Answers.object("itemId", failure.itemId(), "seq",
                    failure.seq(), "errorCode", failure.errorCode(),
                    "failedVersion", failure.version(), "failedAt",
                    listed.failedAt()));
        }
        return Answers.object("stage", chosen.stage(), "selector",
                chosen.selector(), "runId", chosen.runId(), "chosen",
                chosen.chosen().size(), "more", chosen.more(), "submitted",
                chosen.submitted(), "skipped", chosen.skipped(), "failures",
                failures);
    }

    @Override
    public void print(Result result, PrintStream out)
    {
        if (result instanceof Status status)
        {
            CorrectionStore.Run run = status.run();
            out.println("Retry run " + run.runId() + " at the "
                    + status.stage() + " stage, by " + run.operator() + " at "
                    + run.createdAt() + " (" + run.selector() + "): "
                    + run.chosen() + " chosen, "
                    + (run.submitted() == null ? "still submitting"
                            : run.submitted() + " submitted, "
                                    + run.skipped() + " skipped"));
            out.println("  retries: " + (run.states().isEmpty() ? "none"
                    : run.states()));
            return;
        }
        Chosen chosen = (Chosen) result;
        if (chosen.chosen().isEmpty())
        {
            out.println("Nothing chosen: no FAILED failure at the "
                    + chosen.stage() + " stage matches (" + chosen.selector()
                    + ")");
            return;
        }
        String beyond = chosen.more() ? "; more match beyond the limit"
                : "";
        if (chosen.runId() == null)
        {
            out.println("Would retry " + chosen.chosen().size()
                    + " failure(s) at the " + chosen.stage() + " stage ("
                    + chosen.selector() + ")" + beyond + ":");
            List<FailureStore.Listed> listed = chosen.chosen();
            for (int index = 0; index < listed.size()
                    && index < MAX_PRINTED; index++)
            {
                FailureStore.Failure failure = listed.get(index).stored()
                        .failure();
                out.println("  " + failure.itemId() + " seq="
                        + failure.seq() + " " + failure.errorCode()
                        + " version=" + failure.version()
                        + " failed " + listed.get(index).failedAt());
            }
            if (listed.size() > MAX_PRINTED)
            {
                out.println("  ... and " + (listed.size() - MAX_PRINTED)
                        + " more");
            }
            return;
        }
        out.println("Run " + chosen.runId() + ": " + chosen.submitted()
                + " retry(ies) submitted at the " + chosen.stage()
                + " stage, " + chosen.skipped() + " skipped (changed"
                + " meanwhile, or their content gone)" + beyond + "; the"
                + " stage's workers process them within a renewal"
                + " interval; the reason kept encrypted. See retry-run"
                + " --status --run " + chosen.runId());
    }

    /**
     * Reads a run's ID.
     *
     * @param text as typed
     * @return the ID
     * @throws AdminArgs.UsageException if it isn't a UUID
     */
    private static UUID runId(String text)
    {
        try
        {
            return UUID.fromString(text);
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("--run takes a run's ID");
        }
    }

    /**
     * Reads a limit.
     *
     * @param text as typed
     * @return it
     * @throws AdminArgs.UsageException if it isn't from 1 to the most
     */
    private static int limit(String text)
    {
        try
        {
            int limit = Integer.parseInt(text);
            if (limit >= 1 && limit <= MAX_LIMIT)
            {
                return limit;
            }
        }
        catch (NumberFormatException wrong)
        {
            // Refused below.
        }
        throw new AdminArgs.UsageException("--limit takes 1 to "
                + MAX_LIMIT);
    }

    /**
     * Reads a time.
     *
     * @param text   as typed, ISO-8601 with an offset
     * @param option the option, for the refusal
     * @return the time
     * @throws AdminArgs.UsageException if it isn't one
     */
    private static Instant instant(String text, String option)
    {
        try
        {
            return OffsetDateTime.parse(text).toInstant();
        }
        catch (DateTimeParseException wrong)
        {
            throw new AdminArgs.UsageException(option + " takes an ISO-8601"
                    + " time with an offset, such as 2026-12-14T00:00:00Z");
        }
    }
}
