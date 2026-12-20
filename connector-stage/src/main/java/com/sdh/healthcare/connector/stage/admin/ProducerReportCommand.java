/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Makes the producer's failure report for a span (STAGES.md §15.9, 4e):
 * every document that failed at this stage in the span and that triage
 * declined for the producer to fix (category {@code producer}), not yet
 * superseded by a resend or agreement, with what the producer needs to
 * find it in what they sent and to name it when they resend: the
 * pipeline's name for it ({@code <item>:<seq>}, which their resend's
 * {@code Replaces} quotes back), the document's own identity where its
 * stage can read it (a C-CDA {@code setId}, an X12 claim's
 * {@code CLM01}, a FHIR Bundle's {@code identifier}, a CSV row's key
 * column), the item's SHA-256 and when it landed, where the document
 * starts and where it failed in the item, the queue message it came in,
 * the error and the rule that failed it; and every issue the stage raises
 * on it, each by severity, rule ID, line and column. At the transform
 * stage those issues come from running the set again in report mode, so
 * all are listed, not only those before the first error; elsewhere they
 * are those the stage kept. Never another value, or a message's text.
 * <p>
 * With {@code --warnings} (DESIGN.md (jn)) it also lists each record the
 * stage mapped and stored in the span with warnings, such as a date the
 * set couldn't read and left out: the pipeline's name for it, when it was
 * stored, and each warning by rule ID, line and column, as the stage kept
 * them on the stored row. Only the stages that keep warnings on what they
 * store (convert and transform) list any.
 * <p>
 * The report is signed with the stage's key and sealed (JWS in JWE) to the
 * producer's own public key, which the stage's settings pin
 * ({@code sdh.results.recipient}), so the operator who makes it can't read
 * it and hands it to the producer as agreed. A pipeline has one producer,
 * and each stage keeps its own failures, so it is made at each stage
 * (split, convert, transform), each report naming its stage.
 *
 * @param <C> the stage's context
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ProducerReportCommand<C extends FailureAdmin>
        implements CliOperation<C, ProducerReportCommand.Request,
                ProducerReportCommand.Result>,
                Answering<ProducerReportCommand.Result>
{

    /** The most documents one report lists. */
    public static final int MAX_DOCUMENTS = 1_000;

    /** The line the sealed report is printed on starts with this. */
    public static final String LINE_PREFIX = "sdh-producer-report: ";

    /** The report's type, inside it. */
    public static final String TYPE = "sdh-failure-report";

    /** The report's format's version, inside it. */
    public static final int VERSION = 1;

    /** Between a document identity's parts in the CSV rendering. */
    public static final String IDENTITY_SEPARATOR = "|";

    /** The CSV rendering of the warnings' columns, one line per warning. */
    public static final List<String> WARNING_CSV_COLUMNS = List.of("ref",
            "item_id", "seq", "stage", "stored_at", "issue_severity",
            "issue_rule", "issue_line", "issue_column");

    /** The CSV rendering's columns, one line per issue. */
    public static final List<String> CSV_COLUMNS = List.of("ref", "item_id",
            "seq", "stage", "failed_at", "declined_at", "error_code", "rule",
            "format", "document_identity", "item_sha256", "landed_at",
            "offset", "starts_line",
            "starts_column", "error_line", "error_column", "message_index",
            "message_id", "message_replaces", "issue_severity", "issue_rule",
            "issue_line", "issue_column");

    /**
     * What is asked.
     *
     * @param from the span's start, inclusive
     * @param to   its end, exclusive
     * @param csv  whether the report is rendered as CSV, inside the seal
     * @param warnings whether records stored with warnings are listed too
     */
    public record Request(Instant from, Instant to, boolean csv,
            boolean warnings)
    {
    }

    /**
     * A report made, sealed.
     *
     * @param stage        the stage
     * @param from         the span's start
     * @param to           its end
     * @param documents    how many failed documents it lists
     * @param issues       how many issues it lists
     * @param truncated    whether more failed in the span than it lists
     * @param warned       how many records stored with warnings it lists;
     *                     -1 if not asked
     * @param recipientKey the SHA-256 of the key it is sealed to
     * @param sealed       the report, signed and sealed (a compact JWE)
     */
    public record Result(String stage, Instant from, Instant to,
            int documents, int issues, boolean truncated, int warned,
            String recipientKey, String sealed)
    {
    }

    /**
     * A failed document, as the report lists it.
     *
     * @param failure  the failure, as the fail store keeps it
     * @param document what the stage's table keeps of it; null if none,
     *                 such as for an item failed as a whole
     * @param issues   every issue the stage raises on it, by rule ID and
     *                 place; those kept on its row if it wasn't run again
     * @param rerun    whether the issues come from running the step again,
     *                 in report mode
     */
    record Listed(FailureStore.Listed failure, FailedDocument document,
            List<RecordIssue> issues, boolean rerun)
    {
    }

    /** Creates the command. */
    public ProducerReportCommand()
    {
    }

    @Override
    public String name()
    {
        return "producer-report";
    }

    @Override
    public Permission permission()
    {
        return Permission.PIPELINE_OPERATE;
    }

    @Override
    public Kind kind()
    {
        return Kind.QUERY;
    }

    @Override
    public String usage()
    {
        return """
                producer-report --from <date|instant> --to <date|instant>
                                [--csv] [--warnings]
                    Makes the producer's failure report (STAGES.md §15.9):
                    each document that failed here in the span (at most 31
                    days, the first %d) and was declined for the producer
                    (decline --category producer), not since superseded,
                    with the pipeline's name for it (<item>:<seq>, for the
                    producer's Replaces), its own identity where it can be
                    read (such as a C-CDA setId), the item's SHA-256 and when it
                    landed, where the document starts and failed in the
                    item, its queue message, the error and its rule, and
                    every issue the stage raises on it by rule ID, line and
                    column (at the transform stage, from the set run again
                    in report mode). No value. Signed with the stage's key
                    and sealed to the producer's key that
                    sdh.results.recipient pins, so only they can read it;
                    printed on a line starting "sdh-producer-report: " for
                    the operator to hand over. JSON, or with --csv a line
                    per issue. With --warnings, also each record stored
                    in the span with warnings (the first %d), by rule ID,
                    line and column: convert and transform keep them.
                    Made at each stage. Audited with the key's SHA-256 and
                    the counts."""
                .formatted(MAX_DOCUMENTS, MAX_DOCUMENTS);
    }

    @Override
    public Set<String> options()
    {
        return Set.of("from", "to");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of("csv", "warnings");
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        Instant from = AuditCommands.time("from", arguments.required("from"));
        Instant to = AuditCommands.time("to", arguments.required("to"));
        ShapeCommand.span(from, to);
        return new Request(from, to, arguments.flag("csv"),
                arguments.flag("warnings"));
    }

    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.SELECTOR, request.from() + "/" + request.to());
        ProducerSeal seal = context.producerSeal();
        if (seal == null)
        {
            throw new IllegalStateException("The " + context.stage()
                    + " stage has no producer's key: set "
                    + ProducerSeal.SETTING + " (pem, sha256 and kid),"
                    + " with or without results on");
        }
        String fingerprint = seal.fingerprint();
        audit.add(Attr.RECIPIENT_KEY, fingerprint);

        List<FailureStore.Listed> standing = context.failures()
                .listForProducerBetween(request.from(), request.to(),
                        MAX_DOCUMENTS + 1);
        boolean truncated = standing.size() > MAX_DOCUMENTS;
        if (truncated)
        {
            standing = standing.subList(0, MAX_DOCUMENTS);
        }
        List<Listed> listed = new ArrayList<>(standing.size());
        FailureAdmin.IssueRun run = context.issueRun();
        try
        {
            for (FailureStore.Listed failure : standing)
            {
                listed.add(list(failure, context, run));
            }
        }
        finally
        {
            if (run != null)
            {
                run.close();
            }
        }
        List<FailureAdmin.Warned> warned = null;
        boolean warnedTruncated = false;
        if (request.warnings())
        {
            warned = context.warned(request.from(), request.to(),
                    MAX_DOCUMENTS + 1);
            warnedTruncated = warned.size() > MAX_DOCUMENTS;
            if (warnedTruncated)
            {
                warned = warned.subList(0, MAX_DOCUMENTS);
            }
        }
        Instant madeAt = Instant.now();
        Map<String, Object> report = report(context.stage(), request,
                madeAt, listed, truncated);
        if (warned != null)
        {
            warnings(report, context.stage(), warned, warnedTruncated);
        }
        Map<String, Object> payload = request.csv()
                ? csvPayload(report, listed, context.stage())
                : report;
        String sealed = seal.seal(payload);
        int issues = listed.stream().mapToInt(each -> each.issues().size())
                .sum();
        audit.add(Attr.COUNT, listed.size());
        if (warned != null)
        {
            audit.add(Attr.WARNED_COUNT, warned.size());
        }
        return new Result(context.stage(), request.from(), request.to(),
                listed.size(), issues, truncated,
                warned == null ? -1 : warned.size(), fingerprint, sealed);
    }

    /**
     * Lists a failed document: what the stage's table keeps of it, and its
     * issues, from running the step again where the stage can.
     *
     * @param failure the failure
     * @param context the stage
     * @param run     runs the step again; null if the stage can't
     * @return the document, as listed
     * @throws Exception if what is kept can't be read
     */
    private Listed list(FailureStore.Listed failure, C context,
            FailureAdmin.IssueRun run) throws Exception
    {
        FailureStore.Failure what = failure.stored().failure();
        if (what.seq() == FailureStore.WHOLE_ITEM)
        {
            return new Listed(failure, null, List.of(), false);
        }
        FailedDocument document = context.failedDocument(what.itemId(),
                what.seq()).orElse(null);
        List<RecordIssue> issues = run == null ? null
                : run.issues(what.itemId(), what.seq());
        if (issues != null)
        {
            return new Listed(failure, document, issues, true);
        }
        return new Listed(failure, document, document == null ? List.of()
                : document.issues(), false);
    }

    /**
     * The report, as JSON.
     *
     * @param stage     the stage
     * @param request   what was asked
     * @param madeAt    when it was made
     * @param listed    the failed documents
     * @param truncated whether more failed in the span than are listed
     * @return the report
     */
    static Map<String, Object> report(String stage, Request request,
            Instant madeAt, List<Listed> listed, boolean truncated)
    {
        Map<String, Long> byCode = new TreeMap<>();
        Map<String, Long> byRule = new TreeMap<>();
        long issues = 0;
        List<Object> documents = new ArrayList<>(listed.size());
        for (Listed each : listed)
        {
            FailureStore.Failure what = each.failure().stored().failure();
            byCode.merge(what.errorCode(), 1L, Long::sum);
            for (RecordIssue issue : each.issues())
            {
                byRule.merge(issue.rule(), 1L, Long::sum);
            }
            issues += each.issues().size();
            documents.add(document(stage, each));
        }
        Map<String, Object> totals = Answers.object("documents",
                listed.size(), "issues", issues, "byErrorCode", new LinkedHashMap<>(byCode), "byRule",
                new LinkedHashMap<>(byRule));
        return Answers.object("type", TYPE, "version", VERSION, "format",
                "json", "stage", stage, "from", request.from(), "to",
                request.to(), "madeAt", madeAt, "truncated", truncated,
                "totals", totals, "failures", documents);
    }

    /**
     * A failed document, as the JSON report lists it.
     *
     * @param stage the stage
     * @param each  the document
     * @return it
     */
    private static Map<String, Object> document(String stage, Listed each)
    {
        FailureStore.Failure what = each.failure().stored().failure();
        FailedDocument document = each.document();
        boolean whole = what.seq() == FailureStore.WHOLE_ITEM;
        Map<String, Object> row = Answers.object(
                "ref", ref(what.itemId(), what.seq()),
                "itemId", what.itemId(),
                "seq", whole ? null : what.seq(),
                "stage", stage,
                "failedAt", each.failure().failedAt(),
                "declinedAt", each.failure().changedAt(),
                "errorCode", what.errorCode(),
                "rule", what.rule());
        if (document == null)
        {
            row.put("offset", what.sourceOffset());
        }
        else
        {
            row.put("format", document.format());
            row.put("documentIdentity", document.identity().isEmpty() ? null
                    : List.copyOf(document.identity()));
            row.put("itemSha256", document.itemSha256());
            row.put("landedAt", document.landedAt() == null ? null
                    : document.landedAt().toString());
            row.put("offset", document.sourceOffset());
            row.put("startsAt", place(document.startsAt()));
            row.put("errorAt", place(document.errorAt()));
            if (document.message() >= 0)
            {
                row.put("message", Answers.object("index",
                        document.message(), "id", document.messageRef(),
                        "replaces", document.messageReplaces()));
            }
        }
        row.put("issuesFrom", each.rerun() ? "report-mode" : "kept");
        row.put("issues", Answers.list(each.issues(), issue ->
                Answers.object("severity", issue.severity().label(),
                        "rule", issue.rule(),
                        "line", issue.at() == null ? null
                                : issue.at().line(),
                        "column", issue.at() == null ? null
                                : issue.at().column())));
        return row;
    }

    /**
     * Adds the records stored with warnings to the JSON report: a list of
     * them, each with its warnings, and their counts in the totals.
     *
     * @param report    the JSON report
     * @param stage     the stage
     * @param warned    the records
     * @param truncated whether more were stored with warnings in the span
     */
    @SuppressWarnings("unchecked")
    static void warnings(Map<String, Object> report, String stage,
            List<FailureAdmin.Warned> warned, boolean truncated)
    {
        Map<String, Long> byRule = new TreeMap<>();
        long count = 0;
        for (FailureAdmin.Warned each : warned)
        {
            for (RecordIssue issue : each.issues())
            {
                byRule.merge(issue.rule(), 1L, Long::sum);
            }
            count += each.issues().size();
        }
        Map<String, Object> totals = (Map<String, Object>) report.get(
                "totals");
        totals.put("warnedRecords", warned.size());
        totals.put("warnings", count);
        totals.put("warningsByRule", new LinkedHashMap<>(byRule));
        report.put("warningsTruncated", truncated);
        report.put("warnings", Answers.list(warned, each -> Answers.object(
                "ref", ref(each.itemId(), each.seq()),
                "itemId", each.itemId(),
                "seq", each.seq(),
                "stage", stage,
                "storedAt", each.storedAt(),
                "issues", Answers.list(each.issues(), issue ->
                        Answers.object("severity", issue.severity().label(),
                                "rule", issue.rule(),
                                "line", issue.at() == null ? null
                                        : issue.at().line(),
                                "column", issue.at() == null ? null
                                        : issue.at().column())))));
    }

    /**
     * The report rendered as CSV, a line per issue, a document with none
     * on a line of its own, in the sealed payload with the JSON report's
     * totals.
     *
     * @param report the JSON report
     * @param listed the failed documents
     * @param stage  the stage
     * @return the payload
     */
    static Map<String, Object> csvPayload(Map<String, Object> report,
            List<Listed> listed, String stage)
    {
        StringBuilder csv = new StringBuilder(String.join(",", CSV_COLUMNS))
                .append("\r\n");
        for (Listed each : listed)
        {
            List<String> document = csvDocument(stage, each);
            if (each.issues().isEmpty())
            {
                line(csv, document, null);
            }
            for (RecordIssue issue : each.issues())
            {
                line(csv, document, issue);
            }
        }
        Map<String, Object> payload = new LinkedHashMap<>(report);
        payload.remove("failures");
        payload.put("format", "csv");
        payload.put("csv", csv.toString());
        if (payload.remove("warnings") instanceof List<?> warned)
        {
            payload.put("warningsCsv", warningsCsv(warned));
        }
        return payload;
    }

    /**
     * The records stored with warnings, as CSV: a line per warning.
     *
     * @param warned the JSON report's list of them
     * @return the rendering
     */
    @SuppressWarnings("unchecked")
    private static String warningsCsv(List<?> warned)
    {
        StringBuilder csv = new StringBuilder(String.join(",",
                WARNING_CSV_COLUMNS)).append("\r\n");
        for (Object each : warned)
        {
            Map<String, Object> record = (Map<String, Object>) each;
            List<String> columns = List.of(text(record.get("ref")),
                    text(record.get("itemId")), text(record.get("seq")),
                    text(record.get("stage")), text(record.get("storedAt")));
            for (Object issue : (List<Object>) record.get("issues"))
            {
                Map<String, Object> warning = (Map<String, Object>) issue;
                List<String> line = new ArrayList<>(columns);
                line.add(text(warning.get("severity")));
                line.add(text(warning.get("rule")));
                line.add(text(warning.get("line")));
                line.add(text(warning.get("column")));
                csv.append(String.join(",", line.stream()
                        .map(ProducerReportCommand::quote).toList()))
                        .append("\r\n");
            }
        }
        return csv.toString();
    }

    /**
     * A failed document's own columns, before its issue's.
     *
     * @param stage the stage
     * @param each  the document
     * @return the columns
     */
    private static List<String> csvDocument(String stage, Listed each)
    {
        FailureStore.Failure what = each.failure().stored().failure();
        FailedDocument document = each.document();
        boolean whole = what.seq() == FailureStore.WHOLE_ITEM;
        List<String> columns = new ArrayList<>(List.of(
                ref(what.itemId(), what.seq()), what.itemId().toString(),
                whole ? "" : Long.toString(what.seq()), stage,
                text(each.failure().failedAt()),
                text(each.failure().changedAt()), text(what.errorCode()),
                text(what.rule())));
        if (document == null)
        {
            columns.addAll(List.of("", "", "", "",
                    Long.toString(what.sourceOffset()), "", "", "", "", "",
                    "", ""));
            return columns;
        }
        columns.add(text(document.format()));
        columns.add(String.join(IDENTITY_SEPARATOR, document.identity()));
        columns.add(text(document.itemSha256()));
        columns.add(text(document.landedAt()));
        columns.add(Long.toString(document.sourceOffset()));
        columns.add(document.startsAt() == null ? ""
                : Long.toString(document.startsAt().line()));
        columns.add(document.startsAt() == null ? ""
                : Integer.toString(document.startsAt().column()));
        columns.add(document.errorAt() == null ? ""
                : Long.toString(document.errorAt().line()));
        columns.add(document.errorAt() == null ? ""
                : Integer.toString(document.errorAt().column()));
        columns.add(document.message() < 0 ? ""
                : Integer.toString(document.message()));
        columns.add(text(document.messageRef()));
        columns.add(text(document.messageReplaces()));
        return columns;
    }

    /**
     * Adds a line of the CSV rendering.
     *
     * @param csv      the rendering so far
     * @param document the document's columns
     * @param issue    the issue; null for none
     */
    private static void line(StringBuilder csv, List<String> document,
            RecordIssue issue)
    {
        List<String> columns = new ArrayList<>(document);
        columns.add(issue == null ? "" : issue.severity().label());
        columns.add(issue == null ? "" : issue.rule());
        columns.add(issue == null || issue.at() == null ? ""
                : Long.toString(issue.at().line()));
        columns.add(issue == null || issue.at() == null ? ""
                : Integer.toString(issue.at().column()));
        List<String> quoted = new ArrayList<>(columns.size());
        for (String column : columns)
        {
            quoted.add(quote(column));
        }
        csv.append(String.join(",", quoted)).append("\r\n");
    }

    /**
     * A CSV field, quoted if it must be (RFC 4180).
     *
     * @param field the field
     * @return it, quoted if it holds a comma, quote or line break
     */
    static String quote(String field)
    {
        if (field.indexOf(',') < 0 && field.indexOf('"') < 0
                && field.indexOf('\r') < 0 && field.indexOf('\n') < 0)
        {
            return field;
        }
        return '"' + field.replace("\"", "\"\"") + '"';
    }

    /**
     * A value as a CSV field's text.
     *
     * @param value the value; null for none
     * @return its text; empty for none
     */
    private static String text(Object value)
    {
        return value == null ? "" : value.toString();
    }

    /**
     * The pipeline's name for a document, as a producer's resend quotes it
     * in {@code Replaces}.
     *
     * @param itemId the item
     * @param seq    the document's number; {@link FailureStore#WHOLE_ITEM}
     *               for the item as a whole
     * @return {@code <item>:<seq>}, or the item alone
     */
    static String ref(UUID itemId, long seq)
    {
        return seq == FailureStore.WHOLE_ITEM ? itemId.toString()
                : itemId + ":" + seq;
    }

    /**
     * A place, as the JSON report gives it.
     *
     * @param at the place; null if not known
     * @return its line and column; null if not known
     */
    private static Map<String, Object> place(SourcePosition at)
    {
        return at == null ? null
                : Answers.object("line", at.line(), "column", at.column());
    }

    @Override
    public void print(Result result, PrintStream out)
    {
        out.println(result.documents() + " failed documents at the "
                + result.stage() + " stage, " + result.from() + " to "
                + result.to() + ", " + result.issues() + " issues"
                + (result.truncated() ? "; more failed: narrow the span"
                        : "")
                + "; sealed to the producer's key "
                + result.recipientKey());
        if (result.warned() >= 0)
        {
            out.println(result.warned() + " records stored with warnings");
        }
        out.println(LINE_PREFIX + result.sealed());
    }

    /**
     * The report, as the API answers it: its counts and the sealed report.
     *
     * @param result the report
     * @return the answer
     */
    @Override
    public Map<String, Object> answer(Result result)
    {
        return Answers.object("stage", result.stage(), "from", result.from(),
                "to", result.to(), "documents", result.documents(),
                "issues", result.issues(), "truncated", result.truncated(),
                "warned", result.warned() < 0 ? null : result.warned(),
                "recipientKey", result.recipientKey(), "report",
                result.sealed());
    }

    /**
     * Whether a report lists a document, for tests.
     *
     * @param report the JSON report
     * @param ref    the document's {@code <item>:<seq>}
     * @return the document, if listed
     */
    @SuppressWarnings("unchecked")
    static Optional<Map<String, Object>> listed(Map<String, Object> report,
            String ref)
    {
        for (Object each : (List<Object>) report.get("failures"))
        {
            Map<String, Object> document = (Map<String, Object>) each;
            if (ref.equals(document.get("ref")))
            {
                return Optional.of(document);
            }
        }
        return Optional.empty();
    }
}
