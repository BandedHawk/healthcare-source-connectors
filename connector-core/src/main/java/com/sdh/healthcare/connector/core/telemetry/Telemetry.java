/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import com.sdh.healthcare.connector.contract.table.RecordIssue;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceId;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The connector's traces, metrics and audit events (design §12), on the
 * OpenTelemetry API. The application installs an OpenTelemetry SDK with
 * {@link #install}; until then, as in tests and libraries, everything does
 * nothing.
 * <p>
 * Every attribute goes through {@link Fields}, so only allowed keys exist.
 * Never record exception messages or stack traces on spans, as they could
 * hold PHI: use {@link #fail} with an error code.
 * <p>
 * Audit events are OpenTelemetry log records named
 * {@code sdh.audit.<event>}, and are also written to the console log and,
 * once one is installed with {@link #journal(AuditJournal)}, to the
 * durable audit journal. Thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class Telemetry
{

    /** The console log that audit events are written to. */
    private static final Logger AUDIT_LOG =
            LoggerFactory.getLogger("sdh.audit");

    /** The name the connector's tracer, meter and event logger go by. */
    private static final String SCOPE = "com.sdh.healthcare.connector";

    /** A progress of 1: the whole file, in parts per million. */
    private static final long WHOLE_FILE = 1_000_000;

    /** How many nanoseconds there are in a second. */
    private static final double NANOS_PER_SECOND = 1e9;

    /**
     * Bucket boundaries, in seconds, for waits and listings: from a few
     * milliseconds to the five-minute backoff.
     */
    private static final List<Double> SECONDS_BUCKETS = List.of(0.005, 0.01,
            0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
            120.0, 300.0);

    /** Bucket boundaries for messages per batch, up to the 1,000 limit. */
    private static final List<Long> BATCH_BUCKETS = List.of(1L, 2L, 5L, 10L,
            25L, 50L, 100L, 250L, 500L, 750L, 1000L);

    /**
     * How many audit events held for a journal not yet installed bring a
     * warning. None is ever dropped: a process opens its journal before any
     * work starts, so only its startup's events come first, and waiting for
     * room could hold up the very thread that opens the journal. Past this
     * many, a process has likely forgotten to install one (or
     * {@link AuditJournal#NONE}), and the warning says so once.
     */
    static final int EARLY_WARNING = 10_000;

    /** Warns of a journal not installed; written once at most. */
    private static final Logger LOG = LoggerFactory.getLogger(Telemetry.class);

    /** Whether {@link #EARLY_WARNING} was passed; guarded by {@link #EARLY}. */
    private static boolean warned;

    /**
     * The durable audit journal (HIPAA.md §3.1, audit controls), or null
     * until one is installed; guarded by {@link #EARLY}.
     */
    private static AuditJournal journal;

    /**
     * Audit events emitted before a journal was installed, oldest first,
     * to be handed to it when it is; null once one has been. Guards
     * {@link #journal}.
     */
    private static final Object EARLY = new Object();

    /** The events {@link #EARLY} guards; null once a journal is installed. */
    private static Deque<AuditJournal.Event> early = new ArrayDeque<>();

    /** The installed instance; one that does nothing until then. */
    private static volatile Telemetry current =
            new Telemetry(OpenTelemetry.noop(), () ->
            {
            });

    /** The OpenTelemetry instance everything is recorded with. */
    private final OpenTelemetry openTelemetry;

    /** Starts spans. */
    private final Tracer tracer;

    /** Emits audit events as OpenTelemetry log records. */
    private final io.opentelemetry.api.logs.Logger eventLogger;

    /** Makes the metrics, and the gauges the application adds. */
    private final Meter meter;

    /** The trace ID of the item's root span a thread is starting. */
    private static final ThreadLocal<String> ITEM_TRACE = new ThreadLocal<>();

    /** Source bytes read, by stage. */
    private final LongCounter bytesRead;

    /** Records committed, by format. */
    private final LongCounter recordsStored;

    /** {@code record.stored} messages the broker acknowledged. */
    private final LongCounter recordsPublished;

    /** Files processed to the end. */
    private final LongCounter itemsCompleted;

    /** Items landed and announced, by intake and kind. */
    private final LongCounter itemsLanded;

    /** Bytes of the items landed and announced, by intake and kind. */
    private final LongCounter bytesLanded;

    /**
     * Messages and pushes sent again and recognised as already landed, by
     * intake.
     */
    private final LongCounter duplicatesSkipped;

    /** Messages landed per batch, by intake. */
    private final LongHistogram batchSize;

    /** How long listing a source takes, in seconds, by intake. */
    private final DoubleHistogram listDuration;

    /** HTTP pushes, by intake and result. */
    private final LongCounter pushRequests;

    /** Client certificates' revocation checks, by listener, result, source. */
    private final LongCounter revocationChecks;

    /** Fetches of revocation lists, by listener and result. */
    private final LongCounter crlFetches;

    /** How long a push waits for the intake, in seconds, by intake. */
    private final DoubleHistogram pushWait;

    /** Files that failed, by error code and stage. */
    private final LongCounter itemsFailed;

    /**
     * Records stored in their original form after failing conversion, by
     * error code and format.
     */
    private final LongCounter recordsFailed;

    /** The issues raised on records stored, by stage, rule and severity. */
    private final LongCounter recordIssues;

    /**
     * Records whose labels the configured floor added to or raised, by
     * intake (DS4P-TAGGING.md §5.9).
     */
    private final LongCounter labelsApplied;

    /**
     * Records a tier-0 view left out or refused because their rows'
     * labels restrict them, by stage (DS4P-TAGGING.md §5.9).
     */
    private final LongCounter labelsRestricted;

    /**
     * The lockbox's reads (LOCKBOX.md §6.10): records held back whole or
     * in part, opened by an override, or read whole by a reader a
     * restriction covering them doesn't name, by outcome.
     */
    private final LongCounter restrictionReads;

    /**
     * Consents the register received, by outcome: {@code new_version},
     * {@code withdrawn}, {@code unchanged}, {@code refused} and the like.
     */
    private final LongCounter restrictionsReceived;

    /** Override grants put in force, by ground (LOCKBOX.md §6.6). */
    private final LongCounter restrictionsOverridden;

    /** Times the register couldn't be read or written, by stage. */
    private final LongCounter restrictionsUnavailable;

    /** Runs of a stage's duties that ended, by duty. */
    private final LongCounter dutyRuns;

    /** Consent feed files read, by outcome: taken, or why refused. */
    private final LongCounter consentFeedFiles;

    /** How long commits take, in seconds, by table. */
    private final DoubleHistogram commitDuration;

    /** How long publishing a batch's messages takes, in seconds. */
    private final DoubleHistogram publishDuration;

    /**
     * How long each step of a stage's work takes, in seconds, by stage and
     * phase (docs/PERFORMANCE.md §10).
     */
    private final DoubleHistogram phaseDuration;

    /**
     * Records received again under a different version than they were
     * stored with, by stage (STAGES.md §6).
     */
    private final LongCounter versionDiffers;

    /**
     * Records stored after a newer object at their place, by stage
     * (STAGES.md §15.8.3).
     */
    private final LongCounter supersededOnArrival;

    /**
     * Objects a reprocess processed again, by stage, cause and outcome
     * (STAGES.md §15.8.8).
     */
    private final LongCounter reprocessed;

    /**
     * Items the split stage held, begun under another of its versions
     * (STAGES.md §14.3).
     */
    private final LongCounter itemsHeld;

    /**
     * Generations the split stage stopped part way for a newer one
     * (STAGES.md §15.8.6).
     */
    private final LongCounter generationsInterrupted;

    /**
     * Failures a stage recorded in its fail store, by stage (STAGES.md
     * §15.3).
     */
    private final LongCounter failuresRecorded;

    /** Exports what is buffered, so a process about to die loses nothing. */
    private final Runnable flush;

    /** How many files are being processed now. */
    private final AtomicLong itemsInProgress = new AtomicLong();

    /**
     * How far the file being split has got, in parts per million of its
     * size; 0 when no file is being split.
     */
    private final AtomicLong progressPerMillion = new AtomicLong();

    /**
     * Creates the tracer, the event logger and the metrics.
     *
     * @param openTelemetry the OpenTelemetry instance to record with
     * @param flush         exports what is buffered
     */
    private Telemetry(OpenTelemetry openTelemetry, Runnable flush)
    {
        this.openTelemetry = openTelemetry;
        this.flush = flush;
        this.tracer = openTelemetry.getTracer(SCOPE);
        this.eventLogger = openTelemetry.getLogsBridge().get(SCOPE);
        this.meter = openTelemetry.getMeter(SCOPE);
        bytesRead = meter.counterBuilder("sdh.bytes.read").setUnit("By")
                .setDescription("Source bytes read, by stage (split, archive)")
                .build();
        recordsStored = meter.counterBuilder("sdh.records.stored")
                .setDescription("Records committed").build();
        recordsPublished = meter.counterBuilder("sdh.records.published")
                .setDescription(
                        "record.stored messages acknowledged by the broker")
                .build();
        itemsCompleted = meter.counterBuilder("sdh.items.completed").build();
        itemsLanded = meter.counterBuilder("sdh.landing.items")
                .setUnit("{item}")
                .setDescription("Items landed and announced, by intake and"
                        + " kind")
                .build();
        bytesLanded = meter.counterBuilder("sdh.landing.bytes").setUnit("By")
                .setDescription("Bytes of the items landed and announced, by"
                        + " intake and kind")
                .build();
        duplicatesSkipped = meter.counterBuilder("sdh.landing.duplicates")
                .setDescription("Messages and pushes sent again and"
                        + " recognised as already landed, by intake")
                .build();
        batchSize = meter.histogramBuilder("sdh.landing.batch_size").ofLongs()
                .setUnit("{message}")
                .setDescription("Messages landed per batch, by intake")
                .setExplicitBucketBoundariesAdvice(BATCH_BUCKETS).build();
        listDuration = meter.histogramBuilder("sdh.intake.list_duration")
                .setUnit("s")
                .setDescription("How long listing the source takes, by intake")
                .setExplicitBucketBoundariesAdvice(SECONDS_BUCKETS).build();
        pushRequests = meter.counterBuilder("sdh.push.requests")
                .setUnit("{request}")
                .setDescription("HTTP pushes, by intake and result").build();
        revocationChecks = meter.counterBuilder(
                "sdh.tls.revocation_checks").setUnit("{certificate}")
                .setDescription("Client certificates' revocation checks, by"
                        + " listener, result and where the status came from")
                .build();
        crlFetches = meter.counterBuilder("sdh.tls.crl_fetches")
                .setUnit("{fetch}")
                .setDescription("Fetches of revocation lists from their"
                        + " distribution points, by listener and result")
                .build();
        pushWait = meter.histogramBuilder("sdh.push.wait_duration")
                .setUnit("s")
                .setDescription("How long a push waits for the intake, by"
                        + " intake")
                .setExplicitBucketBoundariesAdvice(SECONDS_BUCKETS).build();
        itemsFailed = meter.counterBuilder("sdh.items.failed")
                .setDescription("By error code and stage").build();
        recordsFailed = meter.counterBuilder("sdh.records.failed")
                .setDescription("Records stored in their original form after"
                        + " failing conversion, by error code")
                .build();
        labelsApplied = meter.counterBuilder("sdh.labels.applied")
                .setUnit("{record}")
                .setDescription("Records whose security labels the"
                        + " configured floor added to or raised, by intake")
                .build();
        labelsRestricted = meter.counterBuilder("sdh.labels.restricted")
                .setUnit("{record}")
                .setDescription("Records a tier-0 view left out or refused"
                        + " because their rows' labels restrict them, by"
                        + " stage")
                .build();
        restrictionReads = meter.counterBuilder("sdh.restrictions.reads")
                .setUnit("{record}")
                .setDescription("Reads of gold the lockbox held back,"
                        + " opened by an override, or let a reader a"
                        + " restriction doesn't name have, by outcome")
                .build();
        restrictionsReceived = meter.counterBuilder(
                "sdh.restrictions.received").setUnit("{consent}")
                .setDescription("Consents the lockbox's register received,"
                        + " by outcome")
                .build();
        restrictionsOverridden = meter.counterBuilder(
                "sdh.restrictions.overridden").setUnit("{grant}")
                .setDescription("Lockbox override grants put in force, by"
                        + " ground")
                .build();
        restrictionsUnavailable = meter.counterBuilder(
                "sdh.restrictions.unavailable").setUnit("{failure}")
                .setDescription("Times the lockbox's register couldn't be"
                        + " read or written, by stage")
                .build();
        dutyRuns = meter.counterBuilder("sdh.duties.runs")
                .setUnit("{run}")
                .setDescription("Runs of a stage's duties that ended, by"
                        + " duty and result")
                .build();
        consentFeedFiles = meter.counterBuilder("sdh.consent_feed.files")
                .setUnit("{file}")
                .setDescription("Consent feed files read, by outcome")
                .build();
        recordIssues = meter.counterBuilder("sdh.records.issues")
                .setUnit("{issue}")
                .setDescription("Issues raised on records stored, by stage,"
                        + " rule ID and severity")
                .build();
        commitDuration = meter.histogramBuilder("sdh.commit.duration")
                .setUnit("s")
                .setExplicitBucketBoundariesAdvice(SECONDS_BUCKETS).build();
        publishDuration = meter.histogramBuilder("sdh.publish.duration")
                .setUnit("s")
                .setExplicitBucketBoundariesAdvice(SECONDS_BUCKETS).build();
        phaseDuration = meter.histogramBuilder("sdh.stage.phase_duration")
                .setUnit("s")
                .setDescription("How long each step of a stage's work takes,"
                        + " by stage and phase")
                .setExplicitBucketBoundariesAdvice(SECONDS_BUCKETS).build();
        versionDiffers = meter.counterBuilder("sdh.stage.version_differs")
                .setUnit("{record}")
                .setDescription("Records received again under a different"
                        + " version than they were stored with, by stage")
                .build();
        reprocessed = meter.counterBuilder("sdh.stage.reprocessed")
                .setUnit("{record}")
                .setDescription("Objects processed again by a reprocess, by"
                        + " stage, cause and outcome")
                .build();
        supersededOnArrival = meter.counterBuilder(
                "sdh.stage.superseded_on_arrival")
                .setUnit("{record}")
                .setDescription("Records stored after a newer one at their"
                        + " place, by stage")
                .build();
        itemsHeld = meter.counterBuilder("sdh.split.items_held")
                .setUnit("{item}")
                .setDescription("Items held part way, begun under another"
                        + " version of the split stage")
                .build();
        generationsInterrupted = meter.counterBuilder(
                "sdh.split.generations_interrupted")
                .setUnit("{generation}")
                .setDescription("Generations of items stopped part way for"
                        + " a newer one")
                .build();
        failuresRecorded = meter.counterBuilder("sdh.stage.failures")
                .setUnit("{failure}")
                .setDescription("Failures recorded in a stage's fail store,"
                        + " by stage")
                .build();
        meter.gaugeBuilder("sdh.items.in_progress").ofLongs()
                .buildWithCallback(measurement ->
                        measurement.record(itemsInProgress.get()));
        meter.gaugeBuilder("sdh.item.progress_ratio")
                .setDescription("Bytes split / file size of the current file")
                .buildWithCallback(measurement -> measurement.record(
                        progressPerMillion.get() / (double) WHOLE_FILE));
        meter.gaugeBuilder("sdh.expiry.remaining").ofLongs().setUnit("s")
                .setDescription("Seconds until a certificate, trusted CA,"
                        + " revocation list or key overlap in use runs out;"
                        + " negative once it has")
                .buildWithCallback(measurement -> Expiries.report(
                        Instant.now(), (fields, left) -> measurement.record(
                                left, fields.toAttributes())));
        ProcessMetrics.register(meter);
    }

    /**
     * Installs the application's OpenTelemetry instance. Components look it
     * up with {@link #get()} each time they record something, so they pick
     * it up from then on.
     *
     * @param openTelemetry the application's OpenTelemetry instance
     * @return the new telemetry
     */
    public static Telemetry install(OpenTelemetry openTelemetry)
    {
        return install(openTelemetry, () ->
        {
        });
    }

    /**
     * Installs the application's OpenTelemetry instance, with a way to
     * export what it has buffered.
     *
     * @param openTelemetry the application's OpenTelemetry instance
     * @param flush         exports the buffered audit events and metrics,
     *                      waiting a short while at most; must not throw
     * @return the new telemetry
     */
    public static Telemetry install(OpenTelemetry openTelemetry,
            Runnable flush)
    {
        current = new Telemetry(openTelemetry, flush);
        return current;
    }

    /**
     * Exports the audit events and metrics buffered so far, before
     * something that may stop the process (STAGES.md §6). They are
     * otherwise exported in batches, and those of the last few seconds are
     * lost with a process that dies. The console log is written at once,
     * and needs no flush. The audit journal is flushed too, waiting a short
     * while at most.
     */
    public void flush()
    {
        flush.run();
        journal().flush();
    }

    /**
     * Installs the durable audit journal, and hands it the audit events
     * emitted since the process started, every one of them.
     * Every audit event from then on is appended to it as well as exported.
     * A process that keeps no journal installs {@link AuditJournal#NONE},
     * so early events aren't kept for one.
     *
     * @param installed the journal; replaces any installed before
     */
    public static void journal(AuditJournal installed)
    {
        Deque<AuditJournal.Event> pending;
        synchronized (EARLY)
        {
            journal = installed;
            pending = early;
            early = null;
        }
        if (pending != null)
        {
            pending.forEach(installed::append);
        }
    }

    /**
     * The installed audit journal.
     *
     * @return the journal; {@link AuditJournal#NONE} if none is installed
     */
    public static AuditJournal journal()
    {
        synchronized (EARLY)
        {
            return journal == null ? AuditJournal.NONE : journal;
        }
    }

    /**
     * The installed telemetry.
     *
     * @return the telemetry; one that does nothing if none is installed
     */
    public static Telemetry get()
    {
        return current;
    }

    /**
     * The OpenTelemetry instance everything is recorded with.
     *
     * @return the instance
     */
    public OpenTelemetry openTelemetry()
    {
        return openTelemetry;
    }

    // ---- traces ----

    /**
     * Starts a span, a child of the current context's span. Make it current
     * with {@code makeCurrent()}, and end it when done.
     *
     * @param name   the span's name
     * @param fields its attributes
     * @return the started span
     */
    public Span span(String name, Fields fields)
    {
        return tracer.spanBuilder(name)
                .setAllAttributes(fields.toAttributes()).startSpan();
    }

    /**
     * Starts an item's root span in this stage. Its trace has the item's
     * own ID, so every stage's spans of an item are one trace with nothing
     * carried between them (DESIGN.md (lx)). It has no parent, even inside
     * another span.
     *
     * @param name   the span's name
     * @param itemId the item
     * @param fields its attributes, besides the item's ID
     * @return the started span
     */
    public Span itemSpan(String name, UUID itemId, Fields fields)
    {
        return itemSpan(name, itemId, fields, null, null);
    }

    /**
     * As {@link #itemSpan(String, UUID, Fields)}, for work already begun
     * and shared with other items.
     *
     * @param name   the span's name
     * @param itemId the item
     * @param fields its attributes, besides the item's ID
     * @param began  when the work began; null for now
     * @param shared the span of the work shared, which it links to; null
     *               for none
     * @return the started span
     */
    public Span itemSpan(String name, UUID itemId, Fields fields,
            Instant began, Span shared)
    {
        SpanBuilder builder = tracer.spanBuilder(name).setNoParent()
                .setAllAttributes(Fields.of(Attr.ITEM_ID, itemId)
                        .with(fields).toAttributes());
        if (began != null)
        {
            builder.setStartTimestamp(began);
        }
        if (shared != null)
        {
            builder.addLink(shared.getSpanContext());
        }
        ITEM_TRACE.set(traceId(itemId));
        try
        {
            return builder.startSpan();
        }
        finally
        {
            ITEM_TRACE.remove();
        }
    }

    /**
     * Records a span of work already done, beneath another.
     *
     * @param parent the span above it, not yet ended
     * @param name   the span's name
     * @param fields its attributes
     * @param began  when the work began
     * @param ended  when it ended
     */
    public void spanOf(Span parent, String name, Fields fields,
            Instant began, Instant ended)
    {
        tracer.spanBuilder(name).setParent(Context.root().with(parent))
                .setAllAttributes(fields.toAttributes())
                .setStartTimestamp(began).startSpan().end(ended);
    }

    /**
     * The trace ID of an item: its ID without the dashes. To find an
     * item's trace, search for that.
     *
     * @param itemId the item
     * @return 32 lower-case hex digits
     */
    public static String traceId(UUID itemId)
    {
        return TraceId.fromLongs(itemId.getMostSignificantBits(),
                itemId.getLeastSignificantBits());
    }

    /**
     * The trace ID for the root span this thread is starting, which the
     * SDK's ID generator asks for.
     *
     * @return the item's; null if the span is no item's root
     */
    public static String itemTrace()
    {
        return ITEM_TRACE.get();
    }

    /**
     * Marks a span failed, with an error code: no message or stack trace,
     * which could hold PHI.
     *
     * @param span the span
     * @param code why it failed; null for no code
     */
    public static void fail(Span span, ErrorCode code)
    {
        if (code != null)
        {
            span.setAttribute(Attr.ERROR_CODE.key(), code.name());
        }
        span.setStatus(StatusCode.ERROR);
    }

    /**
     * Marks a span failed, with the class of the exception that failed it:
     * not its message or stack trace, which could hold PHI.
     *
     * @param span  the span
     * @param error what failed it
     */
    public static void fail(Span span, Throwable error)
    {
        span.setAttribute(Attr.REASON.key(), error.getClass().getSimpleName());
        span.setStatus(StatusCode.ERROR);
    }

    // ---- audit events ----

    /**
     * Records an audit event of something that happened as expected.
     *
     * @param event  the event's name, such as {@code file.split}
     * @param fields its attributes
     */
    public void audit(String event, Fields fields)
    {
        audit(event, Severity.INFO, fields);
    }

    /**
     * Records an audit event as a warning: something went wrong, but
     * processing carries on.
     *
     * @param event  the event's name, such as {@code record.failed}
     * @param fields its attributes
     */
    public void auditWarn(String event, Fields fields)
    {
        audit(event, Severity.WARN, fields);
    }

    /**
     * Records an audit event as an error: a file, or the connector, failed.
     *
     * @param event  the event's name, such as {@code file.failed}
     * @param fields its attributes
     */
    public void auditError(String event, Fields fields)
    {
        audit(event, Severity.ERROR, fields);
    }

    /**
     * Records an audit event in the journal, then as an OpenTelemetry log
     * record carrying where the journal placed it ({@code sdh.chain_id},
     * {@code sdh.audit_seq}), and writes it to the console log. An event
     * held for a journal not yet open is exported without them.
     *
     * @param event    the event's name
     * @param severity how serious it is
     * @param fields   its attributes
     */
    private void audit(String event, Severity severity, Fields fields)
    {
        AuditJournal.Event entry = new AuditJournal.Event(Instant.now(),
                "sdh.audit." + event, severity.name(), fields.toStrings());
        AuditJournal target;
        boolean warn = false;
        synchronized (EARLY)
        {
            target = journal;
            if (target == null)
            {
                early.addLast(entry);
                warn = !warned && early.size() > EARLY_WARNING;
                warned |= warn;
            }
        }
        if (warn)
        {
            LOG.warn("More than {} audit events are held for an audit journal"
                    + " not yet installed; none is dropped, but a process"
                    + " must install one, or none", EARLY_WARNING);
        }
        AuditJournal.Position placed =
                target == null ? null : target.place(entry);
        LogRecordBuilder record = eventLogger.logRecordBuilder()
                .setEventName("sdh.audit." + event)
                .setSeverity(severity)
                .setBody(event)
                .setAllAttributes(fields.toAttributes());
        if (placed != null)
        {
            record.setAttribute(Attr.CHAIN_ID.key(),
                    placed.chainId().toString());
            record.setAttribute(Attr.AUDIT_SEQ.key(), placed.seq());
        }
        record.emit();
        String line = event + fields.toLogString();
        switch (severity)
        {
            case ERROR -> AUDIT_LOG.error(line);
            case WARN -> AUDIT_LOG.warn(line);
            default -> AUDIT_LOG.info(line);
        }
    }

    // ---- metrics ----

    /**
     * Counts source bytes read.
     *
     * @param bytes how many were read
     * @param stage the stage that read them: {@code split} or {@code archive}
     */
    public void bytesRead(long bytes, String stage)
    {
        bytesRead.add(bytes, Fields.of(Attr.STAGE, stage).toAttributes());
    }

    /**
     * Counts committed records.
     *
     * @param records how many were committed
     * @param format  the format of their file
     */
    public void recordsStored(long records, String format)
    {
        recordsStored.add(records,
                Fields.of(Attr.FORMAT, format).toAttributes());
    }

    /**
     * Counts records a record stage committed and registered, which have no
     * file format of their own.
     *
     * @param records how many were committed
     */
    public void recordsStored(long records)
    {
        recordsStored.add(records);
    }

    /**
     * Counts {@code record.stored} messages the broker acknowledged.
     *
     * @param messages how many were acknowledged
     */
    public void recordsPublished(long messages)
    {
        recordsPublished.add(messages);
    }

    /**
     * Counts a record stored in its original form after failing
     * conversion.
     *
     * @param code   why conversion failed
     * @param format the format of its file
     */
    public void recordFailed(ErrorCode code, String format)
    {
        recordsFailed.add(1, Fields.of(Attr.ERROR_CODE, code)
                .with(Attr.FORMAT, format).toAttributes());
    }

    /**
     * Counts the issues raised on a record stored, by its stage, each
     * issue's rule ID and its severity (an issue with no rule ID counts as
     * {@code none}).
     *
     * @param stage  the stage that stored it
     * @param issues its issues, as its row keeps them
     */
    public void recordIssues(String stage, List<RecordIssue> issues)
    {
        for (RecordIssue issue : issues)
        {
            recordIssues.add(1, Fields.of(Attr.STAGE, stage)
                    .with(Attr.RULE, issue.rule() == null ? "none"
                            : issue.rule())
                    .with(Attr.SEVERITY, issue.severity().label())
                    .toAttributes());
        }
    }

    /**
     * Counts an item landed and announced with {@code item.landed}, and its
     * bytes.
     *
     * @param intake the intake it came in through
     * @param kind   its kind, as on the wire
     * @param bytes  its size
     */
    public void itemLanded(String intake, String kind, long bytes)
    {
        Attributes attributes =
                Fields.of(Attr.INTAKE, intake).with(Attr.KIND, kind)
                        .toAttributes();
        itemsLanded.add(1, attributes);
        bytesLanded.add(bytes, attributes);
    }

    /**
     * Counts messages or pushes sent again and recognised as already
     * landed, so not landed again.
     *
     * @param intake the intake they came in through
     * @param count  how many
     */
    public void duplicatesSkipped(String intake, long count)
    {
        if (count > 0)
        {
            duplicatesSkipped.add(count,
                    Fields.of(Attr.INTAKE, intake).toAttributes());
        }
    }

    /**
     * Counts a record whose security labels the configured floor added to
     * or raised (DS4P-TAGGING.md §5.9).
     *
     * @param intake the intake it came in through
     */
    public void labelsApplied(String intake)
    {
        labelsApplied.add(1, Fields.of(Attr.INTAKE, intake).toAttributes());
    }

    /**
     * Counts records a tier-0 view left out or refused because their rows'
     * labels restrict them (DS4P-TAGGING.md §5.9).
     *
     * @param stage the stage whose view it was
     * @param count how many
     */
    public void labelsRestricted(String stage, long count)
    {
        if (count > 0)
        {
            labelsRestricted.add(count,
                    Fields.of(Attr.STAGE, stage).toAttributes());
        }
    }

    /**
     * Counts a read the lockbox decided (LOCKBOX.md §6.10).
     *
     * @param outcome {@code restricted}, {@code partial},
     *                {@code overridden} or {@code accessed}
     */
    public void restrictionRead(String outcome)
    {
        restrictionReads.add(1, Fields.of(Attr.OUTCOME, outcome)
                .toAttributes());
    }

    /**
     * Counts a Consent the register received (LOCKBOX.md §6.10).
     *
     * @param outcome what it did, or {@code refused}
     */
    public void restrictionReceived(String outcome)
    {
        restrictionsReceived.add(1, Fields.of(Attr.OUTCOME, outcome)
                .toAttributes());
    }

    /**
     * Counts an override grant put in force (LOCKBOX.md §6.10).
     *
     * @param ground its ground
     */
    public void restrictionOverridden(String ground)
    {
        restrictionsOverridden.add(1, Fields.of(Attr.GROUND, ground)
                .toAttributes());
    }

    /**
     * Counts a time the register couldn't be reached (LOCKBOX.md §6.10,
     * L8): an alert fires on it.
     *
     * @param stage the stage
     */
    public void restrictionsUnavailable(String stage)
    {
        restrictionsUnavailable.add(1, Fields.of(Attr.STAGE, stage)
                .toAttributes());
    }

    /**
     * Counts a run of one of a stage's duties that ended (DESIGN.md (lk)):
     * an alert fires when none has for over an hour, as when the pod that
     * does them is stuck, and another when runs fail and none does its
     * work (DESIGN.md (lw)).
     *
     * @param duty   {@code claim_sweep}, {@code reconcile} or
     *               {@code maintenance}
     * @param result what came of it
     */
    public void dutyRan(String duty, DutyResult result)
    {
        dutyRuns.add(1, dutyFields(duty, result));
    }

    /**
     * A duty's attributes.
     *
     * @param duty   the duty
     * @param result what came of a run
     * @return the attributes
     */
    private static Attributes dutyFields(String duty, DutyResult result)
    {
        return Fields.of(Attr.DUTY, duty)
                .with(Attr.RESULT, result.name().toLowerCase(Locale.ROOT))
                .toAttributes();
    }

    /**
     * Starts a duty's counters at 0, one for each result. Each pod that may
     * do the duty does so
     * as it starts, whether it does it or waits, so the alert's series is
     * there even if the pod doing it is stuck before its first run ends,
     * or can't send its metrics.
     *
     * @param duty the duty, as {@link #dutyRan} names it
     */
    public void dutyAtZero(String duty)
    {
        for (DutyResult result : DutyResult.values())
        {
            dutyRuns.add(0, dutyFields(duty, result));
        }
    }

    /**
     * Starts the lockbox's counters an alert watches at 0 (LOCKBOX.md
     * §6.10): a counter's series otherwise begins at its first count, and
     * Prometheus's {@code increase()} has no earlier point to measure it
     * from, so a pod's first refused file, or first time the register is
     * unreachable, would never fire its alert.
     *
     * @param stage    the stage, as {@link #restrictionsUnavailable} names
     *                 it
     * @param outcomes the consent feed's outcomes, {@code taken} and each
     *                 refusal; empty if the stage reads no feed
     */
    public void lockboxCountersAtZero(String stage,
            Collection<String> outcomes)
    {
        restrictionsUnavailable.add(0, Fields.of(Attr.STAGE, stage)
                .toAttributes());
        for (String outcome : outcomes)
        {
            consentFeedFiles.add(0, Fields.of(Attr.OUTCOME, outcome)
                    .toAttributes());
        }
    }

    /**
     * Counts a consent feed file read (LOCKBOX.md §6.2).
     *
     * @param outcome {@code taken}, or why it was refused
     */
    public void consentFeedFile(String outcome)
    {
        consentFeedFiles.add(1, Fields.of(Attr.OUTCOME, outcome)
                .toAttributes());
    }

    /**
     * Records how many messages a landed batch held.
     *
     * @param intake   the intake
     * @param messages the messages landed in it
     */
    public void batchLanded(String intake, long messages)
    {
        batchSize.record(messages,
                Fields.of(Attr.INTAKE, intake).toAttributes());
    }

    /**
     * Records how long listing the source took.
     *
     * @param intake the intake
     * @param nanos  how long, in nanoseconds
     */
    public void listed(String intake, long nanos)
    {
        listDuration.record(nanos / NANOS_PER_SECOND,
                Fields.of(Attr.INTAKE, intake).toAttributes());
    }

    /**
     * Counts an HTTP push by its result, and records how long it waited for
     * the intake.
     *
     * @param intake     the intake
     * @param result     what happened to it, such as {@code landed}
     * @param waitNanos  how long it waited for the intake, in nanoseconds
     */
    public void pushed(String intake, String result, long waitNanos)
    {
        Fields fields = Fields.of(Attr.INTAKE, intake);
        pushRequests.add(1, fields.with(Attr.RESULT, result).toAttributes());
        pushWait.record(waitNanos / NANOS_PER_SECOND, fields.toAttributes());
    }

    /**
     * Counts a client certificate's revocation check (DESIGN.md (jm)).
     *
     * @param listener where it was checked, such as {@code control}
     * @param result   {@code good}, {@code revoked}, {@code
     *                 unavailable_refused} or {@code unavailable_allowed}
     * @param source   where the status came from: {@code crl}, {@code
     *                 ocsp}, {@code ocsp_cache} or {@code none}
     */
    public void revocationChecked(String listener, String result,
            String source)
    {
        revocationChecks.add(1, Fields.of(Attr.LISTENER, listener)
                .with(Attr.RESULT, result)
                .with(Attr.REVOCATION_SOURCE, source).toAttributes());
    }

    /**
     * Counts a fetch of a revocation list (DESIGN.md (jm)).
     *
     * @param listener where the list is used, such as {@code control}
     * @param result   {@code ok} or {@code failed}
     */
    public void crlFetched(String listener, String result)
    {
        crlFetches.add(1, Fields.of(Attr.LISTENER, listener)
                .with(Attr.RESULT, result).toAttributes());
    }

    /**
     * Starts the revocation counters two alerts watch at 0 for a listener
     * ({@code SdhClientRevocationUnavailable}, {@code SdhCrlFetchFailing}):
     * a counter's series otherwise begins at its first count, and
     * Prometheus's {@code increase()} has no earlier point to measure it
     * from, so a pod's first unavailable check or failed fetch would never
     * fire its alert. An unavailable check has no source, so {@code none}.
     *
     * @param listener where checks are made, such as {@code control}
     */
    public void revocationCountersAtZero(String listener)
    {
        for (String result : List.of("unavailable_refused",
                "unavailable_allowed"))
        {
            revocationChecks.add(0, Fields.of(Attr.LISTENER, listener)
                    .with(Attr.RESULT, result)
                    .with(Attr.REVOCATION_SOURCE, "none").toAttributes());
        }
        for (String result : List.of("ok", "failed"))
        {
            crlFetches.add(0, Fields.of(Attr.LISTENER, listener)
                    .with(Attr.RESULT, result).toAttributes());
        }
    }

    /**
     * Starts the failed-item counter {@code SdhFailuresRising} watches at
     * 0 for each code an item can fail with in a stage, so a pod's first
     * failures are in the alert's rate (see {@link
     * #revocationCountersAtZero}).
     *
     * @param stage the stage items fail in, such as {@code split}
     * @param codes the codes they can fail with there
     */
    public void itemsFailedAtZero(String stage, Collection<ErrorCode> codes)
    {
        for (ErrorCode code : codes)
        {
            itemsFailed.add(0, Fields.of(Attr.ERROR_CODE, code)
                    .with(Attr.STAGE, stage).toAttributes());
        }
    }

    /**
     * Starts a stage's recorded-failure counter, which {@code
     * SdhFailuresRising} watches, at 0 (see {@link
     * #revocationCountersAtZero}).
     *
     * @param stage the stage
     */
    public void failuresRecordedAtZero(String stage)
    {
        failuresRecorded.add(0, Fields.of(Attr.STAGE, stage).toAttributes());
    }

    /**
     * Starts the count of one rule's issues, which an alert watches, at 0
     * (see {@link #revocationCountersAtZero}).
     *
     * @param stage    the stage
     * @param rule     the rule
     * @param severity the issues' severity
     */
    public void recordIssuesAtZero(String stage, String rule,
            RecordIssue.Severity severity)
    {
        recordIssues.add(0, Fields.of(Attr.STAGE, stage)
                .with(Attr.RULE, rule)
                .with(Attr.SEVERITY, severity.label()).toAttributes());
    }

    /** Counts a file processed to the end. */
    public void itemCompleted()
    {
        itemsCompleted.add(1);
    }

    /**
     * Counts a failed file.
     *
     * @param code  why it failed
     * @param stage the stage it failed in, such as {@code split}
     */
    public void itemFailed(ErrorCode code, String stage)
    {
        itemsFailed.add(1, Fields.of(Attr.ERROR_CODE, code)
                .with(Attr.STAGE, stage).toAttributes());
    }

    /**
     * Counts a record received again under a different version than it
     * was stored with.
     *
     * @param stage the stage
     */
    public void versionDiffers(String stage)
    {
        versionDiffers.add(1, Fields.of(Attr.STAGE, stage).toAttributes());
    }

    /**
     * Counts a record stored after a newer one at its place (STAGES.md
     * §15.8.3).
     *
     * @param stage the stage
     */
    public void supersededOnArrival(String stage)
    {
        supersededOnArrival.add(1,
                Fields.of(Attr.STAGE, stage).toAttributes());
    }

    /**
     * Counts an object a reprocess processed again (STAGES.md §15.8.8).
     *
     * @param stage   the stage
     * @param cause   why: {@code reprocess}
     * @param outcome {@code stored} or {@code failed}
     */
    public void reprocessed(String stage, String cause, String outcome)
    {
        reprocessed.add(1, Fields.of(Attr.STAGE, stage).with(Attr.CAUSE, cause)
                .with(Attr.OUTCOME, outcome).toAttributes());
    }

    /**
     * Counts a failure recorded in a stage's fail store.
     *
     * @param stage the stage
     */
    public void failureRecorded(String stage)
    {
        failuresRecorded.add(1, Fields.of(Attr.STAGE, stage).toAttributes());
    }

    /** Counts an item the split stage held (STAGES.md §14.3). */
    public void itemHeld()
    {
        itemsHeld.add(1);
    }

    /**
     * Counts a generation the split stage stopped part way for a newer one
     * (STAGES.md §15.8.6).
     */
    public void generationInterrupted()
    {
        generationsInterrupted.add(1);
    }

    /**
     * Records how long a commit took.
     *
     * @param nanos how long, in nanoseconds
     * @param table the table committed to
     */
    public void commitDuration(long nanos, String table)
    {
        commitDuration.record(nanos / NANOS_PER_SECOND,
                Fields.of(Attr.TABLE, table).toAttributes());
    }

    /**
     * Records how long publishing a batch's messages took.
     *
     * @param nanos how long, in nanoseconds
     */
    public void publishDuration(long nanos)
    {
        publishDuration.record(nanos / NANOS_PER_SECOND);
    }

    /**
     * Records how long a step of a stage's work took (docs/PERFORMANCE.md
     * §10): a batch's for a step done once per batch, a record's for one
     * done per record.
     *
     * @param stage the stage, such as {@code convert}
     * @param phase the step, such as {@code process} or {@code commit}
     * @param nanos how long, in nanoseconds
     */
    public void phaseDuration(String stage, String phase, long nanos)
    {
        phaseDuration.record(nanos / NANOS_PER_SECOND,
                Fields.of(Attr.STAGE, stage).with(Attr.PHASE, phase)
                        .toAttributes());
    }

    /** Counts a file as being processed, until it is finished. */
    public void itemStartedProcessing()
    {
        itemsInProgress.incrementAndGet();
    }

    /**
     * Counts a file as no longer being processed, and resets the progress
     * gauge to 0.
     */
    public void itemFinishedProcessing()
    {
        itemsInProgress.decrementAndGet();
        progressPerMillion.set(0);
    }

    /**
     * Records how far the file being split has got.
     *
     * @param offset how many of its bytes have been split
     * @param size   the file's size in bytes; 0 or less counts as done
     */
    public void progress(long offset, long size)
    {
        progressPerMillion.set(size <= 0 ? WHOLE_FILE
                : Math.min(WHOLE_FILE, offset * WHOLE_FILE / size));
    }

    /**
     * Adds a gauge whose value comes from the application, such as
     * {@code sdh.inbound.oldest_file_age}.
     *
     * @param name        the gauge's name
     * @param unit        its unit, such as {@code s}
     * @param description what it measures
     * @param value       gives its value each time it is read
     */
    public void gauge(String name, String unit, String description,
            LongSupplier value)
    {
        meter.gaugeBuilder(name).ofLongs().setUnit(unit)
                .setDescription(description)
                .buildWithCallback(measurement ->
                        measurement.record(value.getAsLong()));
    }

    /**
     * Adds a gauge whose value comes from the application, with
     * attributes, such as the intake it describes.
     *
     * @param name        the gauge's name
     * @param unit        its unit, such as {@code s}
     * @param description what it measures
     * @param fields      its attributes
     * @param value       gives its value each time it is read
     */
    public void gauge(String name, String unit, String description,
            Fields fields, LongSupplier value)
    {
        Attributes attributes = fields.toAttributes();
        meter.gaugeBuilder(name).ofLongs().setUnit(unit)
                .setDescription(description)
                .buildWithCallback(measurement ->
                        measurement.record(value.getAsLong(), attributes));
    }
}
