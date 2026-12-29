/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.Payload;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.stage.admin.AccountingCommands;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Closes accounting periods (docs/PIPELINE-ACCOUNTING.md §4, §12), at the
 * landing node, after each of its scheduled counts.
 *
 * <p>A period closes once every stage has counted it after it ended,
 * nothing is in progress at any stage, and the counts are the same as the
 * run before, an interval earlier: so a document passed on by one stage
 * and not yet taken in by the next, in flight between them, is never
 * taken for a loss. It closes {@code CLOSED} if balanced with no failure
 * open, otherwise {@code CLOSED WITH EXCEPTIONS}. Its report is signed with
 * the pipeline's accounting key, as a JWS, and written beside the report
 * itself to the audit archive's locked store, under the shared control
 * schema's name and {@code accounting/};
 * then its standing is kept, and {@code accounting.period_closed} audited
 * with the report's digest. A period past its deadline and not closed is
 * noted and audited, {@code accounting.period_late}, once, and its count
 * kept for the alert; it is counted until it closes.
 *
 * <p>After closing (§13): a period closed with exceptions is watched by
 * the stages with a fail store, which keep its failures' changes and their
 * open failures in the shared schema. Each run here signs a period's new
 * changes into its next amendment, kept beside its report as
 * {@code <period>/amendment-<n>}, chained to the report and the amendment
 * before by their digests; never a rewrite of the report. A period whose
 * failures are all resolved, with no unexplained line, becomes
 * {@code CLOSED}. Each acknowledgement taken through the control API is
 * signed here too, as {@code <period>/acknowledgement}, and the periods
 * closed with exceptions and not acknowledged in time are counted for the
 * alert.
 *
 * <p>Not thread-safe: run from the accounting duty's one thread.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingCloser
{
    /** The reports' directory in the archive's scope. */
    static final String DIRECTORY = "accounting/";

    /**
     * How long after a period ends its counts must have been made, beyond
     * a grouped item's wait for its commit.
     */
    static final Duration SETTLE = Duration.ofMinutes(1);

    /** The most changes an amendment lists for a stage; the rest counted. */
    static final int LISTED = 1_000;

    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(AccountingCloser.class);

    /** The counts kept. */
    private final AccountingCounts counts;

    /** The periods' standing. */
    private final AccountingCloses closes;

    /** The failures' changes after closing; null for none. */
    private final AccountingChanges changes;

    /** Where the signed reports are kept. */
    private final AuditArchive archive;

    /** Signs the reports. */
    private final JWSSigner signer;

    /** The accounting key's ID. */
    private final String kid;

    /** The accounting key's fingerprint, for the report. */
    private final String keySha256;

    /** The pipeline, for the report. */
    private final String pipeline;

    /** The settings: the periods and the deadline. */
    private final AccountingSettings settings;

    /** The time. */
    private final Clock clock;

    /** Each period's counts at the last run, while it could close. */
    private final Map<String, String> lastSeen = new HashMap<>();

    /** How many periods were late at the last run. */
    private volatile long late;

    /**
     * How many periods closed with exceptions were not acknowledged in
     * time at the last run.
     */
    private volatile long unacknowledged;

    /**
     * Makes the closer.
     *
     * @param counts    the counts kept
     * @param closes    the periods' standing
     * @param changes   the failures' changes after closing; null for no
     *                  amendments
     * @param archive   the audit archive, its scope the shared control
     *                  schema
     * @param signer    signs with the accounting key
     * @param kid       the key's ID
     * @param keySha256 its public half's fingerprint, in hex
     * @param pipeline  the pipeline
     * @param settings  the settings
     * @param clock     the time
     */
    public AccountingCloser(AccountingCounts counts, AccountingCloses closes,
            AccountingChanges changes, AuditArchive archive,
            JWSSigner signer, String kid, String keySha256, String pipeline,
            AccountingSettings settings, Clock clock)
    {
        this.counts = counts;
        this.closes = closes;
        this.changes = changes;
        this.archive = archive;
        this.signer = signer;
        this.kid = kid;
        this.keySha256 = keySha256;
        this.pipeline = pipeline;
        this.settings = settings;
        this.clock = clock;
    }

    /**
     * How many periods were late at the last run, for the alert.
     *
     * @return the count
     */
    public long late()
    {
        return late;
    }

    /**
     * How many periods closed with exceptions were not acknowledged within
     * {@code sdh.accounting.acknowledge-within} at the last run, for the
     * alert.
     *
     * @return the count
     */
    public long unacknowledged()
    {
        return unacknowledged;
    }

    /**
     * Closes each period that can, notes each that is late, amends those
     * closed with exceptions whose failures changed, and signs the
     * acknowledgements taken.
     *
     * @return the periods closed
     * @throws JOSEException if a report can't be signed
     */
    public int run() throws JOSEException
    {
        closes.createIfMissing();
        Instant now = clock.instant();
        AccountingPeriod periods = settings.periods();
        int closed = 0;
        for (String period : closes.unclosed())
        {
            AccountingPeriod.Span span = periods.containing(
                    Instant.parse(period));
            if (!span.name().equals(period)
                    || span.end().plus(SETTLE).isAfter(now))
            {
                // Of other periods than this pipeline's settings, or not
                // over.
                continue;
            }
            List<PointCount> kept = counts.of(period);
            AccountingBalance.Verdict verdict = AccountingBalance.of(period,
                    settings.stages(), kept);
            String seen = settled(verdict, span) ? fingerprint(kept) : null;
            String before = seen == null ? lastSeen.remove(period)
                    : lastSeen.put(period, seen);
            if (seen != null && seen.equals(before))
            {
                if (close(span, verdict, now))
                {
                    closed++;
                }
                lastSeen.remove(period);
                continue;
            }
            if (!span.end().plus(settings.deadline()).isAfter(now)
                    && closes.markLate(period, now))
            {
                LOG.warn("accounting.period_late period={} reasons={}",
                        period, verdict.reasons().size());
                Telemetry.get().audit("accounting.period_late",
                        Fields.of(Attr.PERIOD, period).with(Attr.STATE,
                                verdict.state().name()).with(Attr.COUNT,
                                        (long) verdict.reasons().size()));
            }
        }
        late = closes.lateCount();
        if (changes != null)
        {
            changes.createIfMissing();
            for (AccountingCloses.Row row : closes.amendable())
            {
                amend(row, now);
            }
        }
        for (AccountingCloses.Row row : closes.acknowledgementsToSign())
        {
            signAcknowledgement(row);
        }
        unacknowledged = closes.unacknowledged(
                now.minus(settings.acknowledgeWithin()));
        return closed;
    }

    /**
     * Signs a period's new failure changes into its next amendment.
     *
     * @param row the period's standing
     * @param now the time
     * @return true if an amendment was made
     * @throws JOSEException if it can't be signed
     */
    boolean amend(AccountingCloses.Row row, Instant now) throws JOSEException
    {
        AccountingChanges.Snapshot seen = changes.snapshot(row.period());
        if (seen.pending().isEmpty())
        {
            return false;
        }
        // Each stage's open failures: as it last reported them, or as it
        // counted them at the close if it hasn't reported since.
        Map<String, Long> open = new TreeMap<>();
        // Exceptions no change resolves (§14): not as declared, which
        // stays until the period is acknowledged.
        boolean kept = false;
        for (PointCount count : counts.of(row.period()))
        {
            if (count.failedOpen() > 0)
            {
                open.put(count.stage(), count.failedOpen());
            }
            kept |= count.mismatched() > 0;
        }
        open.putAll(seen.open());
        long openAfter = open.values().stream().mapToLong(Long::longValue)
                .sum();
        AccountingCloses.Standing standing = openAfter == 0
                && !row.unexplained() && !kept
                        ? AccountingCloses.Standing.CLOSED
                        : AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS;
        int number = row.amendments() + 1;
        String directory = directory(row.period());
        String previous = row.digest();
        if (number > 1)
        {
            previous = archive.readObject(directory + "amendment-"
                    + (number - 1) + ".jws").map(this::sha256Hex)
                    .orElse(null);
        }
        Map<String, Object> amendment = new LinkedHashMap<>();
        amendment.put("pipeline", pipeline);
        amendment.put("period", row.period());
        amendment.put("amendment", number);
        amendment.put("at", now.toString());
        amendment.put("key", Map.of("kid", kid, "sha256", keySha256));
        amendment.put("reportSha256", row.digest());
        amendment.put("previousSha256", previous);
        amendment.put("openBefore", row.openFailures());
        amendment.put("openAfter", openAfter);
        amendment.put("unexplained", row.unexplained());
        amendment.put("standing", standing.label());
        amendment.put("stages", stages(seen.pending(), open));
        byte[] json = JSONObjectUtils.toJSONString(amendment)
                .getBytes(StandardCharsets.UTF_8);
        byte[] jws = sign(json);
        String digest = sha256Hex(jws);
        archive.writeObject(directory + "amendment-" + number + ".json", json);
        archive.writeObject(directory + "amendment-" + number + ".jws", jws);
        if (!closes.amend(row.period(), number, openAfter, standing))
        {
            return false;
        }
        changes.markAmended(number, seen.pending());
        LOG.info("accounting.period_amended period={} amendment={}"
                + " changes={} open={} standing={}", row.period(), number,
                seen.pending().size(), openAfter, standing.name());
        Telemetry.get().audit("accounting.period_amended",
                Fields.of(Attr.PERIOD, row.period()).with(Attr.STATE,
                        standing.name()).with(Attr.COUNT,
                                (long) seen.pending().size())
                        .with(Attr.REPORT_DIGEST, digest));
        return true;
    }

    /**
     * An amendment's stages: each one's changes, up to {@link #LISTED},
     * and its open failures after them.
     *
     * @param pending the changes, oldest first
     * @param open    each stage's open failures after them
     * @return them, by stage
     */
    private static List<Map<String, Object>> stages(
            List<AccountingChanges.Change> pending, Map<String, Long> open)
    {
        Map<String, List<AccountingChanges.Change>> byStage = new TreeMap<>();
        for (AccountingChanges.Change change : pending)
        {
            byStage.computeIfAbsent(change.stage(), stage -> new ArrayList<>())
                    .add(change);
        }
        List<Map<String, Object>> stages = new ArrayList<>();
        for (Map.Entry<String, List<AccountingChanges.Change>> entry
                : byStage.entrySet())
        {
            List<AccountingChanges.Change> all = entry.getValue();
            Map<String, Object> stage = new LinkedHashMap<>();
            stage.put("stage", entry.getKey());
            stage.put("openAfter", open.getOrDefault(entry.getKey(), 0L));
            stage.put("changes", all.stream().limit(LISTED)
                    .map(change ->
                    {
                        Map<String, Object> listed = new LinkedHashMap<>();
                        if (change.recordId() != null)
                        {
                            // A delivery's change (§15): by gold's record.
                            listed.put("recordId", change.recordId());
                            listed.put("receipt", change.event());
                            listed.put("at", change.at().toString());
                            listed.put("from", change.from());
                            listed.put("to", change.to());
                            return listed;
                        }
                        listed.put("itemId", change.itemId().toString());
                        listed.put("seq", change.seq());
                        listed.put("event", change.event());
                        listed.put("at", change.at().toString());
                        listed.put("from", change.from());
                        listed.put("to", change.to());
                        return listed;
                    })
                    .toList());
            stage.put("notListed", Math.max(0, all.size() - LISTED));
            stages.add(stage);
        }
        return stages;
    }

    /**
     * Signs a period's acknowledgement (§13) and keeps it beside its
     * report.
     *
     * @param row the period's standing, acknowledged
     * @throws JOSEException if it can't be signed
     */
    void signAcknowledgement(AccountingCloses.Row row) throws JOSEException
    {
        Map<String, Object> acknowledgement = new LinkedHashMap<>();
        acknowledgement.put("pipeline", pipeline);
        acknowledgement.put("period", row.period());
        acknowledgement.put("key", Map.of("kid", kid, "sha256", keySha256));
        acknowledgement.put("reportSha256", row.digest());
        acknowledgement.put("amendments", row.amendments());
        acknowledgement.put("openFailures", row.openFailures());
        acknowledgement.put("unexplained", row.unexplained());
        acknowledgement.put("acknowledgedAt",
                row.acknowledgedAt().toString());
        acknowledgement.put("acknowledgedBy", row.acknowledgedBy());
        acknowledgement.put("ticket", row.ticket());
        acknowledgement.put("approvedBy", row.approvedBy());
        byte[] json = JSONObjectUtils.toJSONString(acknowledgement)
                .getBytes(StandardCharsets.UTF_8);
        byte[] jws = sign(json);
        String directory = directory(row.period());
        archive.writeObject(directory + "acknowledgement.json", json);
        archive.writeObject(directory + "acknowledgement.jws", jws);
        closes.signedAcknowledgement(row.period(), sha256Hex(jws));
        LOG.info("accounting.acknowledgement_signed period={}",
                row.period());
    }

    /**
     * A period's directory for its amendments and acknowledgement.
     *
     * @param period the period
     * @return it, in the archive's scope
     */
    static String directory(String period)
    {
        return DIRECTORY + period.replace(':', '-') + "/";
    }

    /**
     * Signs bytes with the accounting key, as a compact JWS.
     *
     * @param payload the bytes
     * @return the JWS
     * @throws JOSEException if they can't be signed
     */
    private byte[] sign(byte[] payload) throws JOSEException
    {
        JWSObject signed = new JWSObject(new JWSHeader.Builder(
                JWSAlgorithm.ES256).keyID(kid).build(), new Payload(payload));
        signed.sign(signer);
        return signed.serialize().getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * Bytes' SHA-256, in hex.
     *
     * @param bytes the bytes
     * @return the digest
     */
    private String sha256Hex(byte[] bytes)
    {
        return HexFormat.of().formatHex(sha256().digest(bytes));
    }

    /**
     * Whether a period's documents have all settled: every stage counted
     * it after it ended, none is in progress or has totals to come, and none
     * may be on its way between two stages. One held by an open failure, at
     * any stage, has settled: the period closes with it as an exception.
     *
     * @param verdict its balance
     * @param span    the period
     * @return true if it may close
     */
    static boolean settled(AccountingBalance.Verdict verdict,
            AccountingPeriod.Span span)
    {
        if (!verdict.missing().isEmpty()
                || verdict.state() == AccountingBalance.State.OPEN)
        {
            return false;
        }
        Instant after = span.end().plus(SETTLE);
        for (PointCount count : verdict.counts().values())
        {
            if (count.open() > 0 || count.totalsPending() > 0
                    || count.countedAt().isBefore(after))
            {
                return false;
            }
        }
        return true;
    }

    /**
     * Signs, keeps and notes a period's close.
     *
     * @param span    the period
     * @param verdict its balance
     * @param now     the time
     * @return true if this closed it; false if it already was
     * @throws JOSEException if the report can't be signed
     */
    private boolean close(AccountingPeriod.Span span,
            AccountingBalance.Verdict verdict, Instant now)
            throws JOSEException
    {
        // An open failure, or an exception at A (§14): something that
        // doesn't match what its producer declared.
        boolean failuresOpen = verdict.counts().values().stream()
                .anyMatch(count -> count.failedOpen() > 0
                        || count.mismatched() > 0);
        AccountingCloses.Standing standing =
                verdict.state() == AccountingBalance.State.BALANCED
                        && !failuresOpen ? AccountingCloses.Standing.CLOSED
                                : AccountingCloses.Standing
                                        .CLOSED_WITH_EXCEPTIONS;
        byte[] report = report(span, verdict, standing, now);
        byte[] jws = sign(report);
        String digest = sha256Hex(jws);
        String name = span.name().replace(':', '-');
        archive.writeObject(DIRECTORY + name + ".json", report);
        String location = archive.writeObject(DIRECTORY + name + ".jws",
                jws);
        long openFailures = verdict.counts().values().stream()
                .mapToLong(PointCount::failedOpen).sum();
        if (!closes.close(span.name(), standing, now, digest, location,
                openFailures,
                verdict.state() == AccountingBalance.State.UNEXPLAINED))
        {
            return false;
        }
        long items = verdict.counts().values().stream()
                .filter(count -> count.stage().equals("landing"))
                .mapToLong(PointCount::items).sum();
        LOG.info("accounting.period_closed period={} standing={} items={}"
                + " digest={}", span.name(), standing.name(), items, digest);
        Telemetry.get().audit("accounting.period_closed",
                Fields.of(Attr.PERIOD, span.name()).with(Attr.STATE,
                        standing.name()).with(Attr.COUNT, items)
                        .with(Attr.REPORT_DIGEST, digest));
        return true;
    }

    /**
     * A closed period's report (§3), as JSON.
     *
     * @param span     the period
     * @param verdict  its balance
     * @param standing how it closed
     * @param now      when
     * @return the bytes signed and kept
     */
    byte[] report(AccountingPeriod.Span span,
            AccountingBalance.Verdict verdict,
            AccountingCloses.Standing standing, Instant now)
    {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("pipeline", pipeline);
        report.put("period", span.name());
        report.put("end", span.end().toString());
        report.put("zone", settings.zone());
        report.put("standing", standing.label());
        report.put("closedAt", now.toString());
        report.put("key", Map.of("kid", kid, "sha256", keySha256));
        report.putAll(AccountingCommands.balance(verdict));
        report.put("countedAt", AccountingCommands.countedAt(verdict));
        report.put("roots", verdict.counts().values().stream()
                .map(count -> Map.of("stage", count.stage(), "in",
                        HexFormat.of().formatHex(
                                count.inDigest().merkleRoot()),
                        "out", HexFormat.of().formatHex(
                                count.outDigest().merkleRoot())))
                .toList());
        return JSONObjectUtils.toJSONString(report)
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * What a period's counts say, without when they were made: equal
     * twice running, nothing changed between.
     *
     * @param kept the counts
     * @return their digest, in hex
     */
    static String fingerprint(List<PointCount> kept)
    {
        MessageDigest sha256 = sha256();
        for (PointCount count : kept.stream().sorted((one, other) ->
                one.stage().compareTo(other.stage())).toList())
        {
            sha256.update(count.stage().getBytes(StandardCharsets.UTF_8));
            ByteBuffer numbers = ByteBuffer.allocate(Long.BYTES * 17);
            for (long number : new long[] {count.items(), count.in(),
                    count.passed(), count.refused(), count.failedOpen(),
                    count.failedDeclined(), count.failedSuperseded(),
                    count.inProgress(), count.late(), count.stuck(),
                    count.totalsPending(), count.unbalanced(),
                    count.unsignedSet(), count.unbalancedItems().size(),
                    count.undeclared(), count.mismatched(),
                    count.purged()})
            {
                numbers.putLong(number);
            }
            sha256.update(numbers.array());
            sha256.update(count.inDigest().toBytes());
            sha256.update(count.outDigest().toBytes());
        }
        return HexFormat.of().formatHex(sha256.digest());
    }

    /**
     * A SHA-256 hash.
     *
     * @return the hash
     * @throws IllegalStateException if the platform has none, which every
     *                               Java platform must
     */
    private static MessageDigest sha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException("SHA-256 is missing", missing);
        }
    }
}
