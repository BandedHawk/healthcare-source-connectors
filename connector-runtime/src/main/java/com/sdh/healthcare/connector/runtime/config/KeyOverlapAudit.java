/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.config;

import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageOpener.KeyRole;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Audits a key replacement's overlap (KEYS.md §5): its start, each key
 * still read with while it lasts, and its end. A drain may open thousands
 * of messages under the old keys, so reads are counted: the first under
 * each key is audited at once ({@code keys.previous_key_read}), then the
 * reads since, at most once a minute, and those left at the end or when
 * the stage stops.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class KeyOverlapAudit
        implements MessageOpener.OverlapListener, AutoCloseable
{

    /** The shortest time between two audits of one key's reads. */
    static final Duration EVERY = Duration.ofMinutes(1);

    /** When the overlap ends. */
    private final Instant until;

    /** Tells the time. */
    private final Clock clock;

    /** The reads not yet audited, by role and key ID. */
    private final Map<String, Reads> reads = new LinkedHashMap<>();

    /** Whether the end has been audited. */
    private boolean ended;

    /**
     * One old key's reads.
     *
     * @param role       which key it is
     * @param kid        its ID
     * @param unreported reads not yet audited
     * @param reported   when its reads were last audited; null if never
     */
    private record Reads(KeyRole role, String kid, long unreported,
            Instant reported)
    {
    }

    /**
     * Creates the audit of an overlap.
     *
     * @param until when the overlap ends
     * @param clock tells the time
     */
    KeyOverlapAudit(Instant until, Clock clock)
    {
        this.until = until;
        this.clock = clock;
    }

    /**
     * Audits the start of an overlap for one of the stage's keys: the new
     * key is the one it opens messages with, and the old one is still
     * accepted until {@code until}.
     *
     * @param role     which key is being replaced
     * @param kid      the new key's ID
     * @param previous the old key's ID
     * @param until    when the old key stops being accepted
     */
    static void started(KeyRole role, String kid, String previous,
            Instant until)
    {
        Telemetry.get().audit("keys.overlap_started",
                Fields.of(Attr.KEY_ROLE, role.wireName())
                        .with(Attr.KID, kid)
                        .with(Attr.KID_PREVIOUS, previous)
                        .with(Attr.OVERLAP_UNTIL, until.toString()));
    }

    /**
     * Audits a stage started with an overlap whose end has passed: the old
     * keys aren't loaded, and open nothing; its settings are left to remove.
     *
     * @param until when the overlap ended
     */
    static void endedBeforeStart(Instant until)
    {
        Telemetry.get().auditWarn("keys.overlap_expired",
                Fields.of(Attr.OVERLAP_UNTIL, until.toString()));
    }

    @Override
    public synchronized void read(KeyRole role, String kid)
    {
        Instant now = clock.instant();
        String key = role.wireName() + "/" + kid;
        Reads was = reads.getOrDefault(key,
                new Reads(role, kid, 0, null));
        long unreported = was.unreported() + 1;
        if (was.reported() == null
                || !now.isBefore(was.reported().plus(EVERY)))
        {
            audit(role, kid, unreported);
            reads.put(key, new Reads(role, kid, 0, now));
        }
        else
        {
            reads.put(key, new Reads(role, kid, unreported,
                    was.reported()));
        }
    }

    @Override
    public synchronized void ended()
    {
        if (ended)
        {
            return;
        }
        ended = true;
        flush();
        Telemetry.get().audit("keys.overlap_ended",
                Fields.of(Attr.OVERLAP_UNTIL, until.toString())
                        .with(Attr.REASON, "until_passed"));
    }

    /** Audits the reads not yet audited, as the stage stops. */
    @Override
    public synchronized void close()
    {
        flush();
    }

    /** Audits every key's reads not yet audited. */
    private void flush()
    {
        Instant now = clock.instant();
        reads.replaceAll((key, was) ->
        {
            if (was.unreported() == 0)
            {
                return was;
            }
            audit(was.role(), was.kid(), was.unreported());
            return new Reads(was.role(), was.kid(), 0, now);
        });
    }

    /**
     * Audits reads with an old key.
     *
     * @param role  which key it is
     * @param kid   its ID
     * @param count how many messages it opened since the last audit
     */
    private static void audit(KeyRole role, String kid, long count)
    {
        Telemetry.get().audit("keys.previous_key_read",
                Fields.of(Attr.KEY_ROLE, role.wireName())
                        .with(Attr.KID, kid)
                        .with(Attr.COUNT, count));
    }
}
