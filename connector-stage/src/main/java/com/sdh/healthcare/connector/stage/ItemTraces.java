/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * The spans of the items one batch of a record stage touches (DESIGN.md
 * (lx)). Each item gets a root span in its own trace, {@code
 * <stage>.item}, with at most three beneath it: {@code record.process},
 * {@code storage.commit} and {@code publish.batch}. An item of many
 * records gets one root span a batch, never one a record, so its trace
 * stays small.
 *
 * <p>The spans are made when the batch ends, from the times noted. A
 * commit or a send is shared by the batch's items, so each item's span of
 * it has the same times.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class ItemTraces
{

    /** The steps with a span of their own. */
    enum Step
    {

        /** Reading and transforming the item's records. */
        PROCESS("record.process"),

        /** Committing the batch's records to the table. */
        COMMIT("storage.commit"),

        /** Sending the records' messages on. */
        PUBLISH("publish.batch");

        /** The span's name. */
        private final String span;

        /**
         * Creates the step.
         *
         * @param span the span's name
         */
        Step(String span)
        {
            this.span = span;
        }
    }

    /**
     * When a step began and ended.
     *
     * @param began when it began
     * @param ended when it ended
     */
    private record Time(Instant began, Instant ended)
    {

        /**
         * The time covering this one and another.
         *
         * @param other the other
         * @return from the first beginning to the last end
         */
        Time cover(Time other)
        {
            return new Time(
                    began.isBefore(other.began) ? began : other.began,
                    ended.isAfter(other.ended) ? ended : other.ended);
        }
    }

    /** What the batch did for an item. */
    private static final class Touched
    {

        /** Its steps' times. */
        private final Map<Step, Time> steps = new LinkedHashMap<>();

        /** How many of its records were made. */
        private int count;

        /** How many of those failed. */
        private int failed;

        /** The first failure's error code; null if none failed. */
        private String error;
    }

    /** The stage. */
    private final String stage;

    /** When the batch began. */
    private final Instant began = Instant.now();

    /** The items, in the order touched. */
    private final Map<UUID, Touched> items = new LinkedHashMap<>();

    /**
     * Starts a batch's.
     *
     * @param stage the stage
     */
    ItemTraces(String stage)
    {
        this.stage = stage;
    }

    /**
     * Notes an item the batch has a record or the total of.
     *
     * @param itemId the item
     */
    synchronized void touched(UUID itemId)
    {
        items.computeIfAbsent(itemId, key -> new Touched());
    }

    /**
     * Notes a record made.
     *
     * @param itemId its item
     * @param start  when it was begun
     * @param error  its error code; null if it passed
     */
    synchronized void made(UUID itemId, Instant start, String error)
    {
        step(Step.PROCESS, Set.of(itemId), start);
        Touched item = items.get(itemId);
        item.count++;
        if (error != null)
        {
            item.failed++;
            item.error = item.error == null ? error : item.error;
        }
    }

    /**
     * Notes a step just ended.
     *
     * @param step    the step
     * @param itemIds the items it was for
     * @param start   when it was begun
     */
    synchronized void step(Step step, Collection<UUID> itemIds,
            Instant start)
    {
        Time time = new Time(start, Instant.now());
        for (UUID itemId : itemIds)
        {
            touched(itemId);
            items.get(itemId).steps.merge(step, time, Time::cover);
        }
    }

    /**
     * Makes the spans, as the batch ends.
     *
     * @param done      whether the batch ended well
     * @param completed the items it completed
     * @param failure   what failed the batch; null if nothing did
     */
    synchronized void end(boolean done, Set<UUID> completed,
            Exception failure)
    {
        Telemetry telemetry = Telemetry.get();
        items.forEach((itemId, item) ->
        {
            String result = !done ? "abandoned"
                    : completed.contains(itemId) ? "COMPLETED"
                            : "INCOMPLETE";
            Span span = telemetry.itemSpan(stage + ".item", itemId,
                    Fields.of(Attr.STAGE, stage)
                            .with(Attr.COUNT, item.count)
                            .with(Attr.FAILED_COUNT, item.failed)
                            .with(Attr.RESULT, result), began, null);
            item.steps.forEach((step, time) -> telemetry.spanOf(span,
                    step.span, Fields.of(Attr.STAGE, stage), time.began(),
                    time.ended()));
            if (item.error != null)
            {
                span.setAttribute(Attr.ERROR_CODE.key(), item.error);
                span.setStatus(StatusCode.ERROR);
            }
            if (failure != null)
            {
                Telemetry.fail(span, failure);
            }
            else if (!done)
            {
                span.setStatus(StatusCode.ERROR);
            }
            span.end();
        });
    }
}
