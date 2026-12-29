/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Reads many small files of a table at once, for a lookup, a compaction or
 * an operator's command that looks at every one of them. Such reads wait on
 * the store, not the CPU: one at a time, a table of 24,500 small files took
 * over half an hour to look through on S3 (docs/PERFORMANCE.md §17,
 * 2026-12-27).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class StoreReads
{

    /** How many are read at once: under the S3 client's 50 connections. */
    public static final int AT_ONCE = 32;

    /** Not created: holds the step. */
    private StoreReads()
    {
    }

    /**
     * Reads each item, {@value #AT_ONCE} at once, and hands what was read
     * to the caller's thread in the items' order. Only a few more than are
     * being read are held at a time, so what is read may be large.
     *
     * @param items the items
     * @param read  reads one, on a thread of its own; it may return null
     * @param take  takes an item and what was read of it, on this thread
     * @param <T>   an item
     * @param <R>   what is read of one
     * @throws RuntimeException what a read or the taking failed with; the
     *         reads not begun are dropped
     */
    public static <T, R> void inOrder(Iterable<? extends T> items,
            Function<? super T, ? extends R> read,
            BiConsumer<? super T, ? super R> take)
    {
        Deque<Pending<T, R>> pending = new ArrayDeque<>();
        ExecutorService pool = Executors.newFixedThreadPool(AT_ONCE,
                Thread.ofPlatform().name("sdh-store-reads-", 0).daemon()
                        .factory());
        try
        {
            for (T item : items)
            {
                pending.add(new Pending<>(item,
                        pool.submit(() -> read.apply(item))));
                if (pending.size() >= 2 * AT_ONCE)
                {
                    take(pending.remove(), take);
                }
            }
            while (!pending.isEmpty())
            {
                take(pending.remove(), take);
            }
        }
        finally
        {
            pool.shutdownNow();
        }
    }

    /**
     * Waits for one read, and hands it over.
     *
     * @param next the read
     * @param take takes it
     * @param <T>  an item
     * @param <R>  what is read of one
     */
    private static <T, R> void take(Pending<T, R> next,
            BiConsumer<? super T, ? super R> take)
    {
        R found;
        try
        {
            found = next.read().get();
        }
        catch (ExecutionException failed)
        {
            if (failed.getCause() instanceof RuntimeException runtime)
            {
                throw runtime;
            }
            if (failed.getCause() instanceof Error error)
            {
                throw error;
            }
            throw new IllegalStateException(failed.getCause());
        }
        catch (InterruptedException interrupted)
        {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted reading a table's"
                    + " files", interrupted);
        }
        take.accept(next.item(), found);
    }

    /**
     * A read under way.
     *
     * @param item the item
     * @param read what is read of it
     * @param <T>  an item
     * @param <R>  what is read of one
     */
    private record Pending<T, R>(T item, Future<R> read)
    {
    }
}
