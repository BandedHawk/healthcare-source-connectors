/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.threads;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Threads for a stage's work done several at once: platform threads, never
 * virtual ones (DESIGN.md (lk)).
 * <p>
 * A virtual thread holds its carrier while a class is being initialized,
 * whether it initializes it or waits for it, and there are only as many
 * carriers as the pod has CPUs. On AWS both of a pod's were held so, one
 * waiting for the application jar's lock, whose holder waited for a virtual
 * thread that had no carrier left to run on; the pod did nothing more, with
 * no error (AWS-SESSION-PLAN.md §11.2). A platform thread needs no carrier.
 * The work here is a few dozen reads at once at most, where a virtual
 * thread's small cost would save nothing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class WorkThreads
{

    /** Not instantiated. */
    private WorkThreads()
    {
    }

    /**
     * An executor of up to a number of threads, each started when first
     * needed; more work than that waits its turn. The caller closes it,
     * which waits for the work and ends the threads.
     *
     * @param name   what they do, for their names: {@code sdh-<name>-0}
     *               and on
     * @param atOnce how many run at once, at least 1
     * @return the executor
     * @throws IllegalArgumentException if {@code atOnce} isn't positive
     */
    public static ExecutorService upTo(String name, int atOnce)
    {
        return Executors.newFixedThreadPool(atOnce, Thread.ofPlatform()
                .name("sdh-" + name + "-", 0).daemon().factory());
    }
}
