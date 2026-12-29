/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.InputFile;

/**
 * Files in memory, one thread's next read of a table's metadata held until
 * a test lets it go on: a slow read of the store. Iceberg makes it by its
 * class name, so what it holds is kept per thread, not per instance.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class GatedFileIO extends InMemoryFileIO
{

    /** The gate this thread's next metadata read waits at, if any. */
    private static final ThreadLocal<Gate> GATE = new ThreadLocal<>();

    /**
     * Where a read waits.
     *
     * @param reached opened once the read is waiting
     * @param open    opened to let it go on
     */
    public record Gate(CountDownLatch reached, CountDownLatch open)
    {

        /** Creates a closed gate. */
        public Gate()
        {
            this(new CountDownLatch(1), new CountDownLatch(1));
        }
    }

    /** Creates the store; Iceberg calls it. */
    public GatedFileIO()
    {
    }

    /**
     * Holds this thread's next read of a metadata file at a gate.
     *
     * @param gate the gate
     */
    public static void holdNextRead(Gate gate)
    {
        GATE.set(gate);
    }

    @Override
    public InputFile newInputFile(String location)
    {
        Gate gate = GATE.get();
        if (gate != null && location.contains(".metadata.json"))
        {
            GATE.remove();
            gate.reached().countDown();
            try
            {
                if (!gate.open().await(30, TimeUnit.SECONDS))
                {
                    throw new IllegalStateException("The gate stayed shut");
                }
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        }
        return super.newInputFile(location);
    }
}
