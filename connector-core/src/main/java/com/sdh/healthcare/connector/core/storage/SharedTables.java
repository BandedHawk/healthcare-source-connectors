/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;

/**
 * Makes a table safe for a pod's threads to share. A stage loads each of
 * its tables once and every thread uses that one, but Iceberg 1.12's
 * catalogs keep what they last read of a table without a lock. A thread
 * that began reading version 1 before another committed version 2 can end
 * after it, and put version 1 back as the current one. A committer then
 * can't find its own commit, and a check of what is stored misses rows
 * that are (AWS, 2026-12-27: DESIGN.md (ky)).
 * <p>
 * Here a refresh and a commit wait for each other, so what a thread reads
 * is never older than what any thread read or committed before it began.
 * Reading the version already loaded waits for nothing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SharedTables
{

    /** Not made: its method is static. */
    private SharedTables()
    {
    }

    /**
     * A table as given, safe to share.
     *
     * @param table the table, as its catalog loaded or created it
     * @return it, sharing the same operations; the table itself if it is
     *         safe already, or of a kind that does more than Iceberg's own
     *         base table does
     */
    public static Table of(Table table)
    {
        if (table.getClass() != BaseTable.class)
        {
            return table;
        }
        BaseTable base = (BaseTable) table;
        return base.operations() instanceof InTurn ? table
                : new BaseTable(new InTurn(base.operations()), base.name(),
                        base.reporter(), base.labels());
    }

    /**
     * A table's operations, those that change what is loaded one at a
     * time.
     */
    private static final class InTurn implements TableOperations
    {

        /** The catalog's own operations, used only under the lock. */
        private final TableOperations operations;

        /**
         * Held by a refresh or a commit. Not a monitor, so a virtual
         * thread that waits lets its carrier go.
         */
        private final ReentrantLock turn = new ReentrantLock();

        /** The version loaded; null if it must be read again. */
        private volatile TableMetadata loaded;

        /**
         * Wraps a table's operations, with the version they have loaded.
         *
         * @param operations them
         */
        InTurn(TableOperations operations)
        {
            this.operations = operations;
            this.loaded = operations.current();
        }

        /**
         * Does something with the catalog's operations, alone.
         *
         * @param <T>  what it gives
         * @param work what to do
         * @return what it gave
         */
        private <T> T alone(Supplier<T> work)
        {
            turn.lock();
            try
            {
                return work.get();
            }
            finally
            {
                turn.unlock();
            }
        }

        @Override
        public TableMetadata current()
        {
            TableMetadata now = loaded;
            return now != null ? now : alone(() ->
            {
                loaded = operations.current();
                return loaded;
            });
        }

        @Override
        public TableMetadata refresh()
        {
            return alone(() ->
            {
                try
                {
                    loaded = operations.refresh();
                    return loaded;
                }
                catch (RuntimeException failure)
                {
                    // As the catalog's own has it now: none, if the table
                    // is gone.
                    loaded = null;
                    throw failure;
                }
            });
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata)
        {
            alone(() ->
            {
                try
                {
                    operations.commit(base, metadata);
                    return null;
                }
                finally
                {
                    // Read again, whether it went in or not.
                    loaded = null;
                }
            });
        }

        @Override
        public FileIO io()
        {
            return operations.io();
        }

        @Override
        public EncryptionManager encryption()
        {
            return operations.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName)
        {
            return alone(() -> operations.metadataFileLocation(fileName));
        }

        @Override
        public LocationProvider locationProvider()
        {
            return alone(operations::locationProvider);
        }

        @Override
        public TableOperations temp(TableMetadata uncommittedMetadata)
        {
            return operations.temp(uncommittedMetadata);
        }

        @Override
        public long newSnapshotId()
        {
            return operations.newSnapshotId();
        }

        @Override
        public boolean requireStrictCleanup()
        {
            return operations.requireStrictCleanup();
        }
    }
}
