/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.threads;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestCatalogs;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The stages' work goes on with no carrier thread to run a virtual thread
 * on (DESIGN.md (lk)): on AWS a stage's two were both held while classes
 * were being initialized, and its duties did nothing until it was
 * restarted (AWS-SESSION-PLAN.md §11.2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class WorkThreadsTest
{

    /** Where the JVM's output is kept. */
    @TempDir
    Path folder;

    /** Creates the tests; JUnit runs each test on a new instance. */
    WorkThreadsTest()
    {
    }

    /**
     * In a JVM whose only carrier is held for good, the reconciler's scan
     * of the records committed still ends.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aScanEndsWithEveryCarrierHeld() throws Exception
    {
        Path log = folder.resolve("scan.log");
        Process scan = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java")
                        .toString(),
                "-Djdk.virtualThreadScheduler.parallelism=1",
                "-Djdk.virtualThreadScheduler.maxPoolSize=1",
                "-cp", System.getProperty("java.class.path"),
                Scan.class.getName())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        boolean ended = scan.waitFor(60, TimeUnit.SECONDS);
        if (!ended)
        {
            scan.destroyForcibly().waitFor();
        }
        String output = Files.readString(log);
        assertThat(output).contains("carrier held");
        assertThat(ended).as("the scan ended: %s", output).isTrue();
        assertThat(scan.exitValue()).as(output).isZero();
    }

    /**
     * No stage's own code starts a virtual thread: any may read files, or
     * be the first to use a class, and so hold a carrier. The control
     * harness, a test tool run from a laptop, may.
     *
     * @throws IOException if the sources can't be read
     */
    @Test
    void noStageStartsAVirtualThread() throws IOException
    {
        try (Stream<Path> modules = Files.list(Path.of("..")))
        {
            List<Path> sources = modules
                    .filter(module -> !module.endsWith("control-harness"))
                    .map(module -> module.resolve("src/main/java"))
                    .filter(Files::isDirectory).toList();
            assertThat(sources).hasSizeGreaterThan(5);
            for (Path source : sources)
            {
                try (Stream<Path> files = Files.walk(source))
                {
                    assertThat(files
                            .filter(file -> file.toString().endsWith(".java"))
                            .filter(WorkThreadsTest::startsVirtual))
                            .isEmpty();
                }
            }
        }
    }

    /**
     * Whether a source file starts a virtual thread.
     *
     * @param file the file
     * @return true if it does
     */
    private static boolean startsVirtual(Path file)
    {
        try
        {
            String text = Files.readString(file);
            return text.contains("newVirtualThreadPerTaskExecutor")
                    || text.contains("Thread.ofVirtual")
                    || text.contains("Thread.startVirtualThread");
        }
        catch (IOException unreadable)
        {
            throw new IllegalStateException(unreadable);
        }
    }

    /** Held by the only carrier: its initializer never ends. */
    static final class Stuck
    {

        /** Released once the initializer has begun. */
        static final CountDownLatch BEGUN = Signal.BEGUN;

        static
        {
            BEGUN.countDown();
            try
            {
                new CountDownLatch(1).await();
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
            }
        }

        /** Not instantiated. */
        private Stuck()
        {
        }

        /** Does nothing: calling it initializes the class. */
        static void touch()
        {
        }
    }

    /** Says when {@link Stuck}'s initializer has begun. */
    static final class Signal
    {

        /** Released then. */
        static final CountDownLatch BEGUN = new CountDownLatch(1);

        /** Not instantiated. */
        private Signal()
        {
        }
    }

    /** Commits records, holds the only carrier, and scans for them. */
    static final class Scan
    {

        /** Not instantiated. */
        private Scan()
        {
        }

        /**
         * Exits 0 if the scan found every item.
         *
         * @param args none
         * @throws Exception if it can't
         */
        public static void main(String[] args) throws Exception
        {
            Table table = IngestTables.records(
                    TestCatalogs.rest().newClient(), "ns_scan");
            FencedCommitter committer = new FencedCommitter(new LeaseToken()
            {
                @Override
                public long epoch()
                {
                    return 1;
                }

                @Override
                public void checkHeld()
                {
                }
            });
            committer.establish(table);
            KeyGenerator generator = KeyGenerator.getInstance("AES");
            generator.init(256);
            AesKeyWrapProvider keys = new AesKeyWrapProvider(
                    Map.of("kek-1", generator.generateKey()));
            Instant at = Instant.parse("2026-12-29T09:00:00Z");
            for (int batch = 0; batch < 3; batch++)
            {
                DataFile file;
                try (RecordBatchWriter writer = new RecordBatchWriter(table,
                        keys, "kek-1", new RecordIds(new byte[32]), at))
                {
                    writer.add(new RecordBatchWriter.RecordInput(
                            UUID.randomUUID(), 0, 0, "ccda", new byte[100]));
                    file = writer.finish();
                }
                committer.commit(table, transaction -> transaction
                        .newFastAppend().appendFile(file).commit());
            }

            Thread.ofVirtual().start(Stuck::touch);
            Signal.BEGUN.await();
            Thread other = Thread.ofVirtual().start(() ->
            {
            });
            if (other.join(Duration.ofSeconds(1)))
            {
                System.out.println("the carrier isn't held");
                System.exit(3);
            }
            System.out.println("carrier held");

            int found = CommittedRecords.committedBetween(table,
                    at.minusSeconds(60), at.plusSeconds(60)).size();
            System.out.println("found " + found);
            System.exit(found == 3 ? 0 : 1);
        }
    }
}
