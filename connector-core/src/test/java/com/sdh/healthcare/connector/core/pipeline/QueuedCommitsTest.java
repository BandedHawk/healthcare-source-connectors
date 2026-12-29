/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.GatedFileIO;
import com.sdh.healthcare.connector.core.TestCatalogs;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.checkpoint.LeaseGrant;
import com.sdh.healthcare.connector.core.checkpoint.LeaseLostException;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.events.CreateSnapshotEvent;
import org.apache.iceberg.events.Listeners;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.UncheckedSQLException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for {@link QueuedCommits}: two pods' appenders on one table, on
 * embedded Postgres and a JDBC catalog. Each test holds the table's lock
 * itself while pods queue, so it decides what happens before their turns.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class QueuedCommitsTest
{

    /** The database. */
    DataSource database;

    /** The schema the queue's tables are in. */
    String schema;

    /** The lease table. */
    String leaseTable;

    /** The leases. */
    JdbcLeaseStore leases;

    /** The catalog. */
    Catalog catalog;

    /** The table, as the first pod loaded it. */
    Table table;

    /** The table, as the second pod loaded it. */
    Table other;

    /** Runs the pods' senders. */
    ExecutorService senders;

    /** Creates the tests; JUnit runs each test on a new instance. */
    QueuedCommitsTest()
    {
    }

    /**
     * A lease as the store keeps it.
     *
     * @param name  its name
     * @param epoch its epoch
     */
    record Held(String name, long epoch) implements LeaseToken
    {

        /**
         * Holds a grant.
         *
         * @param grant the grant
         */
        Held(LeaseGrant grant)
        {
            this(grant.leaseName(), grant.epoch());
        }

        @Override
        public void checkHeld()
        {
        }
    }

    /** Creates the tables, and the two pods' copies of the table. */
    @BeforeEach
    void setUp()
    {
        database = TestPostgres.dataSource();
        String suffix = UUID.randomUUID().toString().replace("-", "")
                .substring(0, 12);
        schema = "q_" + suffix;
        leaseTable = "l_" + suffix;
        leases = new JdbcLeaseStore(database, leaseTable,
                Duration.ofSeconds(10));
        leases.createTableIfMissing();
        catalog = TestCatalogs.create(TestCatalogs.Kind.JDBC).newClient();
        table = IngestTables.splitRecords(catalog, "ns_" + suffix);
        other = catalog.loadTable(TableIdentifier.of("ns_" + suffix,
                IngestTables.SPLIT_RECORDS));
        senders = Executors.newVirtualThreadPerTaskExecutor();
    }

    /** Stops the senders. */
    @AfterEach
    void tearDown()
    {
        senders.shutdownNow();
    }

    /**
     * A pod's committer.
     *
     * @return it
     */
    QueuedCommits committer()
    {
        QueuedCommits commits = new QueuedCommits(database, schema,
                leaseTable, Duration.ofSeconds(1), Duration.ZERO,
                Duration.ofSeconds(10));
        commits.createTablesIfMissing();
        return commits;
    }

    /**
     * A lease on an item, from the store.
     *
     * @return it
     * @throws Exception if it can't be had
     */
    Held lease() throws Exception
    {
        return new Held(leases.acquire("split:" + UUID.randomUUID(), "pod",
                Duration.ofMinutes(5)));
    }

    /**
     * A data file to append, that needn't exist.
     *
     * @param name its name
     * @return the file
     */
    DataFile file(String name)
    {
        return DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/" + name + ".parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10)
                .withRecordCount(1).build();
    }

    /**
     * The data files the table holds.
     *
     * @return their paths
     * @throws Exception if the table can't be read
     */
    Set<String> files() throws Exception
    {
        table.refresh();
        try (CloseableIterable<FileScanTask> tasks = table.newScan()
                .planFiles())
        {
            List<String> paths = new ArrayList<>();
            tasks.forEach(task -> paths.add(task.file().location()));
            assertThat(paths).doesNotHaveDuplicates();
            return paths.stream().collect(Collectors.toSet());
        }
    }

    /**
     * Takes the table's lock as a pod would, in a transaction the caller
     * ends.
     *
     * @return the connection holding it
     * @throws SQLException if the database fails
     */
    Connection holdLock() throws SQLException
    {
        Connection connection = database.getConnection();
        connection.setAutoCommit(false);
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + schema + ".append_lock (table_name)"
                        + " VALUES (?) ON CONFLICT DO NOTHING"))
        {
            insert.setString(1, table.name());
            insert.executeUpdate();
        }
        connection.commit();
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT 1 FROM " + schema + ".append_lock"
                        + " WHERE table_name = ? FOR UPDATE"))
        {
            select.setString(1, table.name());
            select.executeQuery().close();
        }
        return connection;
    }

    /**
     * Waits until a number of groups are queued.
     *
     * @param count how many
     * @throws Exception if they aren't, in ten seconds
     */
    void awaitQueued(int count) throws Exception
    {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < until)
        {
            try (Connection connection = database.getConnection();
                    Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery(
                            "SELECT count(*) FROM " + schema
                                    + ".append_queue"))
            {
                rows.next();
                if (rows.getInt(1) >= count)
                {
                    return;
                }
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Not queued: " + count);
    }

    /**
     * A pod starting while others write to the queue finds its tables
     * without waiting on those writers: an index made if it is missing
     * would otherwise wait for every open write to the table, and hold up
     * every write after it meanwhile (AWS run K, 2026-11-24: new split pods
     * failed to start).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aStartingPodDoesNotWaitOnTheQueuesWriters() throws Exception
    {
        committer();
        try (Connection writer = database.getConnection();
                Statement statement = writer.createStatement())
        {
            writer.setAutoCommit(false);
            statement.execute("LOCK TABLE " + schema + ".append_queue, "
                    + schema + ".append_queue_lease IN ROW EXCLUSIVE MODE");
            Future<QueuedCommits> starting = senders.submit(this::committer);
            assertThat(starting.get(5, TimeUnit.SECONDS)).isNotNull();
            writer.rollback();
        }
    }

    /**
     * Groups queued by two pods while the lock is held go in one commit,
     * whichever pod takes the turn, and each pod is told its snapshot.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void twoPodsGroupsGoInOneCommit() throws Exception
    {
        try (GroupAppender one = new GroupAppender(table, committer());
                GroupAppender two = new GroupAppender(other, committer()))
        {
            Held first = lease();
            Held second = lease();
            Connection lock = holdLock();
            Future<Snapshot> a = senders.submit(
                    () -> one.append(file("a"), first));
            Future<Snapshot> b = senders.submit(
                    () -> two.append(file("b"), second));
            awaitQueued(2);
            lock.commit();
            lock.close();
            long snapshot = a.get(30, TimeUnit.SECONDS).snapshotId();
            assertThat(b.get(30, TimeUnit.SECONDS).snapshotId())
                    .isEqualTo(snapshot);
            assertThat(files()).hasSize(2);
            assertThat(QueuedCommits.names(table.snapshot(snapshot)))
                    .hasSize(2);
        }
    }

    /**
     * A record stage's groups, queued with no leases, go in one commit
     * too: nothing refuses them, since its registry settles what was
     * stored.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void groupsWithNoLeasesGoInOneCommit() throws Exception
    {
        try (QueuedCommits one = new QueuedCommits("transform", database,
                schema, leaseTable, Duration.ZERO, Duration.ZERO,
                Duration.ofSeconds(10));
                QueuedCommits two = new QueuedCommits("transform", database,
                        schema, leaseTable, Duration.ZERO, Duration.ZERO,
                        Duration.ofSeconds(10)))
        {
            one.createTablesIfMissing();
            Connection lock = holdLock();
            Future<Snapshot> a = senders.submit(() -> one.commit(table,
                    List.of(file("a")), List.of()));
            Future<Snapshot> b = senders.submit(() -> two.commit(other,
                    List.of(file("b")), List.of()));
            awaitQueued(2);
            lock.commit();
            lock.close();
            long snapshot = a.get(30, TimeUnit.SECONDS).snapshotId();
            assertThat(b.get(30, TimeUnit.SECONDS).snapshotId())
                    .isEqualTo(snapshot);
            assertThat(files()).hasSize(2);
        }
    }

    /**
     * One pod's appender taking two groups at once: its second group,
     * sent while its first waits for a turn, waits beside it, and both go
     * in one commit; with one at a time the second would wait behind.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aPodsGroupsAtOnceShareACommit() throws Exception
    {
        QueuedCommits commits = new QueuedCommits(ItemProcessor.STAGE,
                database, schema, leaseTable, Duration.ofSeconds(1),
                Duration.ZERO, Duration.ofSeconds(10), 2);
        commits.createTablesIfMissing();
        assertThat(commits.groupsAtOnce()).isEqualTo(2);
        try (GroupAppender pod = new GroupAppender(table, commits))
        {
            Connection lock = holdLock();
            Held first = lease();
            Future<Snapshot> a = senders.submit(
                    () -> pod.append(file("a"), first));
            awaitQueued(1);
            Held second = lease();
            Future<Snapshot> b = senders.submit(
                    () -> pod.append(file("b"), second));
            awaitQueued(2);
            lock.commit();
            lock.close();
            long snapshot = a.get(30, TimeUnit.SECONDS).snapshotId();
            assertThat(b.get(30, TimeUnit.SECONDS).snapshotId())
                    .isEqualTo(snapshot);
            assertThat(files()).hasSize(2);
        }
        assertThatThrownBy(() -> new QueuedCommits(ItemProcessor.STAGE,
                database, schema, leaseTable, Duration.ZERO, Duration.ZERO,
                Duration.ofSeconds(10), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Many files from two pods at once are all committed, once each.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void manyFilesFromTwoPodsAllCommitOnce() throws Exception
    {
        int each = 30;
        try (GroupAppender one = new GroupAppender(table, committer());
                GroupAppender two = new GroupAppender(other, committer()))
        {
            List<Future<Snapshot>> sent = new ArrayList<>();
            for (int index = 0; index < each; index++)
            {
                Held first = lease();
                Held second = lease();
                String name = "file-" + index;
                sent.add(senders.submit(
                        () -> one.append(file("one-" + name), first)));
                sent.add(senders.submit(
                        () -> two.append(file("two-" + name), second)));
            }
            for (Future<Snapshot> future : sent)
            {
                assertThat(future.get(60, TimeUnit.SECONDS)).isNotNull();
            }
        }
        assertThat(files()).hasSize(2 * each);
    }

    /**
     * A group whose lease isn't current in the store is refused and its
     * pod told, as for a lost lease; the other pod's group goes in.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aGroupWithoutItsLeaseIsRefused() throws Exception
    {
        try (GroupAppender one = new GroupAppender(table, committer());
                GroupAppender two = new GroupAppender(other, committer()))
        {
            Held kept = lease();
            Held stale = new Held(lease().name(), 7);
            Connection lock = holdLock();
            Future<Snapshot> a = senders.submit(
                    () -> one.append(file("kept"), kept));
            Future<Snapshot> b = senders.submit(
                    () -> two.append(file("stale"), stale));
            awaitQueued(2);
            lock.commit();
            lock.close();
            assertThat(a.get(30, TimeUnit.SECONDS)).isNotNull();
            assertThatThrownBy(() -> b.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(LeaseLostException.class);
            assertThat(files()).containsExactly(
                    table.location() + "/data/kept.parquet");
        }
    }

    /**
     * When an item is leased again, the group its earlier holder queued is
     * refused before the new holder looks at the table, and never
     * committed after.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aNewLeaseHolderSettlesTheOldOnesGroup() throws Exception
    {
        QueuedCommits newPod = committer();
        try (GroupAppender old = new GroupAppender(table, committer()))
        {
            Held before = lease();
            Connection lock = holdLock();
            Future<Snapshot> sent = senders.submit(
                    () -> old.append(file("old"), before));
            awaitQueued(1);
            // The lease runs out and another pod takes it, epoch + 1.
            try (Connection connection = database.getConnection();
                    PreparedStatement update = connection.prepareStatement(
                            "UPDATE " + leaseTable + " SET epoch = epoch + 1"
                                    + " WHERE name = ?"))
            {
                update.setString(1, before.name());
                update.executeUpdate();
            }
            Held after = new Held(before.name(), before.epoch() + 1);
            Future<?> settled = senders.submit(() ->
            {
                newPod.settle(other, after);
                return null;
            });
            Thread.sleep(200);
            lock.commit();
            lock.close();
            settled.get(30, TimeUnit.SECONDS);
            assertThat(files()).isEmpty();
            assertThatThrownBy(() -> sent.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(LeaseLostException.class);
            assertThat(files()).isEmpty();
        }
    }

    /**
     * A table as a stopping pod has it: its appends are rejected, as its
     * executor rejected the work in run 49.
     *
     * @param table the table
     * @return it, stopping
     */
    static Table stopping(Table table)
    {
        return (Table) Proxy.newProxyInstance(
                QueuedCommitsTest.class.getClassLoader(),
                new Class<?>[] {Table.class, HasTableOperations.class},
                (proxy, method, arguments) ->
                {
                    if (method.getName().equals("newFastAppend"))
                    {
                        throw new RejectedExecutionException("stopping");
                    }
                    try
                    {
                        return method.invoke(table, arguments);
                    }
                    catch (InvocationTargetException thrown)
                    {
                        throw thrown.getCause();
                    }
                });
    }

    /**
     * A pod whose append fails as it stops, while holding the lock,
     * refuses only its own group: the other pod's stays waiting and is
     * committed on that pod's turn, where before it was refused too.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aStoppingPodRefusesOnlyItsOwnGroup() throws Exception
    {
        try (QueuedCommits one = committer(); QueuedCommits two = committer())
        {
            Connection lock = holdLock();
            // One waits for the lock first, so it holds it first.
            Future<Snapshot> a = senders.submit(() -> one.commit(
                    stopping(table), List.of(file("a")), List.of()));
            awaitQueued(1);
            Thread.sleep(300);
            Future<Snapshot> b = senders.submit(() -> two.commit(other,
                    List.of(file("b")), List.of()));
            awaitQueued(2);
            Thread.sleep(300);
            lock.commit();
            lock.close();
            // Its own failure says it was stopping, for the worker to take
            // the batch's attempt back (run 55).
            assertThatThrownBy(() -> a.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .satisfies(thrown -> assertThat(
                            QueuedCommits.stopping(thrown)).isTrue());
            Snapshot snapshot = b.get(30, TimeUnit.SECONDS);
            assertThat(QueuedCommits.names(snapshot)).hasSize(1);
            assertThat(files()).containsExactly(
                    table.location() + "/data/b.parquet");
        }
    }

    /**
     * A pod that died after its Iceberg commit but before marking the rows
     * leaves them waiting; the next turn finds them named in the snapshot
     * and marks them, rather than committing them twice.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aCommitWhosePodDiedIsFoundNotRepeated() throws Exception
    {
        try (GroupAppender one = new GroupAppender(table, committer()))
        {
            Held held = lease();
            Connection lock = holdLock();
            Future<Snapshot> sent = senders.submit(
                    () -> one.append(file("once"), held));
            awaitQueued(1);
            // What the dead pod did: the Iceberg commit, and no more.
            long id;
            byte[] manifest;
            try (PreparedStatement select = lock.prepareStatement(
                    "SELECT id, manifest FROM " + schema + ".append_queue"))
            {
                try (ResultSet rows = select.executeQuery())
                {
                    rows.next();
                    id = rows.getLong(1);
                    manifest = rows.getBytes(2);
                }
            }
            AppendFiles append = other.newFastAppend();
            append.appendManifest(QueuedCommits.decode(manifest));
            append.set(QueuedCommits.SUMMARY, Long.toString(id, 36));
            append.commit();
            long dead = other.currentSnapshot().snapshotId();
            lock.rollback();
            lock.close();
            assertThat(sent.get(30, TimeUnit.SECONDS).snapshotId())
                    .isEqualTo(dead);
            assertThat(files()).hasSize(1);
        }
    }

    /**
     * A table whose commits go in and then end in an error, as when the
     * catalog's connection is lost as it answers.
     *
     * @param table the table
     * @param error the error
     * @return it, so failing
     */
    static Table failingAfterCommit(Table table, RuntimeException error)
    {
        ClassLoader loader = QueuedCommitsTest.class.getClassLoader();
        return (Table) Proxy.newProxyInstance(loader,
                new Class<?>[] {Table.class, HasTableOperations.class},
                (proxy, method, arguments) ->
                {
                    if (!method.getName().equals("newFastAppend"))
                    {
                        return invoke(table, method, arguments);
                    }
                    AppendFiles append = table.newFastAppend();
                    return Proxy.newProxyInstance(loader,
                            new Class<?>[] {AppendFiles.class},
                            (inner, call, given) ->
                            {
                                Object made = invoke(append, call, given);
                                if (call.getName().equals("commit"))
                                {
                                    throw error;
                                }
                                return made == append ? inner : made;
                            });
                });
    }

    /**
     * Calls a method, throwing what it throws.
     *
     * @param target    what to call it on
     * @param method    the method
     * @param arguments its arguments
     * @return what it returns
     * @throws Throwable what it throws
     */
    static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable
    {
        try
        {
            return method.invoke(target, arguments);
        }
        catch (InvocationTargetException thrown)
        {
            throw thrown.getCause();
        }
    }

    /**
     * A commit that went in and then ended in an error, the pod's own as
     * it stops or the catalog's, is found in the table and its sender
     * told so, rather than refused.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aCommitThatWentInDespiteAnErrorIsFound() throws Exception
    {
        try (QueuedCommits commits = committer())
        {
            int sent = 0;
            for (RuntimeException error : List.of(
                    new UncheckedSQLException("Connection lost"),
                    new RejectedExecutionException("stopping")))
            {
                Snapshot snapshot = commits.commit(
                        failingAfterCommit(table, error),
                        List.of(file("sent-" + sent)), List.of());
                sent++;
                assertThat(QueuedCommits.names(snapshot)).hasSize(1);
                assertThat(files()).hasSize(sent);
            }
        }
    }

    /**
     * A refused group's manifest is left in the store: the commit that
     * failed may yet be found to have gone in, and orphan cleanup removes
     * it if not.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aRefusedGroupsManifestIsKept() throws Exception
    {
        try (QueuedCommits commits = committer())
        {
            assertThatThrownBy(() -> commits.commit(stopping(table),
                    List.of(file("refused")), List.of()))
                    .isInstanceOf(CommitFailedException.class);
        }
        try (Connection connection = database.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT state, manifest FROM " + schema
                                + ".append_queue"))
        {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("REFUSED");
            assertThat(table.io().newInputFile(QueuedCommits.decode(
                    rows.getBytes(2)).path()).exists()).isTrue();
        }
    }

    /**
     * A table in a catalog whose metadata reads a test can hold.
     *
     * @param name the catalog's name
     * @return the catalog
     */
    static Catalog gatedCatalog(String name)
    {
        JdbcCatalog gated = new JdbcCatalog();
        gated.initialize(name, Map.of(
                CatalogProperties.URI, TestPostgres.jdbcUrl(),
                CatalogProperties.WAREHOUSE_LOCATION, "memory://" + name,
                CatalogProperties.FILE_IO_IMPL, GatedFileIO.class.getName(),
                "jdbc.schema-version", "V1"));
        return gated;
    }

    /**
     * A commit while another thread of the pod reads the table again, that
     * read having begun before the commit and ending just after it: the
     * commit isn't taken for a failed one, and no file the table lists is
     * deleted (AWS, 2026-12-27, run 3: three manifests of split_records
     * were, and every scan of it failed from then on).
     *
     * @param shared whether the pod loaded the table as the stages do, or
     *               straight from the catalog
     * @throws Exception if the test fails to run
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aSlowRefreshDoesNotUndoACommit(boolean shared) throws Exception
    {
        String name = "gated_" + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 12);
        Table elsewhere = IngestTables.splitRecords(gatedCatalog(name),
                "ns");
        Catalog own = gatedCatalog(name);
        table = shared ? IngestTables.splitRecords(own, "ns")
                : own.loadTable(TableIdentifier.of("ns",
                        IngestTables.SPLIT_RECORDS));
        // Another pod commits, so there is a version to read again.
        elsewhere.newFastAppend().appendFile(file("before")).commit();

        GatedFileIO.Gate gate = new GatedFileIO.Gate();
        Future<?> slow = senders.submit(() ->
        {
            GatedFileIO.holdNextRead(gate);
            table.refresh();
        });
        assertThat(gate.reached().await(10, TimeUnit.SECONDS)).isTrue();

        // Iceberg tells its listeners once it has committed and read the
        // table back: the slow read ends there.
        CountDownLatch committed = new CountDownLatch(1);
        String watched = table.name();
        Listeners.register(event ->
        {
            if (event.tableName().equals(watched)
                    && committed.getCount() > 0)
            {
                committed.countDown();
                try
                {
                    slow.get(20, TimeUnit.SECONDS);
                }
                catch (Exception failure)
                {
                    throw new IllegalStateException(failure);
                }
            }
        }, CreateSnapshotEvent.class);
        try (QueuedCommits commits = committer())
        {
            Future<Snapshot> sent = senders.submit(() -> commits.commit(
                    table, List.of(file("sent")), List.of()));
            // Reached at once if a commit can overtake the read.
            committed.await(2, TimeUnit.SECONDS);
            gate.open().countDown();
            assertThat(QueuedCommits.names(sent.get(30, TimeUnit.SECONDS)))
                    .hasSize(1);
        }
        elsewhere.refresh();
        table = elsewhere;
        assertThat(files()).containsExactlyInAnyOrder(
                table.location() + "/data/before.parquet",
                table.location() + "/data/sent.parquet");
    }

    /**
     * A committer refuses a lease that isn't kept in a store.
     */
    @Test
    void anUnnamedLeaseIsRefused()
    {
        LeaseToken unnamed = new LeaseToken()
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
        };
        assertThatThrownBy(() -> committer().commit(table,
                List.of(file("x")), List.of(unnamed)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
