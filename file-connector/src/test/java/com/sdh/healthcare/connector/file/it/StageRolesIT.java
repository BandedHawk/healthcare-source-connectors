/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.it;

import static com.sdh.healthcare.connector.file.it.ItSupport.requireDocker;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.maintenance.JdbcReplacedFiles;
import com.sdh.healthcare.connector.core.maintenance.ReplacedFiles;
import com.sdh.healthcare.connector.runtime.LeaseDatabase;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary;
import com.sdh.healthcare.connector.runtime.compliance.LocationLedger;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.StageRegistry;
import com.sdh.healthcare.connector.stage.control.DebugCases;
import com.sdh.healthcare.connector.stage.control.OperatorKeys;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.spec.ECGenParameterSpec;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A database role per stage (IDENTITY.md §2.3): deploy/reference/postgres.sql
 * as it is, run on Postgres, and each stage making its tables as its own role,
 * as it does at startup. Each reaches its own schema and the Iceberg catalog's
 * tables; the stage before reads the next stage's {@code stage_item}, and
 * of its {@code stage_record} which records it took up, and nothing else of
 * it; no stage reads or writes another's tables, creates a
 * schema, or creates anything in {@code public}. Then
 * deploy/reference/postgres-stage-roles.sql, run on a database laid out as
 * before 2026-11-28, gives the same layout, with nothing lost.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StageRolesIT
{

    /** The pipeline laid out by postgres.sql. */
    static final String PIPELINE = "alpha";

    /** The pipeline laid out as before, then changed. */
    static final String OLD = "beta";

    /** Postgres's code for a right not held. */
    static final String NO_RIGHT = "42501";

    /** The reference files. */
    static final Path REFERENCE = Path.of("..", "deploy", "reference");

    /** The stages' roles, by stage, without the pipeline. */
    static final Map<String, String> ROLES = Map.of("landing", "landing",
            "split", "splitter", "convert", "convert", "transform", "fhir");

    /** Each role's password, by role. */
    static final Map<String, String> PASSWORDS = new LinkedHashMap<>();

    /** Postgres. */
    static PostgreSQLContainer postgres;

    /** Creates the tests; JUnit runs each test on a new instance. */
    StageRolesIT()
    {
    }

    /**
     * Starts Postgres and lays out the pipeline with postgres.sql.
     *
     * @throws Exception if it can't
     */
    @BeforeAll
    static void start() throws Exception
    {
        requireDocker();
        postgres = new PostgreSQLContainer("postgres:18.4");
        // In memory: nothing of it is kept, and a full disk can't stop it.
        postgres.withTmpFs(Map.of("/var/lib/postgresql", "rw"));
        for (String file : List.of("postgres.sql", "postgres-layout.sql",
                "postgres-stage-roles.sql", "postgres-relayout.sql"))
        {
            postgres.withCopyToContainer(Transferable.of(Files.readString(
                    REFERENCE.resolve(file), UTF_8)), "/tmp/sdh/" + file);
        }
        postgres.start();
        psql("postgres.sql", PIPELINE);
        passwords(PIPELINE);
    }

    /** Stops Postgres. */
    @AfterAll
    static void stop()
    {
        if (postgres != null)
        {
            postgres.stop();
        }
    }

    /**
     * Each stage makes its tables in its own schema, as its own role, and
     * reaches the Iceberg catalog's tables, which none could make.
     *
     * @throws Exception if the test fails
     */
    @Test
    void eachStageMakesItsTablesInItsOwnSchema() throws Exception
    {
        startStages(PIPELINE);

        for (String stage : ROLES.keySet())
        {
            assertThat(owners(PIPELINE, schema(stage, PIPELINE)))
                    .as("the owners of %s's tables", stage).isNotEmpty()
                    .containsOnly(role(stage, PIPELINE));
        }
        assertThat(tables(PIPELINE, "public")).containsExactlyInAnyOrder(
                "iceberg_tables", "iceberg_namespace_properties");
        try (HikariDataSource landing = pool("landing", PIPELINE))
        {
            JdbcCatalog catalog = catalog(landing, "landing", PIPELINE);
            catalog.createNamespace(Namespace.of(PIPELINE + "_landing"));
            assertThat(catalog.listNamespaces()).contains(
                    Namespace.of(PIPELINE + "_landing"));
            catalog.close();
        }
    }

    /**
     * No stage reads or writes another's tables, but the stage before
     * reads the next stage's items; and none creates a schema or anything
     * in {@code public}.
     *
     * @throws Exception if the test fails
     */
    @Test
    void eachStageIsRefusedTheOthersTables() throws Exception
    {
        startStages(PIPELINE);

        try (HikariDataSource split = pool("split", PIPELINE);
                HikariDataSource convert = pool("convert", PIPELINE))
        {
            assertThat(count(split, "convert_alpha.stage_item")).isZero();
            assertThat(count(convert, "transform_alpha.stage_item")).isZero();
            for (String table : List.of("convert_alpha.stage_failure",
                    "convert_alpha.sdh_lease", "landing_alpha.sdh_lease",
                    "transform_alpha.stage_item",
                    "transform_alpha.stage_record"))
            {
                assertRefused(split, "SELECT 1 FROM " + table);
            }
            for (String column : List.of("owner", "output_digest",
                    "message_key", "pending_message"))
            {
                assertRefused(split, "SELECT " + column
                        + " FROM convert_alpha.stage_record");
            }
            assertRefused(split, "UPDATE convert_alpha.stage_record"
                    + " SET state = 'STORED'");
            assertRefused(split, "UPDATE convert_alpha.stage_item"
                    + " SET total_wanted_at = now()");
            assertRefused(convert, "SELECT 1 FROM split_alpha.stage_record");
            assertRefused(split, "CREATE TABLE public.x (a int)");
            assertRefused(split, "CREATE TABLE convert_alpha.x (a int)");
            assertRefused(split, "CREATE SCHEMA x");
            assertRefused(split, "DROP TABLE public.iceberg_tables");
        }
        try (HikariDataSource landing = pool("landing", PIPELINE))
        {
            assertRefused(landing, "SELECT 1 FROM split_alpha.stage_item");
            assertRefused(landing, "SELECT 1 FROM convert_alpha.stage_item");
        }
    }

    /**
     * The transform stage reads every stage's audit events and chains, for
     * the access log (ACCESS-LOG.md §6.1), through the reader role the
     * layout gives it alone, and nothing else of their schemas; no other
     * stage reads another's journal.
     *
     * @throws Exception if the test fails
     */
    @Test
    void theTransformStageAloneReadsEveryJournal() throws Exception
    {
        startStages(PIPELINE);

        try (HikariDataSource transform = pool("transform", PIPELINE);
                HikariDataSource split = pool("split", PIPELINE);
                HikariDataSource convert = pool("convert", PIPELINE))
        {
            for (String schema : List.of("landing_alpha", "split_alpha",
                    "convert_alpha"))
            {
                assertThat(count(transform, schema + ".sdh_audit_event"))
                        .isZero();
                assertThat(count(transform, schema + ".sdh_audit_chain"))
                        .isZero();
                assertRefused(transform, "SELECT 1 FROM " + schema
                        + ".sdh_audit_seal");
                assertRefused(transform, "DELETE FROM " + schema
                        + ".sdh_audit_event");
            }
            assertRefused(transform, "SELECT 1 FROM split_alpha.stage_record");
            assertRefused(transform, "SELECT 1 FROM convert_alpha.stage_item");
            assertRefused(transform, "SELECT 1 FROM landing_alpha.sdh_lease");
            assertRefused(split, "SELECT 1 FROM convert_alpha.sdh_audit_event");
            assertRefused(convert,
                    "SELECT 1 FROM transform_alpha.sdh_audit_event");
            assertRefused(convert, "SELECT 1 FROM split_alpha.sdh_audit_event");
        }
    }

    /**
     * Each stage may add, change and remove only its own tables' rows of
     * the Iceberg catalog, though it reads every row (DESIGN.md (jl)): a
     * row another's is refused it, and another's it can't see to change.
     *
     * @throws Exception if the test fails
     */
    @Test
    void eachStageChangesOnlyItsOwnCatalogRows() throws Exception
    {
        startStages(PIPELINE);
        String insert = "INSERT INTO public.iceberg_tables (catalog_name,"
                + " table_namespace, table_name, metadata_location)"
                + " VALUES ('%s', '%s', '%s', 's3://bucket/m.json')";
        try (HikariDataSource landing = pool("landing", PIPELINE);
                HikariDataSource split = pool("split", PIPELINE);
                HikariDataSource convert = pool("convert", PIPELINE);
                HikariDataSource transform = pool("transform", PIPELINE))
        {
            execute(landing, insert.formatted("sdh", "alpha_landing",
                    "rls_landed"));
            execute(split, insert.formatted("sdh", "alpha", "split_records"));
            execute(convert, insert.formatted("sdh", "alpha", "records"));
            execute(transform, insert.formatted("sdh-gold", "alpha_fhir",
                    "rls_gold"));

            assertRefused(split, insert.formatted("sdh", "alpha_landing",
                    "x"));
            assertRefused(split, insert.formatted("sdh", "alpha", "records"));
            assertRefused(convert, insert.formatted("sdh", "alpha",
                    "split_records"));
            assertRefused(landing, insert.formatted("sdh-gold", "alpha_fhir",
                    "x"));
            assertRefused(transform, insert.formatted("sdh", "alpha_landing",
                    "x"));
            // Its own row may not be moved to be another's.
            assertRefused(convert, "UPDATE public.iceberg_tables SET"
                    + " table_name = 'split_records' WHERE table_name ="
                    + " 'records'");

            String mine = "SELECT count(*) FROM public.iceberg_tables WHERE"
                    + " table_name IN ('rls_landed', 'split_records',"
                    + " 'records', 'rls_gold')";
            for (HikariDataSource stage : List.of(landing, split, convert,
                    transform))
            {
                assertThat(longValue(stage, mine)).isEqualTo(4);
            }
            // Another's rows aren't there for it to change or remove.
            assertThat(updated(convert, "UPDATE public.iceberg_tables SET"
                    + " metadata_location = 's3://elsewhere/m.json'"))
                    .isOne();
            assertThat(updated(split, "DELETE FROM public.iceberg_tables"
                    + " WHERE table_name <> 'split_records'")).isZero();
            assertThat(longValue(landing, "SELECT count(*) FROM"
                    + " public.iceberg_tables WHERE metadata_location ="
                    + " 's3://elsewhere/m.json'")).isOne();

            assertThat(updated(split, "INSERT INTO"
                    + " public.iceberg_namespace_properties VALUES ('sdh',"
                    + " 'alpha', 'rls', 'x')")).isOne();
            assertThat(updated(convert, "UPDATE"
                    + " public.iceberg_namespace_properties SET"
                    + " property_value = 'y'")).isZero();
            assertRefused(split, "INSERT INTO"
                    + " public.iceberg_namespace_properties VALUES ('sdh',"
                    + " 'alpha_landing', 'rls', 'x')");

            for (HikariDataSource stage : List.of(landing, split, convert,
                    transform))
            {
                assertThat(updated(stage, "DELETE FROM public.iceberg_tables"
                        + " WHERE table_name IN ('rls_landed',"
                        + " 'split_records', 'records', 'rls_gold')"))
                        .isOne();
            }
        }
    }

    /**
     * Runs an insert, update or delete.
     *
     * @param pool the stage's connections
     * @param sql  the statement
     * @return the rows it touched
     * @throws SQLException if it is refused
     */
    static int updated(HikariDataSource pool, String sql) throws SQLException
    {
        try (Connection connection = pool.getConnection();
                Statement statement = connection.createStatement())
        {
            return statement.executeUpdate(sql);
        }
    }

    /**
     * A query's one number.
     *
     * @param pool the stage's connections
     * @param sql  the query
     * @return its first column of its first row
     * @throws SQLException if it is refused
     */
    static long longValue(HikariDataSource pool, String sql)
            throws SQLException
    {
        try (Connection connection = pool.getConnection();
                Statement statement = connection.createStatement();
                java.sql.ResultSet result = statement.executeQuery(sql))
        {
            result.next();
            return result.getLong(1);
        }
    }

    /**
     * A purge asked for at the landing node is taken up by every stage
     * after it, each as its own role, which may read the landing node's
     * purges and nothing else of its schema, nor change them.
     *
     * @throws Exception if the test fails
     */
    @Test
    void everyStageTakesUpTheLandingNodesPurges() throws Exception
    {
        startStages(PIPELINE);
        UUID item = UUID.randomUUID();
        String operation = "pipeline-" + UUID.randomUUID();
        try (HikariDataSource landing = pool("landing", PIPELINE))
        {
            assertThat(purges(landing, "landing", PIPELINE).request(operation,
                    "olga", item, "PRIV-1").pipeline()).isTrue();
        }
        for (String stage : List.of("split", "convert", "transform"))
        {
            try (HikariDataSource pool = pool(stage, PIPELINE))
            {
                PurgeRequests mine = purges(pool, stage, PIPELINE);
                assertThat(mine.adopt("landing_alpha"))
                        .singleElement().satisfies(purge ->
                        {
                            assertThat(purge.id()).isEqualTo(operation);
                            assertThat(purge.itemId()).isEqualTo(item);
                            assertThat(purge.requestedBy()).isEqualTo("olga");
                            assertThat(purge.origin())
                                    .isEqualTo("landing/" + PIPELINE);
                            assertThat(purge.pipeline()).isFalse();
                        });
                assertThat(mine.adopt("landing_alpha")).isEmpty();
                assertThat(mine.active()).extracting(PurgeRequests.Purge::id)
                        .containsExactly(operation);
                assertRefused(pool, "UPDATE landing_alpha.sdh_control_purges"
                        + " SET state = 'done'");
                assertRefused(pool, "SELECT 1 FROM landing_alpha.sdh_lease");
            }
        }
    }

    /**
     * Every stage's control API keeps the sealing keys and debug cases in
     * the pipeline's shared control schema, as its own role, which may not
     * create there: a key registered at one stage and a case opened at
     * another are known at each, and none may delete them or make a table
     * there (DEBUG-ACCESS.md §13.8). The layout run again by
     * postgres-relayout.sql changes nothing of it.
     *
     * @throws Exception if the test fails
     */
    @Test
    void everyStageKeepsKeysAndCasesInTheSharedControlSchema() throws Exception
    {
        psql("postgres-relayout.sql", PIPELINE);
        String shared = "control_" + PIPELINE;
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        byte[] pem = ("-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(generator
                        .generateKeyPair().getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n").getBytes(UTF_8);
        UUID item = UUID.randomUUID();
        String fingerprint;
        UUID caseId;
        try (HikariDataSource landing = pool("landing", PIPELINE);
                HikariDataSource split = pool("split", PIPELINE))
        {
            fingerprint = new OperatorKeys(landing, shared).register("dana",
                    pem, Instant.now().plus(Duration.ofDays(1)), "kim")
                    .fingerprint();
            caseId = new DebugCases(split, shared, Duration.ofHours(24),
                    Duration.ofDays(30)).open("OPS-1", "A rehearsal",
                    List.of("split", "convert", "transform"),
                    List.of(new DebugCases.Item(item, null)), "dana").id();
        }
        for (String stage : List.of("landing", "split", "convert",
                "transform"))
        {
            try (HikariDataSource pool = pool(stage, PIPELINE))
            {
                assertThat(new OperatorKeys(pool, shared).find(fingerprint))
                        .as("the key, at %s", stage).isPresent();
                assertThat(new DebugCases(pool, shared, Duration.ofHours(24),
                        Duration.ofDays(30)).find(caseId))
                        .as("the case, at %s", stage).isPresent();
                assertRefused(pool, "DELETE FROM " + shared
                        + ".sdh_debug_cases");
                assertRefused(pool, "DELETE FROM " + shared
                        + ".sdh_operator_keys");
                assertRefused(pool, "CREATE TABLE " + shared + ".x (a int)");
            }
        }
        assertThat(owners(PIPELINE, shared)).containsOnly(
                "catalog_" + PIPELINE);
        psql("postgres-relayout.sql", PIPELINE);
        try (HikariDataSource transform = pool("transform", PIPELINE))
        {
            assertThat(new DebugCases(transform, shared, Duration.ofHours(24),
                    Duration.ofDays(30)).find(caseId)).isPresent();
        }
    }

    /**
     * postgres-relayout.sql adds the locations table to a pipeline laid out
     * by an earlier release, and each stage then keeps where its data goes
     * there as its own role, and reads the others' (UPGRADES.md §3.26).
     *
     * @throws Exception if the test fails
     */
    @Test
    void everyStageKeepsItsLocationsInTheSharedControlSchema()
            throws Exception
    {
        String shared = "control_" + PIPELINE;
        try (Connection owner = DriverManager.getConnection(
                postgres.getJdbcUrl().replace("/" + postgres
                        .getDatabaseName(), "/sdh_" + PIPELINE),
                postgres.getUsername(), postgres.getPassword());
                Statement statement = owner.createStatement())
        {
            statement.execute("DROP TABLE " + shared + ".sdh_data_location");
        }
        List<String> stages =
                List.of("landing", "split", "convert", "transform");
        try (HikariDataSource pool = pool("split", PIPELINE))
        {
            assertThatThrownBy(() -> new LocationLedger(pool, shared)
                    .createIfMissing()).hasMessageContaining(NO_RIGHT);
        }
        psql("postgres-relayout.sql", PIPELINE);
        for (String stage : stages)
        {
            try (HikariDataSource pool = pool(stage, PIPELINE))
            {
                LocationLedger ledger = new LocationLedger(pool, shared);
                ledger.createIfMissing();
                ledger.put(stage + "/a", "worker", DataBoundary.of(Map.of(
                        DataBoundary.BOUNDARY, "CA")), null);
                ledger.put(stage + "/a", "worker", DataBoundary.of(Map.of(
                        DataBoundary.BOUNDARY, "US")), null);
                assertRefused(pool, "DELETE FROM " + shared
                        + ".sdh_data_location");
            }
        }
        try (HikariDataSource pool = pool("landing", PIPELINE))
        {
            assertThat(new LocationLedger(pool, shared).all())
                    .hasSize(4).allSatisfy(row -> assertThat(row.boundary())
                            .containsExactly("US"));
        }
    }

    /**
     * postgres-relayout.sql brings an accounting table made by an earlier
     * release up to date, and each stage then keeps its count of a period
     * there as its own role, which may not add a column (UPGRADES.md
     * §3.20).
     *
     * @throws Exception if the test fails
     */
    @Test
    void relayoutAddsTheAccountingColumnsOfLaterReleases() throws Exception
    {
        String shared = "control_" + PIPELINE;
        String table = shared + ".sdh_accounting_count";
        try (Connection owner = DriverManager.getConnection(
                postgres.getJdbcUrl().replace("/" + postgres
                        .getDatabaseName(), "/sdh_" + PIPELINE),
                postgres.getUsername(), postgres.getPassword());
                Statement statement = owner.createStatement())
        {
            statement.execute("ALTER TABLE " + table + " DROP COLUMN"
                    + " undeclared, DROP COLUMN mismatched, DROP COLUMN"
                    + " purged");
        }
        psql("postgres-relayout.sql", PIPELINE);
        PointTally tally = new PointTally("2026-12-28T00:00:00Z", "gold",
                Instant.now(), Duration.ofHours(1), Duration.ofHours(30));
        tally.addPurged(3);
        for (String stage : List.of("landing", "split", "convert",
                "transform"))
        {
            try (HikariDataSource pool = pool(stage, PIPELINE))
            {
                AccountingCounts counts = new AccountingCounts(pool, shared);
                counts.createIfMissing();
                counts.put(tally.count());
                assertThat(counts.of("2026-12-28T00:00:00Z"))
                        .singleElement().satisfies(count ->
                                assertThat(count.purged()).isEqualTo(3));
            }
        }
    }

    /**
     * The split stage's maintenance, as its own role, reads which of the
     * records in a file its compaction replaced the convert stage took up,
     * so the file is deleted once they all were (DESIGN.md (hk), (hz)).
     * Without the grant every maintenance run of the split stage failed,
     * and with it every item purge.
     *
     * @throws Exception if the test fails
     */
    @Test
    void theStageBeforeReadsWhichRecordsTheNextTookUp() throws Exception
    {
        startStages(PIPELINE);
        UUID item = UUID.randomUUID();
        String table = "sdh.alpha_split.split_records";
        String location = "s3://bucket/split/replaced.parquet";

        try (HikariDataSource split = pool("split", PIPELINE);
                HikariDataSource convert = pool("convert", PIPELINE))
        {
            JdbcReplacedFiles replaced = new JdbcReplacedFiles(split,
                    schema("split", PIPELINE),
                    JdbcReplacedFiles.TakenUp.records(
                            schema("convert", PIPELINE), "convert"),
                    Duration.ZERO, Duration.ofDays(30),
                    Duration.ofSeconds(10)).createTablesIfMissing();
            replaced.hold(table, List.of(new ReplacedFiles.Replaced(location,
                    LocalDate.now(), Set.of(new ReplacedFiles.RecordKey(item,
                            "r1")))));

            assertThat(replaced.releasable(table)).as("not yet taken up")
                    .isEmpty();
            execute(convert, "INSERT INTO convert_alpha.stage_record (stage,"
                    + " item_id, record_id, state, owner, attempts)"
                    + " VALUES ('convert', '" + item + "', 'r1', 'STORED',"
                    + " 'pod', 1)");
            assertThat(replaced.releasable(table)).as("taken up")
                    .containsExactly(location);
        }
    }

    /**
     * A database laid out as before 2026-11-28, every stage acting as the
     * catalog role and the landing node's tables in {@code public}, is
     * changed by postgres-stage-roles.sql to a role per stage, nothing
     * lost: the landing node's tables move to its schema, every stage's
     * tables become its role's, and the stages start as their own roles.
     *
     * @throws Exception if the test fails
     */
    @Test
    void theOldLayoutIsChangedToARolePerStage() throws Exception
    {
        layOutAsBefore(OLD);
        try (HikariDataSource landing = pool("landing", OLD))
        {
            new JdbcLeaseStore(landing, "sdh_lease", Duration.ofSeconds(10))
                    .createTableIfMissing();
            AuditTables.besideLeaseTable("sdh_lease")
                    .createIfMissing(landing, 10);
            execute(landing, "INSERT INTO sdh_lease VALUES ('landing-beta',"
                    + " 'pod', 1, now(), now(), now())");
        }
        for (String stage : List.of("split", "convert"))
        {
            try (HikariDataSource pool = pool(stage, OLD))
            {
                registry(pool, stage, OLD).createTablesIfMissing();
            }
        }
        assertThat(owners(OLD, "convert_beta")).containsOnly("catalog_beta");

        psql("postgres-stage-roles.sql", OLD);

        assertThat(tables(OLD, "public")).containsExactlyInAnyOrder(
                "iceberg_tables", "iceberg_namespace_properties");
        assertThat(owners(OLD, "landing_beta")).containsOnly("landing_beta");
        assertThat(owners(OLD, "split_beta")).containsOnly("splitter_beta");
        assertThat(owners(OLD, "convert_beta")).containsOnly("convert_beta");
        assertThat(rows(OLD, "landing_beta.sdh_lease")).isEqualTo(1);
        startStages(OLD);
        try (HikariDataSource split = pool("split", OLD))
        {
            assertThat(count(split, "convert_beta.stage_item")).isZero();
            assertThat(count(split, "convert_beta.stage_record")).isZero();
            assertRefused(split, "SELECT pending_message"
                    + " FROM convert_beta.stage_record");
            assertRefused(split, "SELECT 1 FROM landing_beta.sdh_lease");
        }
    }

    /**
     * Each stage makes its tables, as it does at startup, logged in as its
     * own role, with its lease table in its own schema
     * (deploy/reference/*-application.yml).
     *
     * @param pipeline the pipeline
     */
    static void startStages(String pipeline)
    {
        for (String stage : ROLES.keySet())
        {
            try (HikariDataSource pool = pool(stage, pipeline))
            {
                String schema = schema(stage, pipeline);
                new JdbcLeaseStore(pool, schema + ".sdh_lease",
                        Duration.ofSeconds(10)).createTableIfMissing();
                AuditTables.besideLeaseTable(schema + ".sdh_lease")
                        .createIfMissing(pool, 10);
                new ControlState(pool, schema, stage + "/" + pipeline)
                        .createTableIfMissing();
                purges(pool, stage, pipeline).createTableIfMissing();
                if (!stage.equals("landing"))
                {
                    registry(pool, stage, pipeline).createTablesIfMissing();
                }
            }
        }
    }

    /**
     * A stage's purges, the landing node's being the pipeline's.
     *
     * @param pool     a pool logged in as the stage
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return them
     */
    static PurgeRequests purges(HikariDataSource pool, String stage,
            String pipeline)
    {
        return new PurgeRequests(pool, schema(stage, pipeline),
                stage + "/" + pipeline, stage.equals("landing"));
    }

    /**
     * Lays out a pipeline's database as postgres.sql did before
     * 2026-11-28: every stage's login role acting as the catalog role.
     *
     * @param pipeline the pipeline
     * @throws Exception if it can't
     */
    static void layOutAsBefore(String pipeline) throws Exception
    {
        String catalog = "catalog_" + pipeline;
        String database = "sdh_" + pipeline;
        // One statement to each -c: psql runs a -c's statements as one
        // transaction, which CREATE DATABASE can't be in.
        List<String> command = new ArrayList<>(List.of("psql", "-U",
                postgres.getUsername(), "-d", "postgres", "-q", "-v",
                "ON_ERROR_STOP=1"));
        List<String> sql = new ArrayList<>(List.of(
                "CREATE ROLE " + catalog + " NOLOGIN",
                "CREATE DATABASE " + database + " OWNER " + catalog,
                "REVOKE ALL ON DATABASE " + database + " FROM PUBLIC"));
        for (String role : ROLES.values())
        {
            String name = role + "_" + pipeline;
            sql.add("CREATE ROLE " + name + " LOGIN IN ROLE " + catalog);
            sql.add("GRANT CONNECT ON DATABASE " + database + " TO " + name);
            sql.add("ALTER ROLE " + name + " SET role = '" + catalog + "'");
        }
        for (String statement : sql)
        {
            command.add("-c");
            command.add(statement);
        }
        exec("The old layout", command.toArray(String[]::new));
        exec("The old layout's public", "psql", "-U", postgres.getUsername(),
                "-d", database, "-q", "-v", "ON_ERROR_STOP=1", "-c",
                "GRANT ALL ON SCHEMA public TO " + catalog);
        passwords(pipeline);
    }

    /**
     * A stage's registry, as the stage makes it.
     *
     * @param pool     the stage's connections
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return the registry
     */
    static StageRegistry registry(HikariDataSource pool, String stage,
            String pipeline)
    {
        return new StageRegistry(pool, schema(stage, pipeline), stage, "pod",
                Duration.ofSeconds(10));
    }

    /**
     * Runs one of the reference files with psql, as their header says.
     *
     * @param file     the file
     * @param pipeline the pipeline
     * @throws Exception if it fails
     */
    static void psql(String file, String pipeline) throws Exception
    {
        exec(file, "psql", "-U", postgres.getUsername(), "-d", "postgres",
                "-q", "-v", "ON_ERROR_STOP=1", "-v", "pipeline=" + pipeline,
                "-f", "/tmp/sdh/" + file);
    }

    /**
     * Gives each of a pipeline's stage roles a password.
     *
     * @param pipeline the pipeline
     * @throws Exception if it can't
     */
    static void passwords(String pipeline) throws Exception
    {
        StringBuilder sql = new StringBuilder();
        for (String role : ROLES.values())
        {
            String name = role + "_" + pipeline;
            String password = HexFormat.of().formatHex(
                    new SecureRandom().generateSeed(16));
            PASSWORDS.put(name, password);
            sql.append("ALTER ROLE ").append(name).append(" PASSWORD '")
                    .append(password).append("';");
        }
        exec("The passwords", "psql", "-U", postgres.getUsername(), "-d",
                "postgres", "-q", "-v", "ON_ERROR_STOP=1", "-c",
                sql.toString());
    }

    /**
     * Runs a command in Postgres's container.
     *
     * @param what    what it does, for a failure
     * @param command the command
     * @throws Exception if it fails
     */
    static void exec(String what, String... command) throws Exception
    {
        Container.ExecResult result = postgres.execInContainer(command);
        if (result.getExitCode() != 0)
        {
            throw new IllegalStateException(what + " failed ("
                    + result.getExitCode() + "): "
                    + result.getStderr().strip());
        }
    }

    /**
     * A stage's connections, as its role, to its pipeline's database.
     *
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return the pool
     */
    static HikariDataSource pool(String stage, String pipeline)
    {
        String role = role(stage, pipeline);
        return LeaseDatabase.dataSource(new CommonSettings.Jdbc(
                url(pipeline), role, PASSWORDS.get(role), "sdh_lease", 2));
    }

    /**
     * The Iceberg JDBC catalog, as a stage's role, as the stage opens it.
     *
     * @param pool     the stage's connections, only to find its role
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return the catalog
     */
    static JdbcCatalog catalog(HikariDataSource pool, String stage,
            String pipeline)
    {
        String role = role(stage, pipeline);
        JdbcCatalog catalog = new JdbcCatalog();
        catalog.initialize("sdh", Map.of("uri", url(pipeline), "jdbc.user",
                role, "jdbc.password", PASSWORDS.get(role),
                "jdbc.schema-version", "V1", "warehouse", "memory://w",
                "io-impl", "org.apache.iceberg.inmemory.InMemoryFileIO"));
        return catalog;
    }

    /**
     * A pipeline's database's JDBC URL.
     *
     * @param pipeline the pipeline
     * @return the URL
     */
    static String url(String pipeline)
    {
        return "jdbc:postgresql://" + postgres.getHost() + ":"
                + postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)
                + "/sdh_" + pipeline;
    }

    /**
     * A stage's role.
     *
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return the role's name
     */
    static String role(String stage, String pipeline)
    {
        return ROLES.get(stage) + "_" + pipeline;
    }

    /**
     * A stage's schema.
     *
     * @param stage    the stage
     * @param pipeline the pipeline
     * @return the schema's name
     */
    static String schema(String stage, String pipeline)
    {
        return stage + "_" + pipeline;
    }

    /**
     * The owners of a schema's tables, as the superuser sees them.
     *
     * @param pipeline the pipeline whose database it is in
     * @param schema   the schema
     * @return each table's owner
     * @throws SQLException if they can't be read
     */
    static List<String> owners(String pipeline, String schema)
            throws SQLException
    {
        return column(pipeline, "SELECT tableowner FROM pg_tables"
                + " WHERE schemaname = '" + schema + "'");
    }

    /**
     * A schema's tables, as the superuser sees them.
     *
     * @param pipeline the pipeline whose database it is in
     * @param schema   the schema
     * @return the tables' names
     * @throws SQLException if they can't be read
     */
    static List<String> tables(String pipeline, String schema)
            throws SQLException
    {
        return column(pipeline, "SELECT tablename FROM pg_tables"
                + " WHERE schemaname = '" + schema + "'");
    }

    /**
     * A table's rows, as the superuser counts them.
     *
     * @param pipeline the pipeline whose database it is in
     * @param table    the table
     * @return how many
     * @throws SQLException if they can't be counted
     */
    static int rows(String pipeline, String table) throws SQLException
    {
        return Integer.parseInt(column(pipeline,
                "SELECT count(*) FROM " + table).get(0));
    }

    /**
     * A query's first column, as the superuser.
     *
     * @param pipeline the pipeline whose database it is in
     * @param sql      the query
     * @return its values, as text
     * @throws SQLException if it fails
     */
    static List<String> column(String pipeline, String sql)
            throws SQLException
    {
        try (Connection connection = DriverManager.getConnection(
                url(pipeline), postgres.getUsername(),
                postgres.getPassword());
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(sql))
        {
            List<String> values = new ArrayList<>();
            while (rows.next())
            {
                values.add(rows.getString(1));
            }
            return values;
        }
    }

    /**
     * A table's rows, as a stage counts them.
     *
     * @param pool  the stage's connections
     * @param table the table
     * @return how many
     * @throws SQLException if it is refused
     */
    static long count(HikariDataSource pool, String table)
            throws SQLException
    {
        try (Connection connection = pool.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(
                        "SELECT count(*) FROM " + table))
        {
            rows.next();
            return rows.getLong(1);
        }
    }

    /**
     * Runs a statement as a stage.
     *
     * @param pool the stage's connections
     * @param sql  the statement
     * @throws SQLException if it fails
     */
    static void execute(HikariDataSource pool, String sql)
            throws SQLException
    {
        try (Connection connection = pool.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute(sql);
        }
    }

    /**
     * Expects a statement to be refused a stage for a right it lacks.
     *
     * @param pool the stage's connections
     * @param sql  the statement
     */
    static void assertRefused(HikariDataSource pool, String sql)
    {
        assertThatThrownBy(() -> execute(pool, sql)).as(sql)
                .isInstanceOf(SQLException.class)
                .extracting(failure -> ((SQLException) failure).getSQLState())
                .isEqualTo(NO_RIGHT);
    }
}
