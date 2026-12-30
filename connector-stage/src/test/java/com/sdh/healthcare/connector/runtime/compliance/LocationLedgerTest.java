/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Answer;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Held;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * {@link LocationLedger} and {@link LocationRecorder}: each stage keeps
 * where its data goes in the pipeline's shared schema, and stages whose
 * boundaries differ are found (DATA-BOUNDARY.md, B1 and B6). Here, beside
 * the tests' database, in the package of what it tests.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LocationLedgerTest
{

    /** The database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** A schema of each test's own. */
    private final String schema = "locations_"
            + UUID.randomUUID().toString().replace("-", "").substring(0, 12);

    /** The rows. */
    private final LocationLedger ledger =
            new LocationLedger(dataSource, schema);

    /** Creates the tests; JUnit runs each test on a new instance. */
    LocationLedgerTest()
    {
    }

    /**
     * What the provider said of a bucket and its copy is kept, with how
     * each stands, what goes there and why a crossing is allowed; and
     * nothing of a setting's value.
     */
    @Test
    void keepsWhatTheProviderSaid()
    {
        Map<String, String> settings = Map.of(
                DataBoundary.BOUNDARY, "CA",
                DataBoundary.LOCATIONS, "cluster=ca-central-1,"
                        + "db.example.org=CA",
                DataBoundary.CROSSINGS + "[0].destination", "otlp.example.org",
                DataBoundary.CROSSINGS + "[0].location", "US",
                DataBoundary.CROSSINGS + "[0].data", "pseudonymous",
                DataBoundary.CROSSINGS + "[0].basis", "PIA 2026-7",
                "sdh.telemetry.otlp.endpoint", "https://otlp.example.org",
                "sdh.lease.jdbc.url", "jdbc:postgresql://db.example.org/p"
                        + "?password=hidden-value",
                "sdh.storage.warehouse", "s3://records/w");
        DataBoundary boundary = DataBoundary.of(settings, question ->
                new Answer(List.of(new Held(question.id(), "ca-central-1"),
                        new Held("s3://records-copy", "us-east-1")), true));
        assertThat(boundary.asked()).isTrue();
        assertThat(located("CA").boundary().asked()).isFalse();
        Instant asked = Instant.parse("2026-12-29T10:00:00Z");

        recorder("split/a", new LocationRecorder.Located(boundary, asked))
                .pass();

        List<LocationLedger.Row> rows = ledger.all();
        assertThat(rows).singleElement().satisfies(row ->
        {
            assertThat(row.scope()).isEqualTo("split/a");
            assertThat(row.part()).isEqualTo("worker");
            assertThat(row.boundary()).containsExactly("CA");
            assertThat(row.askedAt()).isEqualTo(asked);
            assertThat(row.current()).isTrue();
        });
        assertThat(told(rows, "s3://records"))
                .containsEntry("location", "ca-central-1")
                .containsEntry("country", "CA")
                .containsEntry("known", "found")
                .containsEntry("standing", "inside")
                .containsEntry("data", "phi")
                .containsEntry("copiesTold", true);
        assertThat(told(rows, "s3://records-copy"))
                .containsEntry("standing", "outside");
        assertThat(told(rows, "db.example.org"))
                .containsEntry("known", "declared")
                .containsEntry("standing", "inside");
        assertThat(told(rows, "otlp.example.org"))
                .containsEntry("standing", "crossing")
                .containsEntry("data", "pseudonymous")
                .containsEntry("basis", "PIA 2026-7");
        assertThat(rows.toString()).doesNotContain("hidden-value");
    }

    /**
     * Stages agree whatever the order their boundary is listed in; one with
     * another boundary, or none, is found, and agreement found again; one
     * not seen for an hour doesn't count.
     *
     * @throws SQLException if the test's own statement fails
     */
    @Test
    void findsStagesWithDifferentBoundaries() throws SQLException
    {
        assertThat(recorder("landing/a", located("CA,US")).pass())
                .isEqualTo(1);
        assertThat(recorder("split/a", located("US,CA")).pass())
                .isEqualTo(1);
        assertThat(recorder("convert/a", located("CA")).pass()).isEqualTo(2);
        assertThat(recorder("transform/a", located("")).pass()).isEqualTo(3);
        assertThat(recorder("convert/a", located("CA,US")).pass())
                .isEqualTo(2);
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute("UPDATE " + schema + ".sdh_data_location SET"
                    + " seen_at = now() - interval '61 minutes' WHERE scope"
                    + " = 'transform/a'");
        }
        assertThat(recorder("split/a", located("CA,US")).pass())
                .isEqualTo(1);
        assertThat(ledger.all()).filteredOn(row -> !row.current())
                .extracting(LocationLedger.Row::scope)
                .containsExactly("transform/a");
    }

    /** What goes to a destination is told by the settings that name it. */
    @Test
    void tellsWhatGoesWhere()
    {
        DataBoundary boundary = DataBoundary.of(Map.of(
                "sdh.telemetry.otlp.endpoint", "https://otlp.example.org",
                "sdh.control.auth.oidc.issuer", "https://login.example.org",
                "sdh.crypto.keys.records-kek",
                "arn:aws:kms:ca-central-1:111122223333:key/k",
                "sdh.input.uri", "kafka:t?brokers=kafka.example.org:9093"));

        assertThat(LocationLedger.describe(boundary))
                .extracting(each -> each.get("data"),
                        each -> each.get("standing"))
                .contains(tuple("none",
                        "no-boundary"));
        Map<String, Object> data = new HashMap<>();
        LocationLedger.describe(boundary).forEach(each -> data.put(
                (String) each.get("destination"), each.get("data")));
        assertThat(data).containsEntry("otlp.example.org", "pseudonymous")
                .containsEntry("login.example.org", "none")
                .containsEntry("kafka.example.org", "phi");
    }

    /** A database that fails stops nothing: the row waits. */
    @Test
    void aFailingDatabaseStopsNothing()
    {
        PGSimpleDataSource nowhere = new PGSimpleDataSource();
        nowhere.setURL("jdbc:postgresql://127.0.0.1:1/none");
        LocationLedger unmade = new LocationLedger(nowhere, schema);
        LocationRecorder recorder = new LocationRecorder(unmade, "split/a",
                "worker", () -> located("CA"));

        assertThat(recorder.pass()).isEqualTo(1);
        assertThatThrownBy(ledger::all)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("42P01");
    }

    /** A schema's name is checked before it is put in a statement. */
    @Test
    void refusesASchemaThatIsNoName()
    {
        assertThatThrownBy(() -> new LocationLedger(dataSource, "a; drop"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(LocationLedger.SCHEMA)
                .hasMessageNotContaining("drop");
    }

    /**
     * The reference layout makes the table as the code does.
     *
     * @throws Exception if the layout can't be read
     */
    @Test
    void theLayoutMakesTheTableAsTheCodeDoes() throws Exception
    {
        Matcher laidOut = Pattern.compile("CREATE TABLE IF NOT EXISTS"
                + " :\"control_schema\"\\.sdh_data_location[^;]*")
                .matcher(Files.readString(Path.of("..", "deploy",
                        "reference", "postgres-layout.sql"),
                        StandardCharsets.UTF_8));

        assertThat(laidOut.find()).isTrue();
        assertThat(laidOut.group().replace(":\"control_schema\"", schema)
                .replaceAll("\\s+", " "))
                .isEqualTo(LocationLedger.ddl(schema)
                        .replaceAll("\\s+", " "));
    }

    /**
     * A recorder of a stage's worker, not started.
     *
     * @param scope   the stage
     * @param located its boundary
     * @return it
     */
    private LocationRecorder recorder(String scope,
            LocationRecorder.Located located)
    {
        return new LocationRecorder(ledger, scope, LocationRecorder.WORKER,
                () -> located);
    }

    /**
     * A boundary, with the provider not asked.
     *
     * @param boundary what it allows; empty for none
     * @return it
     */
    private static LocationRecorder.Located located(String boundary)
    {
        return new LocationRecorder.Located(DataBoundary.of(Map.of(
                DataBoundary.BOUNDARY, boundary)), null);
    }

    /**
     * What is kept of a destination.
     *
     * @param rows the rows
     * @param id   the destination
     * @return it
     */
    private static Map<String, Object> told(List<LocationLedger.Row> rows,
            String id)
    {
        return rows.stream().flatMap(row -> row.destinations().stream())
                .filter(each -> id.equals(each.get("destination")))
                .findAny().orElseThrow();
    }
}
