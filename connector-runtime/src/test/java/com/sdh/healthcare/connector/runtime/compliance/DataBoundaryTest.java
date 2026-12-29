/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Finding;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Outcome;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary.Destination;
import com.sdh.healthcare.connector.runtime.compliance.DataBoundary.Source;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The data boundary (docs/security/DATA-BOUNDARY.md, B1 to B3), on
 * settings as a node's environment gives them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DataBoundaryTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    DataBoundaryTest()
    {
    }

    /**
     * A stage in Ohio, with every location known and US allowed.
     *
     * @return the settings, to change one at a time
     */
    private static Map<String, String> ohio()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(DataBoundary.BOUNDARY, "US");
        settings.put(DataBoundary.LOCATIONS,
                "cluster=us-east-2, *.corp.example=us-east-2");
        settings.put("sdh.lease.jdbc.url",
                "jdbc:postgresql://db.corp.example:5432/sdh");
        settings.put("sdh.storage.catalog.warehouse", "s3://silver/w");
        settings.put("sdh.storage.catalog.client.region", "us-east-2");
        settings.put("sdh.crypto.wrap-provider", "aws-kms");
        settings.put("sdh.crypto.sign-provider", "aws-kms");
        settings.put("sdh.crypto.aws.region", "us-east-2");
        settings.put("sdh.crypto.keys.records-kek", "alias/records");
        settings.put("sdh.stage.input.uri", "kafka:p.split?brokers="
                + "k1.corp.example:9093,k2.corp.example:9093"
                + "&securityProtocol=SASL_SSL");
        settings.put("sdh.telemetry.otlp.endpoint",
                "http://otel-collector.sdh-infra.svc:4318");
        return settings;
    }

    /**
     * The one destination a setting names.
     *
     * @param name     the setting
     * @param value    its value
     * @param settings others beside it
     * @return the destination
     */
    private static Destination only(String name, String value,
            Map<String, String> settings)
    {
        Map<String, String> all = new TreeMap<>(settings);
        all.put(name, value);
        return DataBoundary.of(all).destinations().stream()
                .filter(each -> each.settings().contains(name))
                .reduce((one, other) ->
                {
                    throw new AssertionError(one + " and " + other);
                }).orElseThrow(() -> new AssertionError("none for " + name));
    }

    /** With no boundary nothing is refused, whatever the locations. */
    @Test
    void noBoundaryRefusesNothing()
    {
        Map<String, String> settings = ohio();
        settings.remove(DataBoundary.BOUNDARY);
        settings.remove(DataBoundary.LOCATIONS);

        DataBoundary boundary = DataBoundary.of(settings);

        assertThat(boundary.set()).isFalse();
        assertThat(boundary.findings()).isEmpty();
        assertThat(boundary.crossed()).isEmpty();
    }

    /** A country allows every region in it, and a region only itself. */
    @Test
    void aCountryAllowsItsRegions()
    {
        Map<String, String> settings = ohio();
        assertThat(DataBoundary.of(settings).findings()).isEmpty();

        settings.put(DataBoundary.BOUNDARY, "US-East-2");
        assertThat(DataBoundary.of(settings).findings()).isEmpty();

        settings.put(DataBoundary.BOUNDARY, "us-west-2");
        assertThat(DataBoundary.of(settings).findings()).isNotEmpty();
    }

    /** Canada's boundary refuses each thing in Ohio, by setting name. */
    @Test
    void whatIsOutsideIsRefused()
    {
        Map<String, String> settings = ohio();
        settings.put(DataBoundary.BOUNDARY, "CA");

        assertThat(DataBoundary.of(settings).findings())
                .allMatch(each -> each.check()
                        == ComplianceCheck.DATA_BOUNDARY)
                .extracting(Finding::setting).containsExactlyInAnyOrder(
                        "sdh.compliance.locations (cluster)",
                        "sdh.lease.jdbc.url",
                        "sdh.storage.catalog.warehouse",
                        "sdh.crypto.aws.region", "sdh.stage.input.uri",
                        "sdh.telemetry.otlp.endpoint");
    }

    /**
     * A location known only as the country isn't shown to be inside a
     * boundary of one region.
     */
    @Test
    void aCountryAloneIsNotInsideARegion()
    {
        Map<String, String> settings = ohio();
        settings.put(DataBoundary.BOUNDARY, "us-east-2");
        settings.put(DataBoundary.LOCATIONS,
                "cluster=us-east-2,*.corp.example=US");

        assertThat(DataBoundary.of(settings).findings())
                .contains(new Finding(ComplianceCheck.DATA_BOUNDARY,
                        "sdh.lease.jdbc.url"));
    }

    /** A destination with no known location is refused, or waived. */
    @Test
    void anUnknownLocationIsRefusedUnlessWaived()
    {
        Map<String, String> settings = ohio();
        settings.put(ComplianceRules.PROFILE, "none");
        settings.put("sdh.lease.jdbc.url", "jdbc:postgresql://db/sdh");
        Finding unknown = new Finding(ComplianceCheck.DATA_LOCATION,
                "sdh.lease.jdbc.url");

        Outcome outcome = ComplianceRules.evaluate(settings,
                option -> Optional.empty());
        assertThat(outcome.refused()).containsExactly(unknown);

        settings.put(ComplianceRules.WAIVE + "data-location", "Moving in Q1");
        outcome = ComplianceRules.evaluate(settings,
                option -> Optional.empty());
        assertThat(outcome.passed()).isTrue();
        assertThat(outcome.waived()).containsEntry(unknown, "Moving in Q1");
    }

    /** Being outside the boundary can't be waived, under any profile. */
    @Test
    void beingOutsideCannotBeWaived()
    {
        Map<String, String> settings = ohio();
        settings.put(ComplianceRules.PROFILE, "none");
        settings.put(DataBoundary.BOUNDARY, "CA");
        assertThat(ComplianceRules.evaluate(settings,
                option -> Optional.empty()).passed()).isFalse();

        settings.put(ComplianceRules.WAIVE + "data-boundary", "Because");
        assertThatThrownBy(() -> ComplianceRules.evaluate(settings,
                option -> Optional.empty()))
                .hasMessageContaining("can't be waived");
    }

    /** Where the stage itself runs must be declared. */
    @Test
    void whereTheStageRunsMustBeDeclared()
    {
        Map<String, String> settings = ohio();
        settings.put(DataBoundary.LOCATIONS, "*.corp.example=us-east-2");

        assertThat(DataBoundary.of(settings).findings())
                .containsExactlyInAnyOrder(
                        new Finding(ComplianceCheck.DATA_LOCATION,
                                "sdh.compliance.locations (cluster)"),
                        new Finding(ComplianceCheck.DATA_LOCATION,
                                "sdh.telemetry.otlp.endpoint"));
    }

    /** What the settings tell wins over a declaration that differs. */
    @Test
    void aDeclarationCannotHideWhatTheSettingsTell()
    {
        Map<String, String> settings = ohio();
        settings.put(DataBoundary.BOUNDARY, "CA");
        settings.put(DataBoundary.LOCATIONS, "cluster=CA,"
                + "*.corp.example=CA,s3://silver=CA,aws-kms=CA");

        assertThat(DataBoundary.of(settings).findings())
                .containsExactlyInAnyOrder(
                        new Finding(ComplianceCheck.DATA_LOCATION,
                                DataBoundary.LOCATIONS),
                        new Finding(ComplianceCheck.DATA_BOUNDARY,
                                "sdh.storage.catalog.warehouse"),
                        new Finding(ComplianceCheck.DATA_BOUNDARY,
                                "sdh.crypto.aws.region"));
    }

    /** A named crossing lets its own destination out, and no other. */
    @Test
    void aCrossingAllowsWhatItNames()
    {
        Map<String, String> settings = ohio();
        String crossing = DataBoundary.CROSSINGS + "[0].";
        settings.put("sdh.telemetry.otlp.endpoint",
                "https://otlp.vendor.example");
        settings.put(crossing + "destination", "otlp.vendor.example");
        settings.put(crossing + "location", "IE");
        settings.put(crossing + "data", "pseudonymous");
        settings.put(crossing + "basis", "PIA-2027-014");

        DataBoundary boundary = DataBoundary.of(settings);
        assertThat(boundary.findings()).isEmpty();
        assertThat(boundary.crossed()).singleElement().satisfies(each ->
        {
            assertThat(each.id()).isEqualTo("otlp.vendor.example");
            assertThat(each.location().name()).isEqualTo("IE");
            assertThat(each.crossing().basis()).isEqualTo("PIA-2027-014");
        });

        settings.put("sdh.telemetry.otlp.endpoint",
                "https://otlp.other.example");
        assertThat(DataBoundary.of(settings).findings()).containsExactly(
                new Finding(ComplianceCheck.DATA_LOCATION,
                        "sdh.telemetry.otlp.endpoint"));

        // Named for Ireland, and found in Oregon.
        settings.put(DataBoundary.BOUNDARY, "us-east-2");
        settings.put("sdh.telemetry.otlp.endpoint",
                "https://x.us-west-2.amazonaws.com");
        settings.put(crossing + "destination", "x.us-west-2.amazonaws.com");
        assertThat(DataBoundary.of(settings).findings()).containsExactly(
                new Finding(ComplianceCheck.DATA_BOUNDARY,
                        "sdh.telemetry.otlp.endpoint"));
    }

    /**
     * A crossing without a basis, or with a part it shouldn't have, is
     * refused.
     */
    @Test
    void anIncompleteCrossingIsRefused()
    {
        Map<String, String> settings = ohio();
        String crossing = DataBoundary.CROSSINGS + "[0].";
        settings.put(crossing + "destination", "secret-host.example");
        settings.put(crossing + "location", "IE");
        settings.put(crossing + "data", "phi");
        assertThatThrownBy(() -> DataBoundary.of(settings))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("basis")
                .hasMessageNotContaining("secret-host");

        settings.put(crossing + "basis", "PIA-1");
        settings.put(crossing + "data", "some");
        assertThatThrownBy(() -> DataBoundary.of(settings))
                .hasMessageContaining("pseudonymous");

        settings.put(crossing + "data", "phi");
        settings.put(crossing + "why", "x");
        assertThatThrownBy(() -> DataBoundary.of(settings))
                .hasMessageContaining("isn't a part");
    }

    /**
     * A boundary of something that is no place is refused, not ignored.
     *
     * @param boundary the boundary
     */
    @ParameterizedTest
    @ValueSource(strings = {"EU", "Canada", "ca-centrl-1", "US,ZZ"})
    void aMistypedLocationIsRefused(String boundary)
    {
        Map<String, String> settings = ohio();
        settings.put(DataBoundary.BOUNDARY, boundary);

        assertThatThrownBy(() -> DataBoundary.of(settings))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith(DataBoundary.BOUNDARY)
                .hasMessageNotContaining(boundary);
    }

    /** A region newer than this release is used once it is declared. */
    @Test
    void aNewRegionCanBeDeclared()
    {
        Map<String, String> settings = ohio();
        settings.put("sdh.storage.catalog.client.region", "us-north-9");
        assertThat(DataBoundary.of(settings).findings()).containsExactly(
                new Finding(ComplianceCheck.DATA_LOCATION,
                        "sdh.storage.catalog.warehouse"));

        settings.merge(DataBoundary.LOCATIONS, ",us-north-9=US",
                String::concat);
        assertThat(DataBoundary.of(settings).findings()).isEmpty();
    }

    /**
     * Each kind of address is recognised, with the region it tells.
     *
     * @param name     the setting
     * @param value    its value
     * @param id       the destination
     * @param location where the settings tell it is; empty if they don't
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "sdh.stage.output.uri | kafka://t?brokers=b.kafka.us-east-2"
                + ".amazonaws.com:9096 | b.kafka.us-east-2.amazonaws.com"
                + " | us-east-2",
        "sdh.queue.uri | kafka:t?schema=http://localhost/x&brokers=k:9 | k |",
        "sdh.queue.uri | aws2-sqs:q?region=ca-central-1 | aws2-sqs"
                + " | ca-central-1",
        "sdh.queue.uri | google-pubsub:p:t | google-pubsub |",
        "sdh.queue.uri | azure-eventhubs:ns/hub"
                + " | ns.servicebus.windows.net |",
        "sdh.queue.uri | azure-servicebus:q?connectionString=RAW(Endpoint="
                + "sb://ns.servicebus.windows.net/;Key=k)"
                + " | ns.servicebus.windows.net |",
        "sdh.queue.uri | nats:topic | nats |",
        "sdh.queue.artemis.broker-url | tcp://a.example:61616?ssl=true"
                + " | a.example |",
        "sdh.landing.source.sftp.host | files.hospital.example"
                + " | files.hospital.example |",
        "sdh.crypto.vault.address | https://vault.example:8200"
                + " | vault.example |",
        "sdh.crypto.keys.records-kek"
                + " | arn:aws:kms:ca-west-1:123456789012:key/abc"
                + " | arn:aws:kms:ca-west-1:123456789012:key/abc"
                + " | ca-west-1",
        "sdh.crypto.keys.records-kek"
                + " | projects/p/locations/northamerica-northeast2/keyRings/r"
                + " | gcp:northamerica-northeast2 | northamerica-northeast2",
        "sdh.storage.catalog.adls.connection-string"
                + " | AccountName=acct;AccountKey=abc | acct.blob.core"
                + ".windows.net |",
        "sdh.x.warehouse | abfss://c@acct.dfs.core.windows.net/w"
                + " | acct.dfs.core.windows.net |",
        "sdh.x.warehouse | gs://gold/w | gs://gold |",
        "sdh.x.token-endpoint | https://login.example/t | login.example |",
        "sdh.control.auth.jwt.issuer-uri | https://id.example/r"
                + " | id.example |",
        "sdh.x.uri | jdbc:oracle:thin:@db:1521/x | jdbc |"})
    void recognisesEachKindOfAddress(String name, String value, String id,
            String location)
    {
        Destination found = only(name, value, Map.of());

        assertThat(found.id()).isEqualTo(id);
        assertThat(found.location() == null ? null
                : found.location().name()).isEqualTo(location);
        assertThat(found.source()).isEqualTo(location == null
                ? Source.UNKNOWN : Source.SETTINGS);
    }

    /**
     * What isn't a destination isn't taken for one: names that look like
     * addresses, the node itself, files, a login's text, the CA's signed
     * lists.
     *
     * @param name  the setting
     * @param value its value
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "sdh.control.auth.jwt.audience | https://sdh.example/control",
        "sdh.control.auth.jwt.mfa.acr | http://schemas.example/mfa",
        "sdh.transform.provenance.organization.identifier"
                + " | https://hospital.example/id",
        "sdh.control.auth.mtls.crl-urls | http://crl.example/ca.crl",
        "sdh.x.endpoint | http://localhost:4318",
        "sdh.x.url | http://127.0.0.1:8200",
        "sdh.x.warehouse | file:///tmp/w",
        "sdh.x.uri | direct:start",
        "sdh.x.password | abc=http://not-a-host",
        "sdh.landing.http.address | 0.0.0.0"})
    void whatIsNoDestinationIsLeftOut(String name, String value)
    {
        assertThat(DataBoundary.of(Map.of(name, value)).destinations())
                .extracting(Destination::id)
                .containsExactly(DataBoundary.CLUSTER);
    }

    /** A Kafka login's password isn't read as an address. */
    @Test
    void aLoginIsNotRead()
    {
        Destination found = only("sdh.queue.uri", "kafka:t?brokers=k:9"
                + "&saslJaasConfig=RAW(x password=\"=http://pw\";)"
                + "&groupId=g", Map.of());

        assertThat(found.id()).isEqualTo("k");
    }

    /**
     * A bucket behind an endpoint of its own is where that endpoint is,
     * whatever region its client is given.
     */
    @Test
    void aBucketBehindAnEndpointIsWhereTheEndpointIs()
    {
        Map<String, String> settings = Map.of(
                "sdh.x.warehouse", "s3://silver/w",
                "sdh.x.client.region", "us-east-1",
                "sdh.x.s3.endpoint", "https://s3.dc1.example:8333");

        assertThat(DataBoundary.of(settings).destinations())
                .extracting(Destination::id)
                .containsExactly(DataBoundary.CLUSTER, "s3.dc1.example");
    }

    /** The bucket a landing node lists is found by its name and region. */
    @Test
    void theIntakesBucketIsFound()
    {
        Destination found = only("sdh.landing.source.bucket.name", "in",
                Map.of("sdh.landing.source.type", "s3",
                        "sdh.landing.source.bucket.region", "us-west-2"));

        assertThat(found.id()).isEqualTo("s3://in");
        assertThat(found.location().country()).isEqualTo("US");
    }
}
