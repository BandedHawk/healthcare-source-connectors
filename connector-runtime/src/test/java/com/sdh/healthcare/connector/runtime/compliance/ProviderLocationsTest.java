/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Answer;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Held;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Kind;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Login;
import com.sdh.healthcare.connector.runtime.compliance.LocationAsker.Question;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests what is asked of AWS, against a server that answers as S3 and KMS
 * do, and of Google Cloud, against a mocked client.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ProviderLocationsTest
{

    /** A login, so no credentials are looked for. */
    private static final Login LOGIN = new Login("id", "secret", null);

    /** The server. */
    private HttpServer server;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ProviderLocationsTest()
    {
    }

    /**
     * Starts the server: bucket {@code plain} isn't replicated,
     * {@code copied} is copied to {@code far} and {@code hidden},
     * {@code moved} is in another region, {@code closed} won't tell of its
     * replicas, and {@code missing} isn't there.
     *
     * @throws IOException if it can't start
     */
    @BeforeEach
    void start() throws IOException
    {
        server = HttpServer.create(new InetSocketAddress(
                InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange ->
        {
            String bucket = exchange.getRequestURI().getPath().split("/")[1];
            if ("HEAD".equals(exchange.getRequestMethod()))
            {
                switch (bucket)
                {
                    case "missing", "hidden" -> reply(exchange, 404, null,
                            "");
                    case "moved" -> reply(exchange, 301, "us-west-2", "");
                    case "far" -> reply(exchange, 403, "us-east-1", "");
                    default -> reply(exchange, 200, "ca-central-1", "");
                }
                return;
            }
            switch (bucket)
            {
                case "copied" -> reply(exchange, 200, null,
                        "<ReplicationConfiguration><Role>r</Role>"
                        + rule("far", "Disabled") + rule("hidden", "Enabled")
                        + rule("far", "Enabled")
                        + "</ReplicationConfiguration>");
                case "closed" -> reply(exchange, 403, null,
                        "<Error><Code>AccessDenied</Code></Error>");
                default -> reply(exchange, 404, null, "<Error><Code>"
                        + "ReplicationConfigurationNotFoundError"
                        + "</Code></Error>");
            }
        });
        server.start();
    }

    /** Stops the server. */
    @AfterEach
    void stop()
    {
        server.stop(0);
    }

    /**
     * A replication rule.
     *
     * @param bucket where it copies to
     * @param status whether it is on
     * @return the rule, as S3 gives it
     */
    private static String rule(String bucket, String status)
    {
        return "<Rule><Status>" + status + "</Status><Destination><Bucket>"
                + "arn:aws:s3:::" + bucket
                + "</Bucket></Destination></Rule>";
    }

    /**
     * Answers a request.
     *
     * @param exchange the request
     * @param status   the status
     * @param region   the bucket's region; null to leave it out
     * @param body     the body
     */
    private static void reply(HttpExchange exchange, int status,
            String region, String body)
    {
        try (exchange)
        {
            if (region != null)
            {
                exchange.getResponseHeaders().add("x-amz-bucket-region",
                        region);
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status,
                    bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
        }
        catch (IOException failed)
        {
            throw new UncheckedIOException(failed);
        }
    }

    /**
     * Asks about a bucket or access point.
     *
     * @param kind what it is
     * @param name its name
     * @return the answer
     */
    private Answer ask(Kind kind, String name)
    {
        StoreVersioning.AccessPoints points =
                new StoreVersioning.AccessPoints()
                {
                    @Override
                    public List<StoreVersioning.Place> behind(
                            StoreVersioning.AccessPoint point)
                    {
                        return List.of(
                                new StoreVersioning.Place("plain",
                                        "ca-central-1"),
                                new StoreVersioning.Place("missing",
                                        "ca-west-1"));
                    }

                    @Override
                    public StoreVersioning.Verdict versioning(
                            StoreVersioning.Place place)
                    {
                        throw new AssertionError("not asked");
                    }
                };
        try (ProviderLocations provider = new ProviderLocations(points,
                () ->
                {
                    throw new AssertionError("not asked");
                }))
        {
            return provider.ask(new Question(kind, "s3://" + name, name,
                    "ca-central-1", "http://localhost:"
                            + server.getAddress().getPort(), LOGIN));
        }
    }

    /** A bucket that isn't replicated is in one place. */
    @Test
    void aPlainBucketIsInOnePlace()
    {
        assertThat(ask(Kind.S3_BUCKET, "plain")).isEqualTo(new Answer(
                List.of(new Held("s3://plain", "ca-central-1")), true));
    }

    /** S3 tells where a bucket is even as it sends the caller there. */
    @Test
    void aBucketInAnotherRegionIsFound()
    {
        assertThat(ask(Kind.S3_BUCKET, "moved").places()).containsExactly(
                new Held("s3://moved", "us-west-2"));
    }

    /**
     * Every replica counts, by a rule that is off too; one S3 won't tell
     * of is of no known region.
     */
    @Test
    void replicasAreFound()
    {
        assertThat(ask(Kind.S3_BUCKET, "copied")).isEqualTo(new Answer(
                List.of(new Held("s3://copied", "ca-central-1"),
                        new Held("s3://far", "us-east-1"),
                        new Held("s3://hidden", null)), true));
    }

    /** Without the right to its replication, the answer isn't whole. */
    @Test
    void replicasThatCannotBeReadAreTold()
    {
        assertThat(ask(Kind.S3_BUCKET, "closed")).isEqualTo(new Answer(
                List.of(new Held("s3://closed", "ca-central-1")), false));
    }

    /** A bucket that isn't there is no answer. */
    @Test
    void aMissingBucketIsNoAnswer()
    {
        assertThat(ask(Kind.S3_BUCKET, "missing")).isEqualTo(Answer.none());
    }

    /**
     * An access point is each bucket it leads to; one that doesn't answer
     * is where the access point says, and the answer isn't whole.
     */
    @Test
    void anAccessPointIsEachBucketBehindIt()
    {
        assertThat(ask(Kind.S3_ACCESS_POINT,
                "arn:aws:s3::123456789012:accesspoint/m1.mrap"))
                .isEqualTo(new Answer(List.of(
                        new Held("s3://plain", "ca-central-1"),
                        new Held("s3://missing", "ca-west-1")), false));
    }

    /**
     * A multi-Region key is where its primary and each replica are; a key
     * KMS won't describe is no answer.
     */
    @Test
    void aMultiRegionKeyIsInEachRegion()
    {
        server.removeContext("/");
        server.createContext("/", exchange ->
        {
            String asked = new String(exchange.getRequestBody()
                    .readAllBytes(), StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type",
                    "application/x-amz-json-1.1");
            if (asked.contains("alias/closed"))
            {
                reply(exchange, 400, null,
                        "{\"__type\":\"AccessDeniedException\"}");
                return;
            }
            String key = ":123456789012:key/mrk-1\",\"Region\":\"";
            reply(exchange, 200, null, "{\"KeyMetadata\":{\"KeyId\":"
                    + "\"mrk-1\",\"Arn\":\"arn:aws:kms:ca-central-1"
                    + ":123456789012:key/mrk-1\",\"MultiRegion\":true,"
                    + "\"MultiRegionConfiguration\":{\"MultiRegionKeyType"
                    + "\":\"REPLICA\",\"PrimaryKey\":{\"Arn\":\"arn:aws"
                    + ":kms:us-east-1" + key + "us-east-1\"},"
                    + "\"ReplicaKeys\":[{\"Arn\":\"arn:aws:kms"
                    + ":ca-central-1" + key + "ca-central-1\"},"
                    + "{\"Arn\":\"arn:aws:kms:ca-west-1" + key
                    + "ca-west-1\"}]}}}");
        });
        System.setProperty("aws.accessKeyId", "id");
        System.setProperty("aws.secretAccessKey", "secret");
        try (ProviderLocations provider = new ProviderLocations())
        {
            assertThat(provider.ask(key("alias/Records")))
                    .isEqualTo(new Answer(List.of(
                            new Held("alias/records", "ca-central-1"),
                            new Held("alias/records", "us-east-1"),
                            new Held("alias/records", "ca-west-1")), true));
            assertThat(provider.ask(key("alias/closed")))
                    .isEqualTo(Answer.none());
        }
        finally
        {
            System.clearProperty("aws.accessKeyId");
            System.clearProperty("aws.secretAccessKey");
        }
    }

    /**
     * A question about a key.
     *
     * @param alias its alias
     * @return the question
     */
    private Question key(String alias)
    {
        return new Question(Kind.KMS_KEY, alias.toLowerCase(Locale.ROOT),
                alias, "ca-central-1", "http://localhost:"
                        + server.getAddress().getPort(), null);
    }

    /** GCS: a region, a named dual-region, and a refusal. */
    @Test
    void aGoogleBucketIsWhereGoogleSays()
    {
        assertThat(gcs("NORTHAMERICA-NORTHEAST1")).isEqualTo(new Answer(
                List.of(new Held("gs://gold", "northamerica-northeast1")),
                true));
        assertThat(gcs("NAM4").places()).extracting(Held::region)
                .containsExactly("us-central1", "us-east1");
        assertThat(gcs(null)).isEqualTo(Answer.none());
    }

    /**
     * Asks about a Google Cloud Storage bucket.
     *
     * @param location where the service says it is; null for a refusal
     * @return the answer
     */
    private static Answer gcs(String location)
    {
        Storage storage = mock(Storage.class);
        if (location == null)
        {
            when(storage.get(eq("gold"),
                    any(Storage.BucketGetOption.class)))
                    .thenThrow(new StorageException(403, "denied"));
        }
        else
        {
            Bucket bucket = mock(Bucket.class);
            when(bucket.getLocation()).thenReturn(location);
            when(storage.get(eq("gold"),
                    any(Storage.BucketGetOption.class))).thenReturn(bucket);
        }
        try (ProviderLocations provider = new ProviderLocations(
                AwsAccessPoints.INSTANCE, () -> storage))
        {
            return provider.ask(new Question(Kind.GCS_BUCKET, "gs://gold",
                    "gold", null, null, null));
        }
    }
}
