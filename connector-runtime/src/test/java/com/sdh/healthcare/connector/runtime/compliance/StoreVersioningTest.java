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
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.GetBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.GetBucketVersioningResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Tests for {@link StoreVersioning}, against mocked S3 and GCS clients.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StoreVersioningTest
{

    /** A Multi-Region Access Point's ARN. */
    private static final String MRAP =
            "arn:aws:s3::111122223333:accesspoint/mfzwi23gnjvgw.mrap";

    /** A table's location in S3. */
    private static final String S3_TABLE =
            "s3://bronze/warehouse/sdh_ingest/landed_items";

    /** Creates the tests; JUnit runs each test on a new instance. */
    StoreVersioningTest()
    {
    }

    /** The bucket is a location's authority, and some locations have none. */
    @Test
    void theBucketIsTheLocationsAuthority()
    {
        assertThat(StoreVersioning.bucket(S3_TABLE)).contains("bronze");
        assertThat(StoreVersioning.bucket("gs://gold/wh/t")).contains("gold");
        assertThat(StoreVersioning.bucket(
                "abfss://silver@acct.dfs.core.windows.net/wh/t"))
                .contains("silver@acct.dfs.core.windows.net");
        assertThat(StoreVersioning.bucket("/var/data/wh/t")).isEmpty();
        assertThat(StoreVersioning.bucket("not a uri")).isEmpty();
    }

    /**
     * S3: enabled is on; suspended, or never enabled (no status), is off;
     * a refusal to answer is unknown.
     */
    @Test
    void s3SaysWhetherTheBucketKeepsVersions()
    {
        assertThat(StoreVersioning.of(s3(BucketVersioningStatus.ENABLED),
                S3_TABLE)).isEqualTo(StoreVersioning.Verdict.ON);
        assertThat(StoreVersioning.of(s3(BucketVersioningStatus.SUSPENDED),
                S3_TABLE)).isEqualTo(StoreVersioning.Verdict.OFF);
        assertThat(StoreVersioning.of(s3(null), S3_TABLE))
                .isEqualTo(StoreVersioning.Verdict.OFF);

        S3Client denied = mock(S3Client.class);
        when(denied.getBucketVersioning(
                any(GetBucketVersioningRequest.class)))
                .thenThrow(S3Exception.builder().statusCode(403).build());
        when(denied.getBucketVersioning(
                any(Consumer.class)))
                .thenThrow(S3Exception.builder().statusCode(403).build());
        assertThat(StoreVersioning.of(io(denied), S3_TABLE))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
    }

    /** GCS: the bucket's versioning flag; a failure or no bucket is unknown. */
    @Test
    void gcsSaysWhetherTheBucketKeepsVersions()
    {
        assertThat(StoreVersioning.gcs(gcs(Boolean.TRUE), "gold"))
                .isEqualTo(StoreVersioning.Verdict.ON);
        assertThat(StoreVersioning.gcs(gcs(Boolean.FALSE), "gold"))
                .isEqualTo(StoreVersioning.Verdict.OFF);
        assertThat(StoreVersioning.gcs(gcs(null), "gold"))
                .isEqualTo(StoreVersioning.Verdict.OFF);

        Storage missing = mock(Storage.class);
        assertThat(StoreVersioning.gcs(missing, "gold"))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
        Storage failing = mock(Storage.class);
        when(failing.get(eq("gold"), any(Storage.BucketGetOption.class)))
                .thenThrow(new StorageException(403, "denied"));
        assertThat(StoreVersioning.gcs(failing, "gold"))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
    }

    /**
     * An access point's ARN is read for its partition, region, account and
     * name; a Multi-Region Access Point's has no region; anything else
     * isn't one.
     */
    @Test
    void readsAnAccessPointsArn()
    {
        assertThat(StoreVersioning.AccessPoint.of(MRAP)).hasValueSatisfying(
                point ->
                {
                    assertThat(point.multiRegion()).isTrue();
                    assertThat(point.account()).isEqualTo("111122223333");
                    assertThat(point.name()).isEqualTo("mfzwi23gnjvgw.mrap");
                    assertThat(point.arn()).isEqualTo(MRAP);
                });
        assertThat(StoreVersioning.AccessPoint.of(
                "arn:aws:s3:us-east-1:111122223333:accesspoint/bronze-ap"))
                .hasValueSatisfying(point ->
                {
                    assertThat(point.multiRegion()).isFalse();
                    assertThat(point.region()).isEqualTo("us-east-1");
                    assertThat(point.name()).isEqualTo("bronze-ap");
                });
        assertThat(StoreVersioning.AccessPoint.of("arn:aws:s3:::bronze"))
                .isEmpty();
        assertThat(StoreVersioning.AccessPoint.of("bronze")).isEmpty();
    }

    /**
     * A bucket mapped to an access point is asked through the buckets
     * behind it, not by its own name: on only if each is, off if any is;
     * no buckets found, a lookup that fails, or a mapping that isn't an
     * access point's ARN, is unknown.
     */
    @Test
    void aBucketBehindAnAccessPointIsAskedThroughItsBuckets()
    {
        S3FileIO mapped = new S3FileIO(() ->
        {
            throw new AssertionError("asked the mapped bucket by its name");
        });
        mapped.initialize(Map.of(StoreVersioning.ACCESS_POINTS + "bronze",
                MRAP));
        StoreVersioning.Place east = new StoreVersioning.Place("bronze-east",
                "us-east-1");
        StoreVersioning.Place west = new StoreVersioning.Place("bronze-west",
                "us-west-2");

        assertThat(StoreVersioning.of(mapped, S3_TABLE, points(
                List.of(east, west), Map.of(east, StoreVersioning.Verdict.ON,
                        west, StoreVersioning.Verdict.ON))))
                .isEqualTo(StoreVersioning.Verdict.ON);
        assertThat(StoreVersioning.of(mapped, S3_TABLE, points(
                List.of(east, west), Map.of(east, StoreVersioning.Verdict.ON,
                        west, StoreVersioning.Verdict.OFF))))
                .isEqualTo(StoreVersioning.Verdict.OFF);
        assertThat(StoreVersioning.of(mapped, S3_TABLE, points(
                List.of(east, west), Map.of(east,
                        StoreVersioning.Verdict.UNKNOWN, west,
                        StoreVersioning.Verdict.ON))))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
        assertThat(StoreVersioning.of(mapped, S3_TABLE, points(List.of(),
                Map.of()))).isEqualTo(StoreVersioning.Verdict.UNKNOWN);
        assertThat(StoreVersioning.of(mapped, S3_TABLE, points(null,
                Map.of()))).isEqualTo(StoreVersioning.Verdict.UNKNOWN);
        assertThat(StoreVersioning.behind("not-an-arn", points(
                List.of(east), Map.of(east, StoreVersioning.Verdict.ON))))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
    }

    /** Any other store, and a location with no bucket, is unknown. */
    @Test
    void otherStoresAreUnknown()
    {
        assertThat(StoreVersioning.of(new InMemoryFileIO(), S3_TABLE))
                .isEqualTo(StoreVersioning.Verdict.UNKNOWN);
        assertThat(StoreVersioning.of(s3(BucketVersioningStatus.ENABLED),
                "/var/data/wh/t")).isEqualTo(StoreVersioning.Verdict.UNKNOWN);
    }

    /**
     * An S3 file IO whose bucket answers with a status.
     *
     * @param status the status; null for a bucket never versioned
     * @return the file IO
     */
    @SuppressWarnings("unchecked")
    private static S3FileIO s3(BucketVersioningStatus status)
    {
        S3Client client = mock(S3Client.class);
        GetBucketVersioningResponse response = GetBucketVersioningResponse
                .builder().status(status).build();
        when(client.getBucketVersioning(any(Consumer.class)))
                .thenReturn(response);
        when(client.getBucketVersioning(
                any(GetBucketVersioningRequest.class))).thenReturn(response);
        return io(client);
    }

    /**
     * An S3 file IO on a client.
     *
     * @param client the client
     * @return the file IO
     */
    private static S3FileIO io(S3Client client)
    {
        S3FileIO io = new S3FileIO(() -> client);
        io.initialize(Map.of());
        return io;
    }

    /**
     * Lookups that find buckets behind any access point, and answer for
     * each.
     *
     * @param places   the buckets found; null for a lookup that fails
     * @param verdicts each bucket's verdict
     * @return the lookups
     */
    private static StoreVersioning.AccessPoints points(
            List<StoreVersioning.Place> places,
            Map<StoreVersioning.Place, StoreVersioning.Verdict> verdicts)
    {
        return new StoreVersioning.AccessPoints()
        {
            @Override
            public List<StoreVersioning.Place> behind(
                    StoreVersioning.AccessPoint point)
            {
                if (places == null)
                {
                    throw SdkClientException.create("unreachable");
                }
                return places;
            }

            @Override
            public StoreVersioning.Verdict versioning(
                    StoreVersioning.Place place)
            {
                return verdicts.get(place);
            }
        };
    }

    /**
     * A GCS client whose bucket has a versioning flag.
     *
     * @param enabled the flag; null if unset
     * @return the client
     */
    private static Storage gcs(Boolean enabled)
    {
        Storage storage = mock(Storage.class);
        Bucket bucket = mock(Bucket.class);
        when(bucket.versioningEnabled()).thenReturn(enabled);
        when(storage.get(eq("gold"), any(Storage.BucketGetOption.class)))
                .thenReturn(bucket);
        return storage;
    }
}
