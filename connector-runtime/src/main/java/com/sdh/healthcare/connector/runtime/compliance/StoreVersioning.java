/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.FileIO;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

/**
 * Whether the object store under a table keeps versions (design §18.8),
 * asked of the store itself: S3's {@code GetBucketVersioning} (the
 * {@code s3:GetBucketVersioning} right) and GCS's bucket metadata. Azure's
 * versioning is a setting of the storage account, which the data plane
 * can't read, so it is {@link Verdict#UNKNOWN}, as is any other store.
 * Nothing about the store's answer or failure is kept but the verdict.
 *
 * <p>A bucket the table's FileIO reaches through an S3 access point
 * ({@code s3.access-points.<bucket>}, HIPAA-OPERATIONS.md §7.3) is asked
 * through the buckets behind it, since neither a Multi-Region Access Point
 * nor an access point accepts {@code GetBucketVersioning}: each bucket the
 * access point routes to, active or passive, found through S3 Control
 * ({@link AccessPoints}), must keep versions for the verdict to be on.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class StoreVersioning
{

    /** What the store said. */
    public enum Verdict
    {
        /** Versioning is on. */
        ON,
        /** Versioning is off, or suspended. */
        OFF,
        /** The store couldn't be asked, or didn't say. */
        UNKNOWN
    }

    /** The FileIO property that maps a bucket to an access point. */
    static final String ACCESS_POINTS = "s3.access-points.";

    /**
     * An S3 access point's ARN: a Multi-Region Access Point's has no
     * region ({@code arn:aws:s3::<account>:accesspoint/<alias>}).
     */
    private static final Pattern ACCESS_POINT_ARN = Pattern.compile(
            "arn:(aws[a-z-]*):s3:([a-z0-9-]*):([0-9]{12}):accesspoint/"
            + "([A-Za-z0-9.-]+)");

    /**
     * An S3 access point, by its ARN's parts.
     *
     * @param arn       the whole ARN
     * @param partition its partition, such as {@code aws}
     * @param region    its region; empty for a Multi-Region Access Point
     * @param account   the account that owns it
     * @param name      its name, or a Multi-Region Access Point's alias
     */
    public record AccessPoint(String arn, String partition, String region,
            String account, String name)
    {

        /**
         * An access point's ARN, read.
         *
         * @param arn the ARN, as the FileIO's mapping gives it
         * @return the access point; empty if it isn't an access point's
         *         ARN
         */
        static Optional<AccessPoint> of(String arn)
        {
            Matcher parts = ACCESS_POINT_ARN.matcher(arn.strip());
            return parts.matches() ? Optional.of(new AccessPoint(
                    arn.strip(), parts.group(1), parts.group(2),
                    parts.group(3), parts.group(4))) : Optional.empty();
        }

        /**
         * Whether it is a Multi-Region Access Point.
         *
         * @return true if its ARN has no region
         */
        public boolean multiRegion()
        {
            return region.isEmpty();
        }
    }

    /**
     * A bucket in its region.
     *
     * @param bucket the bucket
     * @param region its region
     */
    public record Place(String bucket, String region)
    {
    }

    /** Finds the buckets behind an access point, and asks each. */
    public interface AccessPoints
    {

        /**
         * The buckets an access point routes to.
         *
         * @param point the access point
         * @return the buckets, each in its region; empty if none were
         *         found
         * @throws SdkException if S3 Control can't be asked
         */
        List<Place> behind(AccessPoint point);

        /**
         * Whether a bucket keeps versions, asked in its own region.
         *
         * @param place the bucket
         * @return the verdict
         */
        Verdict versioning(Place place);
    }

    /** Not instantiated. */
    private StoreVersioning()
    {
    }

    /**
     * Asks the store under a location whether it keeps versions.
     *
     * @param io       the table's file IO
     * @param location the table's location
     * @return the verdict
     */
    public static Verdict of(FileIO io, String location)
    {
        return of(io, location, AwsAccessPoints.INSTANCE);
    }

    /**
     * Asks the store under a location whether it keeps versions, finding
     * the buckets behind an access point with the given lookups.
     *
     * @param io       the table's file IO
     * @param location the table's location
     * @param points   finds the buckets behind an access point
     * @return the verdict
     */
    static Verdict of(FileIO io, String location, AccessPoints points)
    {
        Optional<String> bucket = bucket(location);
        if (bucket.isEmpty())
        {
            return Verdict.UNKNOWN;
        }
        if (io instanceof S3FileIO s3)
        {
            String mapped = s3.properties().get(ACCESS_POINTS + bucket.get());
            if (mapped != null && !mapped.isBlank())
            {
                return behind(mapped, points);
            }
            return s3(s3, location, bucket.get());
        }
        if (io instanceof GCSFileIO gcs)
        {
            return gcs(gcs.client(location), bucket.get());
        }
        return Verdict.UNKNOWN;
    }

    /**
     * The bucket, or container, a location is in: its URI's authority.
     *
     * @param location a table's location, such as
     *                 {@code s3://bucket/warehouse/ns/table}
     * @return the bucket; empty if the location has none
     */
    static Optional<String> bucket(String location)
    {
        try
        {
            URI uri = URI.create(location);
            return Optional.ofNullable(uri.getAuthority())
                    .filter(authority -> !authority.isBlank());
        }
        catch (IllegalArgumentException | NullPointerException unreadable)
        {
            return Optional.empty();
        }
    }

    /**
     * The verdict for the buckets behind an access point: on only if every
     * one is, off if any one is, else unknown.
     *
     * @param arn    the access point's ARN
     * @param points finds and asks the buckets
     * @return the verdict
     */
    static Verdict behind(String arn, AccessPoints points)
    {
        Optional<AccessPoint> point = AccessPoint.of(arn);
        if (point.isEmpty())
        {
            return Verdict.UNKNOWN;
        }
        List<Place> places;
        try
        {
            places = points.behind(point.get());
        }
        catch (SdkException failed)
        {
            return Verdict.UNKNOWN;
        }
        if (places.isEmpty())
        {
            return Verdict.UNKNOWN;
        }
        Verdict verdict = Verdict.ON;
        for (Place place : places)
        {
            Verdict each = points.versioning(place);
            if (each == Verdict.OFF)
            {
                return Verdict.OFF;
            }
            if (each == Verdict.UNKNOWN)
            {
                verdict = Verdict.UNKNOWN;
            }
        }
        return verdict;
    }

    /**
     * A bucket's versioning status as a verdict.
     *
     * @param status the status; null for a bucket never versioned
     * @return the verdict
     */
    static Verdict verdict(BucketVersioningStatus status)
    {
        return status == BucketVersioningStatus.ENABLED ? Verdict.ON
                : status == null || status == BucketVersioningStatus.SUSPENDED
                        ? Verdict.OFF : Verdict.UNKNOWN;
    }

    /**
     * S3's answer.
     *
     * @param io       the S3 file IO
     * @param location the table's location, for the client it uses
     * @param bucket   the bucket
     * @return the verdict
     */
    private static Verdict s3(S3FileIO io, String location, String bucket)
    {
        try
        {
            return verdict(io.client(location)
                    .getBucketVersioning(request -> request.bucket(bucket))
                    .status());
        }
        catch (SdkException failed)
        {
            return Verdict.UNKNOWN;
        }
    }

    /**
     * GCS's answer.
     *
     * @param storage the GCS client
     * @param bucket  the bucket
     * @return the verdict
     */
    static Verdict gcs(Storage storage, String bucket)
    {
        try
        {
            Bucket found = storage.get(bucket, Storage.BucketGetOption
                    .fields(Storage.BucketField.VERSIONING));
            if (found == null)
            {
                return Verdict.UNKNOWN;
            }
            return Boolean.TRUE.equals(found.versioningEnabled()) ? Verdict.ON
                    : Verdict.OFF;
        }
        catch (StorageException failed)
        {
            return Verdict.UNKNOWN;
        }
    }
}
