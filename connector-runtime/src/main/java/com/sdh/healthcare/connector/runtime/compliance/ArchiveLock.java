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
import java.time.Duration;
import java.util.Optional;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.FileIO;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.DefaultRetention;
import software.amazon.awssdk.services.s3.model.ObjectLockConfiguration;
import software.amazon.awssdk.services.s3.model.ObjectLockEnabled;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Asks an audit archive's store whether it keeps what is written
 * unchangeable (design §12.3, revision (jc)), as {@link StoreVersioning}
 * asks about versions: S3 and S3-compatible stores by the bucket's Object
 * Lock configuration, which must have a default retention, since the
 * archive sets none on each object (the
 * {@code s3:GetBucketObjectLockConfiguration} right); GCS by the
 * bucket's retention policy, which must be locked
 * ({@code storage.buckets.get}). Azure's immutability policy is the
 * container's, which the file IO can't read, so its verdict is unknown.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ArchiveLock
{

    /** S3's error for a bucket without Object Lock. */
    private static final String NOT_CONFIGURED =
            "ObjectLockConfigurationNotFoundError";

    /** Not instantiated. */
    private ArchiveLock()
    {
    }

    /**
     * Asks the store under an archive's location whether it locks what is
     * written.
     *
     * @param io       the archive's file IO
     * @param location the archive's location
     * @return the verdict
     */
    public static StoreVersioning.Verdict of(FileIO io, String location)
    {
        Optional<String> bucket = StoreVersioning.bucket(location);
        if (bucket.isEmpty())
        {
            return StoreVersioning.Verdict.UNKNOWN;
        }
        if (io instanceof S3FileIO s3)
        {
            try
            {
                return verdict(s3.client(location)
                        .getObjectLockConfiguration(request -> request
                                .bucket(bucket.get()))
                        .objectLockConfiguration());
            }
            catch (S3Exception refused)
            {
                return NOT_CONFIGURED.equals(refused.awsErrorDetails() == null
                        ? null : refused.awsErrorDetails().errorCode())
                                ? StoreVersioning.Verdict.OFF
                                : StoreVersioning.Verdict.UNKNOWN;
            }
            catch (SdkException failed)
            {
                return StoreVersioning.Verdict.UNKNOWN;
            }
        }
        if (io instanceof GCSFileIO gcs)
        {
            return gcs(gcs.client(location), bucket.get());
        }
        return StoreVersioning.Verdict.UNKNOWN;
    }

    /**
     * How long the store under an archive's location keeps what is
     * written, at the least: S3's default retention (a year counted as 365
     * days), GCS's locked retention period.
     *
     * @param io       the archive's file IO
     * @param location the archive's location
     * @return the period; empty if the store doesn't lock, has no default,
     *         or won't say
     */
    public static Optional<Duration> period(FileIO io, String location)
    {
        Optional<String> bucket = StoreVersioning.bucket(location);
        if (bucket.isEmpty())
        {
            return Optional.empty();
        }
        try
        {
            if (io instanceof S3FileIO s3)
            {
                return period(s3.client(location).getObjectLockConfiguration(
                        request -> request.bucket(bucket.get()))
                        .objectLockConfiguration());
            }
            if (io instanceof GCSFileIO gcs)
            {
                Bucket found = gcs.client(location).get(bucket.get(),
                        Storage.BucketGetOption.fields(
                                Storage.BucketField.RETENTION_POLICY));
                return found != null && Boolean.TRUE.equals(
                        found.retentionPolicyIsLocked())
                                ? Optional.ofNullable(
                                        found.getRetentionPeriodDuration())
                                : Optional.empty();
            }
        }
        catch (SdkException | StorageException failed)
        {
            return Optional.empty();
        }
        return Optional.empty();
    }

    /**
     * An S3 bucket's Object Lock configuration's default retention.
     *
     * @param configuration the configuration; null if none
     * @return the period; empty if the bucket doesn't lock by default
     */
    static Optional<Duration> period(ObjectLockConfiguration configuration)
    {
        if (verdict(configuration) != StoreVersioning.Verdict.ON)
        {
            return Optional.empty();
        }
        DefaultRetention retention = configuration.rule().defaultRetention();
        if (retention.days() != null)
        {
            return Optional.of(Duration.ofDays(retention.days()));
        }
        if (retention.years() != null)
        {
            return Optional.of(Duration.ofDays(365L * retention.years()));
        }
        return Optional.empty();
    }

    /**
     * An S3 bucket's Object Lock configuration as a verdict: on only with
     * a default retention, in either mode.
     *
     * @param configuration the configuration; null if none
     * @return the verdict
     */
    static StoreVersioning.Verdict verdict(
            ObjectLockConfiguration configuration)
    {
        if (configuration == null || configuration.objectLockEnabled()
                != ObjectLockEnabled.ENABLED)
        {
            return StoreVersioning.Verdict.OFF;
        }
        return configuration.rule() != null
                && configuration.rule().defaultRetention() != null
                        ? StoreVersioning.Verdict.ON
                        : StoreVersioning.Verdict.OFF;
    }

    /**
     * GCS's answer: a retention policy, locked.
     *
     * @param storage the GCS client
     * @param bucket  the bucket
     * @return the verdict
     */
    static StoreVersioning.Verdict gcs(Storage storage, String bucket)
    {
        try
        {
            Bucket found = storage.get(bucket, Storage.BucketGetOption
                    .fields(Storage.BucketField.RETENTION_POLICY));
            if (found == null)
            {
                return StoreVersioning.Verdict.UNKNOWN;
            }
            return found.getRetentionPeriodDuration() != null
                    && Boolean.TRUE.equals(found.retentionPolicyIsLocked())
                            ? StoreVersioning.Verdict.ON
                            : StoreVersioning.Verdict.OFF;
        }
        catch (StorageException failed)
        {
            return StoreVersioning.Verdict.UNKNOWN;
        }
    }
}
