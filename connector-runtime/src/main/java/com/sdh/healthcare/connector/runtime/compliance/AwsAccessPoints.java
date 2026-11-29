/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import java.util.ArrayList;
import java.util.List;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3control.S3ControlClient;
import software.amazon.awssdk.services.s3control.model.GetAccessPointResponse;
import software.amazon.awssdk.services.s3control.model.MultiRegionAccessPointRoute;

/**
 * The buckets behind S3 access points, found through S3 Control with the
 * default credentials (a pod's workload identity): a Multi-Region Access
 * Point's routes ({@code s3:GetMultiRegionAccessPointRoutes}), asked of
 * each of the five Regions that answer for them in turn, so one Region's
 * loss doesn't stop the check; an access point's bucket
 * ({@code s3:GetAccessPoint}), asked in its own Region. Each bucket is
 * then asked for its versioning in its own Region
 * ({@code s3:GetBucketVersioning}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class AwsAccessPoints implements StoreVersioning.AccessPoints
{

    /** The lookups, with the default credentials. */
    static final AwsAccessPoints INSTANCE = new AwsAccessPoints();

    /**
     * The Regions that answer for a Multi-Region Access Point's routes,
     * in the order asked.
     */
    static final List<Region> ROUTE_REGIONS = List.of(Region.US_WEST_2,
            Region.US_EAST_1, Region.EU_WEST_1, Region.AP_SOUTHEAST_2,
            Region.AP_NORTHEAST_1);

    /** Made once. */
    private AwsAccessPoints()
    {
    }

    @Override
    public List<StoreVersioning.Place> behind(
            StoreVersioning.AccessPoint point)
    {
        if (!point.multiRegion())
        {
            try (S3ControlClient control = control(Region.of(
                    point.region())))
            {
                GetAccessPointResponse found = control.getAccessPoint(
                        request -> request.accountId(point.account())
                                .name(point.name()));
                return found.bucket() == null ? List.of()
                        : List.of(new StoreVersioning.Place(found.bucket(),
                                point.region()));
            }
        }
        SdkException last = null;
        for (Region region : ROUTE_REGIONS)
        {
            try (S3ControlClient control = control(region))
            {
                List<StoreVersioning.Place> places = new ArrayList<>();
                for (MultiRegionAccessPointRoute route : control
                        .getMultiRegionAccessPointRoutes(request -> request
                                .accountId(point.account())
                                .mrap(point.arn())).routes())
                {
                    if (route.bucket() == null || route.region() == null)
                    {
                        return List.of();
                    }
                    places.add(new StoreVersioning.Place(route.bucket(),
                            route.region()));
                }
                return places;
            }
            catch (SdkException failed)
            {
                last = failed;
            }
        }
        throw last;
    }

    @Override
    public StoreVersioning.Verdict versioning(StoreVersioning.Place place)
    {
        try (S3Client s3 = S3Client.builder()
                .region(Region.of(place.region()))
                .httpClientBuilder(ApacheHttpClient.builder()).build())
        {
            return StoreVersioning.verdict(s3.getBucketVersioning(
                    request -> request.bucket(place.bucket())).status());
        }
        catch (SdkException failed)
        {
            return StoreVersioning.Verdict.UNKNOWN;
        }
    }

    /**
     * An S3 Control client in a Region.
     *
     * @param region the Region
     * @return the client, to close
     */
    private static S3ControlClient control(Region region)
    {
        return S3ControlClient.builder().region(region)
                .httpClientBuilder(ApacheHttpClient.builder()).build();
    }
}
