/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * The clouds' regions and the country each is in, for the data boundary
 * (docs/security/DATA-BOUNDARY.md §6.2, R1): read from
 * {@code cloud-regions.txt} beside this class. A region that isn't there
 * has no known country until an operator declares one.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class CloudRegions
{

    /** The list's file. */
    private static final String FILE = "cloud-regions.txt";

    /** Each region, by name. */
    private static final Map<String, Region> REGIONS = read();

    /** Not instantiated. */
    private CloudRegions()
    {
    }

    /**
     * A region.
     *
     * @param provider the cloud: {@code aws}, {@code gcp} or {@code azure}
     * @param country  the country it is in, ISO 3166-1 alpha-2
     */
    record Region(String provider, String country)
    {
    }

    /**
     * Every region listed.
     *
     * @return each region, by name; can't be changed
     */
    static Map<String, Region> all()
    {
        return REGIONS;
    }

    /**
     * The country a region is in.
     *
     * @param region the region's name, in any case
     * @return its country; empty if the region isn't listed
     */
    static Optional<String> country(String region)
    {
        return Optional.ofNullable(REGIONS.get(
                region.toLowerCase(Locale.ROOT))).map(Region::country);
    }

    /**
     * The region a cloud's own host name carries, such as
     * {@code kms.ca-central-1.amazonaws.com}'s.
     *
     * @param host the host, in lower case
     * @return the region; empty if the host isn't a cloud's, or doesn't
     *         say
     */
    static Optional<String> inHost(String host)
    {
        String provider = host.endsWith(".amazonaws.com")
                || host.endsWith(".amazonaws.com.cn")
                || host.endsWith(".api.aws") ? "aws"
                : host.endsWith(".googleapis.com") ? "gcp"
                : host.endsWith(".cloudapp.azure.com") ? "azure" : null;
        if (provider == null)
        {
            return Optional.empty();
        }
        // From the right: a name the customer chose, such as a bucket's,
        // comes before the region.
        String[] labels = host.split("\\.");
        for (int i = labels.length - 1; i >= 0; i--)
        {
            Region region = REGIONS.get(labels[i]);
            if (region != null && region.provider().equals(provider))
            {
                return Optional.of(labels[i]);
            }
        }
        return Optional.empty();
    }

    /**
     * Reads the list.
     *
     * @return each region, by name
     */
    private static Map<String, Region> read()
    {
        Map<String, Region> regions = new LinkedHashMap<>();
        try (InputStream file = CloudRegions.class.getResourceAsStream(FILE);
                BufferedReader lines = new BufferedReader(
                        new InputStreamReader(file, StandardCharsets.UTF_8)))
        {
            for (String line = lines.readLine(); line != null;
                    line = lines.readLine())
            {
                if (line.isBlank() || line.startsWith("#"))
                {
                    continue;
                }
                String[] parts = line.strip().split("\\s+");
                for (int i = 2; i < parts.length; i++)
                {
                    if (regions.put(parts[i], new Region(parts[0],
                            parts[1])) != null)
                    {
                        throw new IllegalStateException(FILE
                                + " lists " + parts[i] + " twice");
                    }
                }
            }
        }
        catch (IOException unreadable)
        {
            throw new UncheckedIOException(unreadable);
        }
        return Collections.unmodifiableMap(regions);
    }
}
