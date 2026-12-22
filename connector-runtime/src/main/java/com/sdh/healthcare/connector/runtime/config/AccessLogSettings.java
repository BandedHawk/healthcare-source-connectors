/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.config;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.AccessCategories;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

/**
 * The settings of the access log's subject register (ACCESS-LOG.md §5,
 * §8), read alike by the split and transform stages. The register is on
 * when {@code sdh.compliance.jurisdictions} names a jurisdiction that asks
 * for an access log naming the patient.
 *
 * @param jurisdictions   the jurisdictions the pipeline answers to
 *                        ({@code sdh.compliance.jurisdictions}); empty
 *                        for none
 * @param kek             the register's KEK
 *                        ({@code sdh.crypto.keys.access-subjects-kek});
 *                        null if not set
 * @param subjectColumns  the CSV columns holding a patient's identifiers
 *                        ({@code sdh.stage.subject-columns}); empty for
 *                        none
 * @param subjectCategory the type given to CSV rows
 *                        ({@code sdh.stage.subject-category}); null for
 *                        the default
 * @param categories      entries over the default categories
 *                        ({@code sdh.access-log.categories}, each
 *                        {@code type=category}); empty for none
 * @param retention       how long the register's rows are kept
 *                        ({@code sdh.access-log.retention}); null to keep
 *                        them until removed by hand
 * @param purgeRemoves    whether an item purge removes the item's register
 *                        rows ({@code sdh.access-log.purge: remove}) rather
 *                        than keeping them, the default (ACCESS-LOG.md §7)
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record AccessLogSettings(Set<String> jurisdictions, String kek,
        List<String> subjectColumns, String subjectCategory,
        List<String> categories, Duration retention, boolean purgeRemoves)
{

    /** The purge setting. */
    public static final String PURGE = "sdh.access-log.purge";

    /** The jurisdictions setting. */
    public static final String JURISDICTIONS = "sdh.compliance.jurisdictions";

    /** Ontario's PHIPA, s. 10.1. */
    public static final String ONTARIO_PHIPA = "ontario-phipa";

    /** The European Health Data Space, Art. 9 and Annex II. */
    public static final String EU_EHDS = "eu-ehds";

    /** The access log off: no jurisdiction asks for it. */
    public static final AccessLogSettings OFF = new AccessLogSettings(
            Set.of(), null, List.of(), null, List.of(), null, false);

    /**
     * HIPAA's agreed restrictions, § 164.522, and 42 CFR Part 2: the
     * lockbox's bases for a US buyer (LOCKBOX.md §6.8). No access log.
     */
    public static final String HIPAA = "hipaa";

    /** The GDPR's Art. 18 and 21 (LOCKBOX.md §6.8). No access log. */
    public static final String EU_GDPR = "eu-gdpr";

    /** The jurisdictions known. */
    public static final Set<String> KNOWN = Set.of(ONTARIO_PHIPA, EU_EHDS,
            HIPAA, EU_GDPR);

    /** The jurisdictions that ask for the access log (ACCESS-LOG.md §8). */
    public static final Set<String> ACCESS_LOG = Set.of(ONTARIO_PHIPA,
            EU_EHDS);

    /**
     * Keeps the lists unchangeable.
     *
     * @param jurisdictions   as in the record, above
     * @param kek             as in the record, above
     * @param subjectColumns  as in the record, above
     * @param subjectCategory as in the record, above
     * @param categories      as in the record, above
     * @param retention       as in the record, above
     * @param purgeRemoves    as in the record, above
     */
    public AccessLogSettings
    {
        jurisdictions = Set.copyOf(jurisdictions);
        subjectColumns = List.copyOf(subjectColumns);
        categories = List.copyOf(categories);
    }

    /**
     * Reads the settings.
     *
     * @param environment the application's settings
     * @return them
     * @throws IllegalArgumentException if a jurisdiction isn't known, the
     *                                  register is on without its KEK, the
     *                                  retention isn't positive, or the
     *                                  purge setting is neither {@code keep}
     *                                  nor {@code remove}, or is
     *                                  {@code remove} under
     *                                  {@code ontario-phipa}
     */
    public static AccessLogSettings from(Environment environment)
    {
        Binder binder = Binder.get(environment);
        Set<String> jurisdictions = new LinkedHashSet<>();
        for (String each : binder.bind(JURISDICTIONS,
                Bindable.listOf(String.class)).orElse(List.of()))
        {
            String name = each.strip();
            if (name.isEmpty())
            {
                continue;
            }
            if (!KNOWN.contains(name))
            {
                throw new IllegalArgumentException(JURISDICTIONS
                        + " names an unknown jurisdiction, " + name
                        + "; known: " + KNOWN);
            }
            jurisdictions.add(name);
        }
        String kek = environment.getProperty(
                "sdh.crypto.keys.access-subjects-kek");
        Duration retention = binder.bind("sdh.access-log.retention",
                Duration.class).orElse(null);
        if (retention != null && (retention.isNegative()
                || retention.isZero()))
        {
            throw new IllegalArgumentException(
                    "sdh.access-log.retention must be positive");
        }
        AccessLogSettings settings = new AccessLogSettings(jurisdictions,
                kek == null || kek.isBlank() ? null : kek.strip(),
                binder.bind("sdh.stage.subject-columns",
                        Bindable.listOf(String.class)).orElse(List.of()),
                environment.getProperty("sdh.stage.subject-category"),
                binder.bind("sdh.access-log.categories",
                        Bindable.listOf(String.class)).orElse(List.of()),
                retention, removes(environment.getProperty(PURGE)));
        if (settings.purgeRemoves()
                && settings.jurisdictions().contains(ONTARIO_PHIPA))
        {
            throw new IllegalArgumentException(PURGE + "=remove can't be"
                    + " used under " + ONTARIO_PHIPA + ": the log must"
                    + " still say whose data was handled, purge included"
                    + " (ACCESS-LOG.md §7)");
        }
        if (settings.enabled() && settings.kek() == null)
        {
            throw new IllegalArgumentException("The access log ("
                    + JURISDICTIONS + ") needs"
                    + " sdh.crypto.keys.access-subjects-kek");
        }
        return settings;
    }

    /**
     * Reads the purge setting.
     *
     * @param value {@code keep}, {@code remove}, or null for the default
     * @return true for {@code remove}
     * @throws IllegalArgumentException if it is neither
     */
    static boolean removes(String value)
    {
        String wanted = value == null ? "keep"
                : value.strip().toLowerCase(Locale.ROOT);
        if (wanted.isEmpty() || wanted.equals("keep"))
        {
            return false;
        }
        if (wanted.equals("remove"))
        {
            return true;
        }
        throw new IllegalArgumentException(PURGE
                + " must be keep or remove");
    }

    /**
     * Whether the register is written: a jurisdiction asking for an
     * access log naming the patient is named ({@link #ACCESS_LOG}).
     *
     * @return true if it is
     */
    public boolean enabled()
    {
        return jurisdictions.stream().anyMatch(ACCESS_LOG::contains);
    }

    /**
     * How long the register's rows are kept, for the stage's table
     * maintenance.
     *
     * @return the retention; empty to keep them
     */
    public Optional<Duration> keptFor()
    {
        return Optional.ofNullable(retention);
    }

    /**
     * Opens a stage's register and its writer, if the register is on.
     *
     * @param catalog   the catalog the register is kept in
     * @param namespace its namespace: the stage's tables'
     * @param stage     {@link AccessSubjects#SPLIT} or
     *                  {@link AccessSubjects#TRANSFORM}
     * @param keys      wraps each batch's data key
     * @param ids       the pipeline's ID key, for the identifiers' keys
     * @param split     the split settings, for reading CSV rows
     * @return the writer; empty if the register is off
     * @throws IllegalArgumentException if a subject column is invalid
     */
    public Optional<AccessSubjects> register(Catalog catalog,
            String namespace, String stage, KeyProvider keys, RecordIds ids,
            SplitConfig split)
    {
        if (!enabled())
        {
            return Optional.empty();
        }
        Table table = IngestTables.accessSubjects(catalog, namespace,
                AccessSubjects.name(stage));
        SubjectReader reader = new SubjectReader(ids, split, subjectColumns,
                subjectCategory);
        String register = kek;
        return Optional.of(new AccessSubjects(table, keys, () -> register,
                reader, AccessCategories.of(categories), stage, namespace));
    }
}
