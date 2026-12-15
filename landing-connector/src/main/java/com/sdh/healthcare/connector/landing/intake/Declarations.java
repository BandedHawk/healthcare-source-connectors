/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.intake;

import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.accounting.Manifest;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.landing.LandedItem;
import com.sdh.healthcare.connector.core.landing.LandingLedger;
import com.sdh.healthcare.connector.core.landing.SourceRef;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What producers declare at one intake, for the producer's point, A
 * (docs/PIPELINE-ACCOUNTING.md §5, §14): the landing node's side of
 * {@link AccountingDeclared}. It reads manifests beside files and objects,
 * and matches each file landed to the manifest that named it, whichever
 * came first; it keeps the batches pushed requests, queue messages and
 * table snapshots arrive under.
 *
 * <p>Accounting never holds up landing: a declaration that can't be kept
 * is tried again with the next, and only its count is late. Not
 * thread-safe: an intake's writer calls it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class Declarations
{
    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(Declarations.class);

    /** The store. */
    private final AccountingDeclared store;

    /** The intake. */
    private final String intake;

    /** The time. */
    private final Clock clock;

    /** The files declared and not yet landed; null until read. */
    private Set<String> expected;

    /** The files landed whose match couldn't be kept yet. */
    private final List<AccountingDeclared.Arrival> unmatched =
            new ArrayList<>();

    /** The manifests read, by their sighting, so each is read once. */
    private final Set<Object> read = new HashSet<>();

    /**
     * Keeps an intake's declarations.
     *
     * @param store  the store, in the pipeline's shared control schema
     * @param intake the intake
     * @param clock  the time
     */
    public Declarations(AccountingDeclared store, String intake, Clock clock)
    {
        this.store = Objects.requireNonNull(store, "store");
        this.intake = Objects.requireNonNull(intake, "intake");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * The store.
     *
     * @return it
     */
    public AccountingDeclared store()
    {
        return store;
    }

    /**
     * Whether a manifest has been read already.
     *
     * @param sighting the manifest's sighting
     * @return true if it has
     */
    boolean wasRead(SourceRef sighting)
    {
        return read.contains(sighting.key());
    }

    /**
     * Reads a manifest and keeps what it declares, matching the files it
     * names that landed already. A manifest that isn't valid is audited,
     * with why but none of its content, and declares nothing.
     *
     * @param source    the intake's source
     * @param item      the manifest
     * @param sighting  its sighting
     * @param ids       hashes references with the ID key
     * @param ledger    the ledger, for files landed before it
     * @return true if it was kept or refused, and is finished with; false
     *         if it can't be kept now, to be tried again
     * @throws IOException if it can't be read from the source
     */
    boolean manifest(IntakeSource source, ListedItem item,
            SourceRef sighting, RecordIds ids, LandingLedger ledger)
            throws IOException
    {
        byte[] content;
        try (InputStream in = source.open(item, 0))
        {
            content = in.readNBytes(Manifest.MAX_BYTES + 1);
        }
        Manifest manifest;
        try
        {
            manifest = Manifest.parse(content);
        }
        catch (IllegalArgumentException invalid)
        {
            read.add(sighting.key());
            Telemetry.get().auditWarn("accounting.manifest_refused",
                    Fields.of(Attr.INTAKE, intake)
                            .with(Attr.REASON, invalid.getMessage())
                            .with(SourceRef.fields(sighting)));
            return true;
        }
        Map<String, AccountingDeclared.Unit> units = new LinkedHashMap<>();
        for (Manifest.File file : manifest.files())
        {
            String unit = SourceRef.of(ids, intake,
                    Manifest.reference(item.ref(), file.name()), -1, "")
                    .hash();
            units.put(unit, new AccountingDeclared.Unit(unit, file.size(),
                    file.sha256(), file.documents()));
        }
        try
        {
            store.declare(intake, manifest.batchId(), clock.instant(),
                    List.copyOf(units.values()));
            List<AccountingDeclared.Arrival> landed = new ArrayList<>();
            for (Map.Entry<String, LandingLedger.Entry> entry
                    : ledger.firstOf(intake, units.keySet()).entrySet())
            {
                landed.add(new AccountingDeclared.Arrival(entry.getKey(),
                        entry.getValue().itemId(), entry.getValue().size(),
                        entry.getValue().sha256()));
            }
            store.match(intake, landed);
            if (expected != null)
            {
                expected.addAll(units.keySet());
                landed.forEach(each -> expected.remove(each.unit()));
            }
        }
        catch (IllegalStateException failure)
        {
            LOG.warn("accounting.manifest_unkept intake={} error={}", intake,
                    failure.getMessage());
            return false;
        }
        read.add(sighting.key());
        Telemetry.get().audit("accounting.manifest_read",
                Fields.of(Attr.INTAKE, intake)
                        .with(Attr.COUNT, (long) units.size())
                        .with(SourceRef.fields(sighting)));
        return true;
    }

    /**
     * Matches files landed to the manifests that named them, if any did.
     *
     * @param items the items landed
     */
    void landed(List<LandedItem> items)
    {
        try
        {
            if (expected == null)
            {
                expected = store.unarrived(intake);
            }
            for (LandedItem item : items)
            {
                if (item.source() != null
                        && expected.remove(item.source().hash()))
                {
                    unmatched.add(new AccountingDeclared.Arrival(
                            item.source().hash(), item.itemId(), item.size(),
                            item.sha256()));
                }
            }
            if (!unmatched.isEmpty())
            {
                store.match(intake, List.copyOf(unmatched));
                unmatched.clear();
            }
        }
        catch (IllegalStateException failure)
        {
            LOG.warn("accounting.match_unkept intake={} waiting={} error={}",
                    intake, unmatched.size(), failure.getMessage());
        }
    }

    /**
     * Keeps an item that arrived under a producer's batch: a pushed
     * request, or a queue's or table's part of a batch.
     *
     * @param batch     the batch
     * @param form      how it is declared
     * @param itemId    the item
     * @param units     the batch's units, if its producer said here; null
     *                  if not
     * @param arrived   for a queue or table, the units the item holds
     * @param documents the item's documents, if its producer said; null
     *                  if not
     * @return true if it was kept; false if the store couldn't be reached,
     *         when the item counts as undeclared until it can be
     */
    public boolean arrived(String batch, AccountingDeclared.Form form,
            UUID itemId, Long units, long arrived, Long documents)
    {
        try
        {
            store.arrived(intake, batch, form, itemId, clock.instant(),
                    units, arrived, documents);
            return true;
        }
        catch (IllegalStateException failure)
        {
            LOG.warn("accounting.batch_unkept intake={} error={}", intake,
                    failure.getMessage());
            return false;
        }
    }
}
