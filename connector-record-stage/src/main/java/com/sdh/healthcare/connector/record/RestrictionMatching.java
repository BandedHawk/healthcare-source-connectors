/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.sdh.healthcare.connector.core.restrictions.RecordCoverage;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Matches the records the transform stage stores to the restrictions in
 * force for their patients (LOCKBOX.md §6.3, "New records"): in the pass
 * that reads each record's patients for the patient index, before the
 * batch is committed, so a record is never readable before its
 * restrictions are written. A restriction made while the batch is in
 * flight is found by its second pass over the patient index
 * ({@link RestrictionPasses}).
 * <p>
 * If the register can't be read, the batch fails and is tried again:
 * nothing is stored unmatched.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionMatching
{

    /** The register. */
    private final RestrictionRegister register;

    /** Resolves a scope against a record. */
    private final RecordCoverage coverage;

    /**
     * Matches against a register.
     *
     * @param register the register
     * @param coverage resolves a scope against a record
     */
    public RestrictionMatching(RestrictionRegister register,
            RecordCoverage coverage)
    {
        this.register = register;
        this.coverage = coverage;
    }

    /**
     * What a version covers of a record, before the record has its ID.
     *
     * @param id        the restriction's name
     * @param version   the version
     * @param resources what of the record it covers, as the register keeps
     *                  it
     */
    public record Pending(String id, int version, String resources)
    {
    }

    /**
     * The register.
     *
     * @return it
     */
    public RestrictionRegister register()
    {
        return register;
    }

    /**
     * What the versions in force for a record's patients cover of it.
     *
     * @param keys     its patients' keys, as the patient index keys them
     * @param record   the record, as stored
     * @param identity the identity digest of the document it was made
     *                 from; null if none
     * @return what each version covers; empty if none covers any of it
     * @throws IllegalStateException if the register can't be read
     */
    public List<Pending> atTransform(Set<String> keys, byte[] record,
            String identity)
    {
        List<Pending> found = new ArrayList<>();
        if (keys.isEmpty())
        {
            return found;
        }
        List<String> digests = identity == null ? List.of()
                : List.of(identity);
        List<RestrictionRegister.Covering> coverings;
        try
        {
            coverings = register.covering(keys);
        }
        catch (IllegalStateException unavailable)
        {
            Telemetry.get().restrictionsUnavailable("transform");
            throw unavailable;
        }
        for (RestrictionRegister.Covering covering : coverings)
        {
            RecordCoverage.Coverage covered = coverage.of(covering.scope(),
                    record, digests);
            if (!covered.none())
            {
                found.add(new Pending(covering.id(), covering.version(),
                        covered.resources()));
            }
        }
        return found;
    }

    /**
     * The register's rows for a record, once it has its ID.
     *
     * @param pending    what each version covers of it
     * @param recordId   its ID
     * @param itemId     its item
     * @param seq        its number in the item
     * @param generation its item's generation
     * @param foundBy    {@link RestrictionRegister#BY_INDEX} or
     *                   {@link RestrictionRegister#AT_TRANSFORM}
     * @param into       added to
     */
    public static void found(List<Pending> pending, String recordId,
            UUID itemId, long seq, int generation, String foundBy,
            List<RestrictionRegister.Found> into)
    {
        for (Pending each : pending)
        {
            into.add(new RestrictionRegister.Found(each.id(), each.version(),
                    recordId, itemId, seq, generation, each.resources(),
                    foundBy));
        }
    }

    /**
     * Writes a batch's rows, before its records are committed.
     *
     * @param found the rows
     * @throws IllegalStateException if the register can't be written
     */
    public void record(List<RestrictionRegister.Found> found)
    {
        try
        {
            register.record(found);
        }
        catch (IllegalStateException unavailable)
        {
            Telemetry.get().restrictionsUnavailable("transform");
            throw unavailable;
        }
    }
}
