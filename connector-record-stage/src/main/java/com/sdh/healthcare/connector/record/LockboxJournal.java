/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.sdh.healthcare.connector.core.restrictions.RestrictionJournal;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.admin.RestoreCommands;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * The lockbox in the store's control log (LOCKBOX.md §6.11): every
 * version of a restriction the register takes and every state of an
 * override grant is kept there too, beside the transform stage's tables,
 * where a restore of the database doesn't reach. A restore's repair puts
 * back what the restored database lacks: the restrictions received and
 * withdrawn since, and the grants ended or reviewed since. A grant made
 * since isn't made again.
 * <p>
 * Each change is kept as soon as it is made, and the restriction duty
 * keeps any that weren't (a store out of reach, a pod stopped between the
 * two): the register marks each one kept, so none is missed and none kept
 * twice. The first run after an upgrade keeps every version the register
 * already holds.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LockboxJournal
{

    /** The most changes kept in one go. */
    static final int BATCH = 200;

    /** The register. */
    private final RestrictionRegister register;

    /** The override grants. */
    private final RestrictionOverrides overrides;

    /** The store's control log. */
    private final ControlLog log;

    /**
     * Creates the journal.
     *
     * @param register  the register
     * @param overrides the override grants
     * @param log       the store's control log
     */
    public LockboxJournal(RestrictionRegister register,
            RestrictionOverrides overrides, ControlLog log)
    {
        this.register = Objects.requireNonNull(register, "register");
        this.overrides = Objects.requireNonNull(overrides, "overrides");
        this.log = Objects.requireNonNull(log, "log");
    }

    /**
     * Keeps in the log every change not yet kept.
     *
     * @return how many were kept
     * @throws IllegalStateException if the register can't be read
     * @throws java.io.UncheckedIOException if the store can't be written:
     *                               what was kept stays marked
     */
    public int keep()
    {
        int kept = 0;
        List<RestrictionRegister.Kept> versions;
        do
        {
            versions = register.unjournaled(BATCH);
            for (RestrictionRegister.Kept version : versions)
            {
                log.keep(ControlLog.Kind.RESTRICTION, RestrictionJournal.id(
                        version.id(), version.version(), version.kekRef()),
                        version.receivedBy(),
                        RestrictionJournal.fields(version));
                register.journaled(version.id(), version.version());
                kept++;
            }
        }
        while (versions.size() == BATCH);
        List<RestrictionOverrides.Override> grants;
        do
        {
            grants = overrides.unjournaled(BATCH);
            for (RestrictionOverrides.Override grant : grants)
            {
                log.keep(ControlLog.Kind.OVERRIDE, RestrictionJournal.id(
                        grant), by(grant), RestrictionJournal.fields(grant));
                overrides.journaled(grant.id(),
                        RestrictionOverrides.journalState(grant));
                kept++;
            }
        }
        while (grants.size() == BATCH);
        return kept;
    }

    /**
     * What a restore finds of the lockbox's changes in the log, and with a
     * repair puts back: each version the register doesn't hold, in order,
     * and of each grant its furthest state.
     *
     * @param entries the log's lockbox changes
     * @param repair  whether to put them back
     * @return what became of each; and, through {@link Replay#toPass},
     *         the restrictions put back resolving, whose first pass the
     *         caller runs
     * @throws IllegalStateException if the register can't be read or
     *                               written
     */
    public Replay replay(List<ControlLog.Entry> entries, boolean repair)
    {
        List<RestoreCommands.Change> changes = new ArrayList<>();
        // A version moved to another KEK has an entry under each
        // (KEYS.md §5): one of them is chosen below.
        Map<String, List<Kept>> copies = new LinkedHashMap<>();
        Map<UUID, Granted> grants = new LinkedHashMap<>();
        for (ControlLog.Entry entry : entries)
        {
            if (entry.kind() == ControlLog.Kind.RESTRICTION)
            {
                Kept kept = new Kept(entry, RestrictionJournal.kept(
                        entry.fields()));
                copies.computeIfAbsent(kept.version().id() + "\n"
                        + kept.version().version(),
                        key -> new ArrayList<>()).add(kept);
            }
            else if (entry.kind() == ControlLog.Kind.OVERRIDE)
            {
                Granted granted = new Granted(entry,
                        RestrictionJournal.grant(entry.fields()));
                grants.merge(granted.grant().id(), granted,
                        (one, other) -> RestrictionJournal.rank(
                                other.grant()) > RestrictionJournal.rank(
                                        one.grant()) ? other : one);
            }
        }
        List<Kept> versions = new ArrayList<>(chosen(copies.values()));
        versions.sort(Comparator.comparing((Kept each) -> each.version().id())
                .thenComparingInt(each -> each.version().version()));
        List<String> toPass = new ArrayList<>();
        for (Kept each : versions)
        {
            Optional<RestrictionRegister.Restored> held = register.holds(
                    each.version());
            String state;
            if (held.isPresent())
            {
                state = held.get().wire();
            }
            else if (repair)
            {
                state = register.restore(each.version()).wire();
                if (!each.version().withdrawn())
                {
                    toPass.remove(each.version().id());
                    toPass.add(each.version().id());
                }
                else
                {
                    toPass.remove(each.version().id());
                }
            }
            else
            {
                state = "to-replay";
            }
            changes.add(change(each.entry(), state));
        }
        for (Granted granted : grants.values())
        {
            changes.add(change(granted.entry(), overrides.restore(
                    granted.grant(), repair)));
        }
        return new Replay(changes, toPass);
    }

    /**
     * The copy of each version to put back: the one under the KEK the
     * register seals under now, or else the newest. The newest alone isn't
     * enough: a register moved to another KEK and back has its newest
     * copies under the one left, which may be gone.
     *
     * @param copies each version's copies in the log
     * @return one copy of each version
     */
    private List<Kept> chosen(Collection<List<Kept>> copies)
    {
        String current = copies.stream().anyMatch(each -> each.size() > 1)
                ? register.currentKek() : null;
        Comparator<Kept> best = Comparator.comparing((Kept each) ->
                each.version().kekRef().equals(current))
                .thenComparing(each -> each.entry().at());
        return copies.stream().map(each -> Collections.max(each, best))
                .toList();
    }

    /**
     * What a restore found of the lockbox's changes.
     *
     * @param changes what became of each
     * @param toPass  the restrictions put back resolving, by name, whose
     *                first pass is still to run
     */
    public record Replay(List<RestoreCommands.Change> changes,
            List<String> toPass)
    {

        /**
         * Copies.
         */
        public Replay
        {
            changes = List.copyOf(changes);
            toPass = List.copyOf(toPass);
        }
    }

    /**
     * A version and the log's entry for it.
     *
     * @param entry   the entry
     * @param version the version
     */
    private record Kept(ControlLog.Entry entry,
            RestrictionRegister.Kept version)
    {
    }

    /**
     * A grant's state and the log's entry for it.
     *
     * @param entry the entry
     * @param grant the grant as it was
     */
    private record Granted(ControlLog.Entry entry,
            RestrictionOverrides.Override grant)
    {
    }

    /**
     * What became of an entry.
     *
     * @param entry the entry
     * @param state what became of it
     * @return the change, as a restore reports it
     */
    private static RestoreCommands.Change change(ControlLog.Entry entry,
            String state)
    {
        return new RestoreCommands.Change(entry.id(), entry.kind().wire(),
                entry.at(), state);
    }

    /**
     * Who made a grant's state.
     *
     * @param grant the grant
     * @return the reviewer, the one who ended it, the approver, or who
     *         asked for it
     */
    private static String by(RestrictionOverrides.Override grant)
    {
        if (grant.reviewedBy() != null)
        {
            return grant.reviewedBy();
        }
        if (grant.endedBy() != null)
        {
            return grant.endedBy();
        }
        return grant.decidedBy() != null ? grant.decidedBy()
                : grant.requestedBy();
    }
}
