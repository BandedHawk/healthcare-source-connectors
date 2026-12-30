/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.restrictions.RestrictedRecords;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * What an operator view asks before it shows a record's content
 * (LOCKBOX.md §6.4, LB4): whether a person's restriction holds it back.
 * Every operation that shows a record's content asks, except the person's
 * own request ({@code patients} and the access log, run for them), which a
 * lockbox doesn't limit; {@code OperatorViewsTest} fails if an operation is
 * added that reads PHI and declares neither ({@link Operation#lockbox()}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface LockboxAdmin
{

    /** The permissions that read PHI, or its tier 0 shape. */
    Set<Permission> READS_PHI = EnumSet.of(Permission.DATA_SHAPE,
            Permission.PHI_DEBUG, Permission.PHI_EXPORT,
            Permission.PHI_BREAK_GLASS);

    /**
     * What an operator may see of a record, by the restrictions holding it
     * back and the operator's override grants (LOCKBOX.md §6.6). A stage
     * that holds or reads no register holds nothing back.
     *
     * @param itemId    the record's item
     * @param seq       its number in the item; null for any of the item's
     *                  records, for a view of the whole item
     * @param principal the operator; null to ask after no grant
     * @return the decision
     * @throws Exception if the register can't be read: the view is then
     *                   refused
     */
    default RestrictedRecords.Decision lockbox(UUID itemId, Long seq,
            String principal) throws Exception
    {
        return RestrictedRecords.Decision.OPEN;
    }

    /**
     * Whether a person's restriction holds a record back from operators,
     * whatever grants they hold: for views over many records, which a
     * grant, made for one person's record, doesn't open.
     *
     * @param itemId the record's item
     * @param seq    its number in the item; null for any of the item's
     *               records
     * @return true if it is held back
     * @throws Exception if the register can't be read
     */
    default boolean lockboxed(UUID itemId, Long seq) throws Exception
    {
        return lockbox(itemId, seq, null).held();
    }

    /**
     * Whether a record's source blocked it, by its labels where the stage
     * keeps it (LOCKBOX.md §6.3). No override grant opens such a record to
     * an operator. A stage that stores no records says no.
     *
     * @param itemId the record's item
     * @param seq    its number in the item; null for any of the item's
     *               records
     * @return true if it did
     * @throws Exception if the labels can't be read: the view is then
     *                   refused
     */
    default boolean sourceBlocked(UUID itemId, Long seq) throws Exception
    {
        return false;
    }

    /**
     * Refuses a view of a record its source blocked, or one a person's
     * restriction holds back, before it is read, unless the operator's
     * override grants open the restriction; the refusal is audited, without
     * naming the restriction, and a view a grant opened names the grants.
     *
     * @param context the stage
     * @param audit   the operation's audit record
     * @param itemId  the record's item
     * @param seq     its number in the item; null for the whole item
     * @throws IllegalStateException if it is held back
     * @throws Exception             if the register can't be read: the
     *                               view is then refused
     */
    static void refuseHeld(LockboxAdmin context, AuditRecord audit,
            UUID itemId, Long seq) throws Exception
    {
        if (context.sourceBlocked(itemId, seq))
        {
            audit.add(Attr.OUTCOME, "lockboxed");
            throw new IllegalStateException("The record's source blocked it"
                    + " (LOCKBOX.md §6.3): it isn't shown to the pipeline's"
                    + " operators");
        }
        RestrictedRecords.Decision decision = context.lockbox(itemId, seq,
                audit.operator());
        if (!decision.overrides().isEmpty())
        {
            audit.add(Attr.OVERRIDE_ID, String.join(",",
                    decision.overrides()));
        }
        if (decision.held())
        {
            audit.add(Attr.OUTCOME, "lockboxed");
            throw new IllegalStateException("A person's restriction holds"
                    + " this record back from the pipeline's operators"
                    + " (LOCKBOX.md §6.4): it is read only under an"
                    + " override grant (§6.6)");
        }
    }

    /**
     * The commands that read PHI, by their permission or their kind, and
     * don't say how they stand to the lockbox: each stage's test asks this
     * of all its commands, so that a view added without asking fails it
     * (LOCKBOX.md §6.4).
     *
     * @param commands the commands
     * @return the names of those that don't say; empty if all do
     */
    static List<String> undeclared(
            Collection<? extends AdminCommand<?>> commands)
    {
        List<String> names = new ArrayList<>();
        for (AdminCommand<?> each : commands)
        {
            if (each instanceof Operation<?, ?, ?> operation
                    && (operation.kind() == Operation.Kind.SEALED
                            || READS_PHI.contains(operation.permission()))
                    && operation.lockbox() == Operation.Lockbox.UNDECLARED)
            {
                names.add(operation.name());
            }
        }
        return names;
    }
}
