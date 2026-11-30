/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.DATA;
import static com.sdh.healthcare.connector.harness.Harness.DATA_2;
import static com.sdh.healthcare.connector.harness.Harness.EXPORTER;
import static com.sdh.healthcare.connector.harness.Harness.OPERATOR;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import com.sdh.healthcare.connector.harness.Unsealer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Retention and erasure (CONTROL-API.md): retention set within its
 * bounds and refused outside them; an item purged at every stage it
 * passed, each with a ticket and a second person; then the pipeline
 * paused, drained and erased stage by stage, each answering a signed
 * certificate, leaving nothing in the store, and its workers refusing to
 * start. Where the target can destroy its own keys, the cryptographic
 * erase is rehearsed after (RETENTION.md §4, §5): the database backed up
 * before the erasure, an item read then, the KEKs the certificates name
 * destroyed, then the database restored, and no stage starts.
 * Runs last: nothing runs on an erased pipeline.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RetentionScenario implements Scenario
{

    /** How long a purge or an erasure may take. */
    static final Duration RUN = Duration.ofMinutes(6);

    /** Creates the scenario. */
    public RetentionScenario()
    {
    }

    @Override
    public String name()
    {
        return "erasure";
    }

    @Override
    public String summary()
    {
        return "retention within bounds, an item purged, the pipeline"
                + " erased";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        String convert = Target.CONVERT;
        Reply retention = harness.stage(convert).get(DATA, "/retention")
                .expect(200);
        long minimum = Steps.number(retention.json(), "minimumDays");
        long maximum = Steps.number(retention.json(), "maximumDays");
        harness.stage(convert).action(DATA, "PUT", "/retention", Steps.body(
                "harness retention", "days", minimum + 1)).expect(200);
        Reply below = harness.stage(convert).action(DATA, "PUT",
                "/retention", Steps.body("below the floor", "days",
                        Math.max(0, minimum - 1)));
        HarnessFailure.check(below.status() == 400,
                "Retention below its floor: " + below);
        if (maximum > 0)
        {
            // The reference settings bound it, as the profile requires.
            Reply above = harness.stage(convert).action(DATA, "PUT",
                    "/retention", Steps.body("above the maximum", "days",
                            maximum + 1));
            HarnessFailure.check(above.status() == 400,
                    "Retention above its maximum: " + above);
            Reply forever = harness.stage(convert).action(DATA, "PUT",
                    "/retention", Steps.body("forever, bounded",
                            "forever", true));
            HarnessFailure.check(forever.status() == 400,
                    "Retention forever under a maximum: " + forever);
        }
        // Back to what was in force.
        harness.stage(convert).action(DATA, "PUT", "/retention",
                Boolean.TRUE.equals(retention.json().get("forever"))
                        ? Steps.body("harness retention back", "forever",
                                true)
                        : Steps.body("harness retention back", "days",
                                Steps.number(retention.json(), "days")))
                .expect(200);

        String itemId = Steps.push(harness, Samples.single(harness.samples()
                .document(Samples.MASTER, Samples.tag("purge"))));
        Steps.complete(harness, convert, itemId);
        // Asked at the landing node: the pipeline's purge, which every
        // stage after it takes up and carries out. Where they don't, it is
        // asked at each stage too.
        boolean pipeline = harness.target().pipelinePurges();
        for (String stage : pipeline ? List.of(Target.LANDING)
                : List.of(Target.CONVERT, Target.SPLIT, Target.LANDING))
        {
            String id = Steps.fourEyes(harness, stage, DATA, DATA_2,
                    "/items/" + itemId + "/purge", Steps.body(
                            "harness purge", "ticket", "PRIV-1"));
            Reply purged = harness.stage(stage).follow(DATA, id, RUN);
            HarnessFailure.check("done".equals(purged.field("state")),
                    stage + ": the purge didn't finish: " + purged);
        }
        for (String stage : List.of(Target.LANDING, Target.SPLIT,
                Target.CONVERT))
        {
            Harness.await(stage + " carries out the pipeline's purge",
                    Steps.ITEM, () ->
                    {
                        Map<String, Object> purge = purge(harness, stage,
                                itemId);
                        HarnessFailure.check(purge != null
                                && "done".equals(purge.get("state")),
                                stage + ": the purge isn't done: " + purge);
                        HarnessFailure.check(!pipeline
                                || (stage.equals(Target.LANDING)
                                ? Boolean.TRUE.equals(purge.get("pipeline"))
                                : purge.get("origin") != null),
                                stage + ": not the pipeline's purge: "
                                        + purge);
                        return true;
                    });
        }

        // An item read before the cryptographic erase, so that its stages
        // refusing to start afterwards isn't for want of anything stored.
        Target target = harness.target();
        boolean rehearse = target.restores() && target.destroysKeys();
        String kept = null;
        String tag = Samples.tag("crypto-erase");
        if (rehearse)
        {
            kept = Steps.push(harness, Samples.single(harness.samples()
                    .document(Samples.SYNTHEA, tag)));
            Steps.complete(harness, convert, kept);
            harness.sealingKey(Target.SPLIT, EXPORTER);
            HarnessFailure.check(readable(harness, kept, tag),
                    "The item can't be read before the erasure");
        }

        for (String stage : harness.stages())
        {
            Steps.pause(harness, stage, true);
        }
        for (String stage : List.of(Target.SPLIT, Target.CONVERT))
        {
            Reply drain = harness.stage(stage).action(OPERATOR, "POST",
                    "/drain", Steps.body("harness: before erasure"))
                    .expect(202);
            HarnessFailure.check("done".equals(harness.stage(stage).follow(
                    OPERATOR, drain.field("id"), RUN).field("state")),
                    stage + ": not drained");
        }
        // A backup from before the erasure, as a customer's would be.
        String backup = rehearse ? target.backUpDatabase() : null;
        Set<String> named = new TreeSet<>();
        for (String stage : harness.stages())
        {
            // So that the store's being empty afterwards shows something.
            HarnessFailure.check(!harness.target().stored(stage).isEmpty(),
                    stage + ": nothing stored to erase");
        }
        for (String stage : harness.stages())
        {
            String id = Steps.fourEyes(harness, stage, DATA, DATA_2,
                    "/erase", Steps.body("harness: end of contract",
                            "ticket", "END-1"));
            Reply erased = harness.stage(stage).follow(DATA, id, RUN);
            HarnessFailure.check("done".equals(erased.field("state")),
                    stage + ": the erasure didn't finish: " + erased);
            HarnessFailure.check(erased.body().contains("\"certificate\""),
                    stage + ": no erasure certificate");
            List<String> left = harness.target().stored(stage);
            HarnessFailure.check(left.isEmpty(), stage + ": " + left.size()
                    + " objects left in the store");
            HarnessFailure.check(!harness.target().restartWorkers(stage),
                    stage + ": its workers started after erasure");
            collectKeks(erased.json(), named);
        }
        if (rehearse)
        {
            cryptographicErase(harness, backup, named);
        }
        else
        {
            Harness.say("No cryptographic erase rehearsed: "
                    + target.name() + " leaves its keys to its custodians,"
                    + " or doesn't restore");
        }
    }

    /**
     * Rehearses the cryptographic erase (RETENTION.md §4, §5): the KEKs the
     * certificates name destroyed, as the custodians would; then the
     * database restored from the backup taken before the erasure, which
     * points the catalogs at the erased tables again. No stage can use its
     * KEK, so none of its control APIs starts, each saying so, and none of
     * its workers: nothing the backup or the store's versions hold can be
     * read through the product.
     *
     * @param harness the harness
     * @param backup  the backup from before the erasure
     * @param named   the KEKs the erasure certificates name
     * @throws Exception if a step fails, or a stage starts
     */
    static void cryptographicErase(Harness harness, String backup,
            Set<String> named) throws Exception
    {
        Target target = harness.target();
        for (String stage : List.of(Target.LANDING, Target.CONVERT))
        {
            HarnessFailure.check(named.contains(target.kek(stage)),
                    "The certificates don't name " + stage + "'s KEK "
                            + target.kek(stage) + ": " + named);
        }
        Harness.say("Destroying the KEKs the certificates name: " + named);
        target.destroyKeys(named);
        for (String stage : List.of(Target.LANDING, Target.SPLIT,
                Target.CONVERT))
        {
            target.stopWorkers(stage);
        }
        List<String> started = target.restoreDatabaseKeysGone(backup);
        HarnessFailure.check(started.isEmpty(), "After the restore, these"
                + " control APIs started, or stopped for another reason than"
                + " their KEK: " + started);
        // The journal went back with the database.
        harness.forgetCalls();
        // The convert stage's first: on the sandbox its pod may go on one
        // worker only, which the others' pods could fill first.
        for (String stage : List.of(Target.CONVERT, Target.SPLIT,
                Target.LANDING))
        {
            HarnessFailure.check(!target.restartWorkers(stage),
                    stage + ": its workers started without their KEKs");
        }
    }

    /**
     * Whether an item can be read: restored at the split stage, sealed to
     * the exporter, and opened, its content the item's.
     *
     * @param harness the harness
     * @param itemId  the item
     * @param tag     what its content holds
     * @return true if it was read
     * @throws Exception if the stage can't be asked
     */
    static boolean readable(Harness harness, String itemId, String tag)
            throws Exception
    {
        Reply sealed = harness.stage(Target.SPLIT).post(EXPORTER,
                "/items/" + itemId + "/restore", Steps.body("harness: can"
                        + " the item be read", "sealTo",
                        EXPORTER.fingerprint()));
        String plain = opened(sealed);
        return plain != null && plain.contains(tag);
    }

    /**
     * Opens a sealed answer.
     *
     * @param sealed the answer
     * @return its plaintext; null if it isn't a whole sealed result
     */
    static String opened(Reply sealed)
    {
        if (sealed.status() != 200)
        {
            return null;
        }
        try
        {
            return new String(Unsealer.unseal(sealed.body(),
                    EXPORTER.sealing().getPrivate()), UTF_8);
        }
        catch (HarnessFailure cutOff)
        {
            return null;
        }
    }

    /**
     * Adds the KEKs an erasure's answer names, as its {@code keks} and
     * {@code retiredKeks}, at any depth.
     *
     * @param answer the answer, or part of one
     * @param named  the KEKs found
     */
    static void collectKeks(Object answer, Set<String> named)
    {
        if (answer instanceof Map<?, ?> map)
        {
            for (Map.Entry<?, ?> entry : map.entrySet())
            {
                if (("keks".equals(entry.getKey())
                        || "retiredKeks".equals(entry.getKey()))
                        && entry.getValue() instanceof List<?> keks)
                {
                    keks.forEach(kek -> named.add(String.valueOf(kek)));
                }
                else
                {
                    collectKeks(entry.getValue(), named);
                }
            }
        }
        else if (answer instanceof List<?> list)
        {
            list.forEach(each -> collectKeks(each, named));
        }
    }

    /**
     * An item's purge, as a stage lists it.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @return the purge; null if the stage lists none of it
     * @throws Exception if the stage can't be asked
     */
    private static Map<String, Object> purge(Harness harness, String stage,
            String itemId) throws Exception
    {
        Object purges = harness.stage(stage).get(DATA, "/purges")
                .expect(200).json().get("purges");
        if (!(purges instanceof List<?> listed))
        {
            return null;
        }
        for (Object each : listed)
        {
            if (each instanceof Map<?, ?> purge
                    && itemId.equals(purge.get("itemId")))
            {
                @SuppressWarnings("unchecked")
                Map<String, Object> found = (Map<String, Object>) purge;
                return found;
            }
        }
        return null;
    }
}
