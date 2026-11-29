/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.DATA;
import static com.sdh.healthcare.connector.harness.Harness.DATA_2;
import static com.sdh.healthcare.connector.harness.Harness.OPERATOR;

import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Retention and erasure (CONTROL-API.md): retention set within its
 * bounds and refused outside them; an item purged at every stage it
 * passed, each with a ticket and a second person; then the pipeline
 * paused, drained and erased stage by stage, each answering a signed
 * certificate, leaving nothing in the store, and its workers refusing to
 * start. Runs last: nothing runs on an erased pipeline.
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
