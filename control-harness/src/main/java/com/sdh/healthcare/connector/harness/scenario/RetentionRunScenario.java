/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.AUDITOR;
import static com.sdh.healthcare.connector.harness.Harness.DATA;

import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/**
 * A retention run deleting rows (RETENTION.md §2.1): an item completed at
 * the convert stage, its silver rows copied into a day before the period
 * ({@link com.sdh.healthcare.connector.harness.AgedRows}), since nothing
 * a run writes is old enough otherwise; the period set to its shortest;
 * then the stage's own maintenance must delete that day whole, keep
 * today's rows, and audit the run. The period in force is set back after.
 * Where the target can't reach the stages' tables, it says so and passes.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RetentionRunScenario implements Scenario
{

    /** How long a retention run may take to come round and finish. */
    static final Duration RUN = Duration.ofMinutes(4);

    /** Creates the scenario. */
    public RetentionRunScenario()
    {
    }

    @Override
    public String name()
    {
        return "retention";
    }

    @Override
    public String summary()
    {
        return "a retention run deletes a day before the period, and keeps"
                + " today's";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        Target target = harness.target();
        if (!target.agesRows())
        {
            Harness.say("No retention run awaited: " + target.name()
                    + " can't reach the stages' tables to age rows");
            return;
        }
        String convert = Target.CONVERT;
        Instant start = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String itemId = Steps.push(harness, Samples.single(harness.samples()
                .document(Samples.MASTER, Samples.tag("retention"))));
        Steps.complete(harness, convert, itemId);

        Map<LocalDate, Integer> written = target.rowDays(itemId);
        HarnessFailure.check(written.size() == 1,
                "The item's silver rows aren't of one day: " + written);
        LocalDate today = written.keySet().iterator().next();
        int rows = written.get(today);

        Reply retention = harness.stage(convert).get(DATA, "/retention")
                .expect(200);
        long keep = Math.max(1, Steps.number(retention.json(),
                "minimumDays"));
        // Two days before the oldest day the period keeps.
        Duration back = Duration.ofDays(keep + 2);
        int aged = target.ageRows(itemId, back);
        HarnessFailure.check(aged == rows, "Aged " + aged + " of the item's "
                + rows + " rows");
        LocalDate old = today.minusDays(keep + 2);
        Map<LocalDate, Integer> before = target.rowDays(itemId);
        HarnessFailure.check(Integer.valueOf(rows).equals(before.get(old))
                && Integer.valueOf(rows).equals(before.get(today)),
                "The aged rows aren't in their day: " + before);
        Harness.say("Copied the item's " + rows + " silver rows to " + old
                + "; retention set to " + keep + " day(s)");

        try
        {
            harness.stage(convert).action(DATA, "PUT", "/retention",
                    Steps.body("harness retention run", "days", keep))
                    .expect(200);
            Harness.await("the convert stage's retention deletes " + old,
                    RUN, () ->
                    {
                        Map<LocalDate, Integer> now = target.rowDays(itemId);
                        HarnessFailure.check(!now.containsKey(old),
                                "Still there: " + now);
                        HarnessFailure.check(Integer.valueOf(rows).equals(
                                now.get(today)), "Today's rows changed: "
                                        + now);
                        return true;
                    });
        }
        finally
        {
            harness.stage(convert).action(DATA, "PUT", "/retention",
                    Boolean.TRUE.equals(retention.json().get("forever"))
                            ? Steps.body("harness retention back",
                                    "forever", true)
                            : Steps.body("harness retention back", "days",
                                    Steps.number(retention.json(), "days")))
                    .expect(200);
        }
        Harness.await("the retention run audited", Steps.ITEM, () ->
        {
            String events = harness.stage(convert).get(AUDITOR,
                    "/audit/events?from=" + start.minusSeconds(5))
                    .expect(200).body();
            HarnessFailure.check(events.lines().anyMatch(line -> line
                    .contains("\"sdh.audit.maintenance.retention\"")
                    && line.contains(".records\"")),
                    "No retention run of silver records audited");
            return true;
        });
    }
}
