/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import static com.sdh.healthcare.connector.harness.Harness.LOADER;
import static com.sdh.healthcare.connector.harness.Harness.OPERATOR;
import static com.sdh.healthcare.connector.harness.Harness.REVIEWER;
import static com.sdh.healthcare.connector.harness.Harness.VIEWER;

/**
 * Pipeline accounting (PIPELINE-ACCOUNTING.md §10, HIPAA-OPERATIONS.md
 * §3.5): synthetic documents end to end, then each stage counts the
 * periods they landed in through its control API and keeps its count, and
 * the balance shows landing, split and convert accounting for every item,
 * each stage's sum holding and each stage passing on what the next took
 * in, item by item. A viewer may read the balance but not count.
 *
 * <p>A harness pipeline has no transform stage, so the balance stays open
 * for want of transform's and gold's counts; it must never be unexplained.
 * Periods are one minute long, as a target that closes periods counts
 * them, so other scenarios' items share few of them.
 *
 * <p>Where the target closes periods ({@link Target#closesPeriods}), the
 * landing node must then close each period on its own: its standing
 * {@code CLOSED}, its report signed and kept, with the report's digest
 * (PIPELINE-ACCOUNTING.md §12).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingScenario implements Scenario
{
    /** The periods' length, in minutes, as every stage is asked to count. */
    static final int LENGTH = 1;

    /** How long the landing node may take to close a period. */
    static final Duration CLOSE_WAIT = Duration.ofMinutes(5);

    /** The stages a harness pipeline counts. */
    static final List<String> STAGES = List.of(Target.LANDING, Target.SPLIT,
            Target.CONVERT);

    /** Creates the scenario. */
    public AccountingScenario()
    {
    }

    @Override
    public String name()
    {
        return "accounting";
    }

    @Override
    public String summary()
    {
        return "each stage counts a period, and landing, split and convert"
                + " balance item by item; a period with a failure closes"
                + " with exceptions, is acknowledged and amended";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        Samples samples = harness.samples();
        // Pushed under a producer's batch, which is then closed
        // (PIPELINE-ACCOUNTING.md §14).
        String batch = "harness-" + UUID.randomUUID();
        List<String> items = List.of(
                Steps.push(harness, Samples.single(samples.document(
                        Samples.SYNTHEA, Samples.tag("accounting"))),
                        Map.of("SDH-Batch", batch,
                                "SDH-Document-Count", "1")),
                Steps.push(harness, Samples.batch(
                        samples.document(Samples.MASTER,
                                Samples.tag("accounting")),
                        samples.document(Samples.EPIC,
                                Samples.tag("accounting"))),
                        Map.of("SDH-Batch", batch,
                                "SDH-Document-Count", "2")));
        Map<String, Object> batchClosed = harness.target().pushTo("batches/"
                + batch + "/close", "{\"requests\": 2, \"documents\": 3}"
                        .getBytes(StandardCharsets.UTF_8), Map.of())
                .expect(200).json();
        HarnessFailure.check(Steps.number(batchClosed, "arrived") == 2,
                "The batch closed short of its requests: " + batchClosed);
        harness.note("batch", batch);
        for (String itemId : items)
        {
            Steps.complete(harness, Target.CONVERT, itemId);
        }
        Map<String, List<String>> periods = new TreeMap<>();
        for (String itemId : items)
        {
            periods.computeIfAbsent(period(itemId), key -> new ArrayList<>())
                    .add(itemId);
        }

        HarnessFailure.check(harness.stage(Target.CONVERT).action(VIEWER,
                "POST", "/accounting/counts", Steps.body("harness accounting",
                        "length", String.valueOf(LENGTH))).status() == 403,
                "A viewer could count a period");
        // Gold's delivery (PIPELINE-ACCOUNTING.md §15) is the loader's, at
        // the transform stage only, which harness pipelines don't have.
        String gold = "/accounting/periods/" + periods.keySet().iterator()
                .next() + "/gold?length=" + LENGTH;
        HarnessFailure.check(harness.stage(Target.CONVERT).get(VIEWER, gold)
                .status() == 403, "A viewer could list gold's records");
        HarnessFailure.check(harness.stage(Target.CONVERT).get(LOADER, gold)
                .status() == 400, "Gold was listed at a stage without it");
        List<String> states = new ArrayList<>();
        for (Map.Entry<String, List<String>> period : periods.entrySet())
        {
            for (String stage : STAGES)
            {
                count(harness, stage, period.getKey(), period.getValue());
            }
            states.add(period.getKey() + " "
                    + balance(harness, period.getKey(), period.getValue()));
            report(harness, period.getKey());
        }
        harness.note("accounted", states);
        if (harness.target().closesPeriods())
        {
            List<String> closed = new ArrayList<>();
            for (String period : periods.keySet())
            {
                closed.add(period + " " + closed(harness, period, "CLOSED"));
                // Read over the stages the period was closed across
                // (sdh.accounting.stages), its report agrees with its close.
                Map<String, Object> report = harness.stage(Target.CONVERT)
                        .get(VIEWER, "/accounting/periods/" + period)
                        .expect(200).json();
                HarnessFailure.check("BALANCED".equals(report.get("state")),
                        "Period " + period + " closed but reads "
                                + report.get("state") + ": " + report);
            }
            harness.note("closed", closed);
            Map.Entry<String, List<String>> first = periods.entrySet()
                    .iterator().next();
            drill(harness, first.getKey(), first.getValue().get(0));
            exceptions(harness);
        }
    }

    /**
     * A drill (PIPELINE-ACCOUNTING.md §16): an item of a closed period is
     * left out of split's recount, and the drill catches it lost between
     * landing and split; a viewer can't run one; and the bucket it falls
     * in, listed at landing, names the item.
     *
     * @param harness the harness
     * @param period  a closed period
     * @param item    an item of it
     * @throws Exception if a step fails
     */
    private static void drill(Harness harness, String period, String item)
            throws Exception
    {
        String path = "/accounting/periods/" + period + "/drill";
        Map<String, Object> body = Steps.body("harness drill", "itemId",
                item, "ticket", "DRILL-1", "length", String.valueOf(LENGTH));
        HarnessFailure.check(harness.stage(Target.SPLIT).action(VIEWER,
                "POST", path, body).status() == 403,
                "A viewer could run a drill");
        Map<String, Object> drill = harness.stage(Target.SPLIT).action(
                OPERATOR, "POST", path, body).expect(200).json();
        HarnessFailure.check("CAUGHT".equals(drill.get("outcome")),
                "The drill missed the item left out: " + drill);
        long bucket = -1;
        for (Map<String, Object> left : maps(drill.get("left")))
        {
            if ("in".equals(left.get("side")))
            {
                bucket = Steps.number(left, "bucket");
            }
        }
        Map<String, Object> listed = harness.stage(Target.LANDING).get(
                VIEWER, "/accounting/periods/" + period + "/buckets/"
                        + bucket + "?length=" + LENGTH).expect(200).json();
        HarnessFailure.check(maps(listed.get("found")).stream().anyMatch(
                found -> item.equals(found.get("element"))),
                "The drill's bucket didn't name the item at landing");
        harness.note("drill", period + " " + item + " CAUGHT, bucket "
                + bucket);
    }

    /**
     * A period closed with exceptions (PIPELINE-ACCOUNTING.md §13): a
     * document that can't be converted fails at convert, and its period
     * closes with exceptions; a viewer can't acknowledge it, a reviewer
     * does, once, under a ticket, and the landing node signs it; then the
     * failure is declined, and the period is amended to closed.
     *
     * @param harness the harness
     * @throws Exception if a step fails
     */
    private static void exceptions(Harness harness) throws Exception
    {
        Samples samples = harness.samples();
        String item = Steps.push(harness, Samples.single(
                Samples.unconvertible(samples.document(Samples.ALICE,
                        Samples.tag("accounting-exception")))));
        Map<String, Object> failure = failed(harness, item);
        String period = period(item);
        closed(harness, period, "CLOSED WITH EXCEPTIONS");
        String path = "/accounting/periods/" + period + "/acknowledge";
        HarnessFailure.check(harness.stage(Target.LANDING).action(VIEWER,
                "POST", path, Steps.body("harness acknowledge", "ticket",
                        "ACC-1")).status() == 403,
                "A viewer could acknowledge a period");
        harness.stage(Target.LANDING).action(REVIEWER, "POST", path,
                Steps.body("harness acknowledge: reviewed", "ticket",
                        "ACC-1")).expect(200);
        HarnessFailure.check(harness.stage(Target.LANDING).action(REVIEWER,
                "POST", path, Steps.body("harness acknowledge again",
                        "ticket", "ACC-2")).status() == 400,
                "A period was acknowledged twice");
        harness.stage(Target.CONVERT).action(OPERATOR, "POST", "/failures/"
                + item + "/" + Steps.number(failure, "seq") + "/decline",
                Steps.body("harness decline: the producer resends",
                        "category", "producer")).expect(200);
        Map<String, Object> report = amended(harness, period);
        harness.note("amended", period + " " + report.get("amendments")
                + " amendment(s), acknowledged under "
                + report.get("ticket"));
    }

    /**
     * Waits for an item's failure at convert.
     *
     * @param harness the harness
     * @param item    the item
     * @return the failure, as listed
     * @throws Exception if none comes in time
     */
    private static Map<String, Object> failed(Harness harness, String item)
            throws Exception
    {
        Instant until = Instant.now().plus(CLOSE_WAIT);
        while (true)
        {
            try
            {
                return FailuresScenario.open(harness, Target.CONVERT, item);
            }
            catch (HarnessFailure | IllegalStateException none)
            {
                HarnessFailure.check(Instant.now().isBefore(until),
                        "Item " + item + " didn't fail at convert within "
                                + CLOSE_WAIT);
                Thread.sleep(2_000);
            }
        }
    }

    /**
     * Waits for a period closed with exceptions, acknowledged, to be
     * amended to closed, its acknowledgement signed.
     *
     * @param harness the harness
     * @param period  the period
     * @return its report
     * @throws Exception if it isn't in time
     */
    private static Map<String, Object> amended(Harness harness,
            String period) throws Exception
    {
        Instant until = Instant.now().plus(CLOSE_WAIT);
        while (true)
        {
            Map<String, Object> report = harness.stage(Target.SPLIT).get(
                    VIEWER, "/accounting/periods/" + period).expect(200)
                    .json();
            if ("CLOSED".equals(report.get("standing"))
                    && Steps.number(report, "amendments") >= 1
                    && String.valueOf(report.get("acknowledgementSha256"))
                            .matches("[0-9a-f]{64}"))
            {
                // Its principal as authenticated: a JWT's subject, or a
                // client certificate's name.
                HarnessFailure.check("ACC-1".equals(report.get("ticket"))
                        && String.valueOf(report.get("acknowledgedBy"))
                                .contains(REVIEWER.name()),
                        "Period " + period + " acknowledged other than"
                                + " asked: " + report);
                return report;
            }
            HarnessFailure.check(Instant.now().isBefore(until),
                    "Period " + period + " not amended to closed within "
                            + CLOSE_WAIT + ": " + report);
            Thread.sleep(5_000);
        }
    }

    /**
     * Waits for the landing node to close a period on its own, and checks
     * its standing and its report's digest and place.
     *
     * @param harness the harness
     * @param period   the period, by its start
     * @param expected the standing it must close with
     * @return its standing
     * @throws Exception if the report can't be read
     */
    private static String closed(Harness harness, String period,
            String expected) throws Exception
    {
        Instant until = Instant.now().plus(CLOSE_WAIT);
        while (true)
        {
            Map<String, Object> report = harness.stage(Target.SPLIT).get(
                    VIEWER, "/accounting/periods/" + period).expect(200)
                    .json();
            String standing = String.valueOf(report.get("standing"));
            if (standing.startsWith("CLOSED"))
            {
                HarnessFailure.check(standing.equals(expected),
                        "Period " + period + " closed " + standing
                                + ", not " + expected + ": " + report);
                HarnessFailure.check(String.valueOf(report.get(
                        "reportSha256")).matches("[0-9a-f]{64}")
                        && String.valueOf(report.get("reportLocation"))
                                .endsWith(".jws"),
                        "Period " + period + " closed without its signed"
                                + " report: " + report);
                return standing;
            }
            HarnessFailure.check(Instant.now().isBefore(until),
                    "Period " + period + " not closed within " + CLOSE_WAIT
                            + ": " + report);
            Thread.sleep(5_000);
        }
    }

    /**
     * Reads the period's report, and the periods listed, as a viewer at
     * another stage than balanced it: the period is listed with the
     * verdict its report gives, and each stage counted has its roots.
     *
     * @param harness the harness
     * @param period  the period, by its start
     * @throws Exception if a read fails or doesn't agree
     */
    private static void report(Harness harness, String period)
            throws Exception
    {
        Map<String, Object> report = harness.stage(Target.CONVERT).get(
                VIEWER, "/accounting/periods/" + period).expect(200)
                .json();
        List<Map<String, Object>> roots = maps(report.get("roots"));
        for (String stage : STAGES)
        {
            HarnessFailure.check(roots.stream().anyMatch(each ->
                    stage.equals(each.get("stage"))
                            && String.valueOf(each.get("in"))
                                    .matches("[0-9a-f]{64}")),
                    "No Merkle roots for " + stage + " in " + period + ": "
                            + report);
        }
        Map<String, Object> listed = harness.stage(Target.LANDING).get(
                VIEWER, "/accounting/periods?limit=366").expect(200).json();
        HarnessFailure.check(maps(listed.get("periods")).stream()
                .anyMatch(each -> period.equals(each.get("period"))
                        && report.get("state").equals(each.get("state"))),
                "Period " + period + " not listed as its report gives it: "
                        + listed);
    }

    /**
     * Counts a stage's point of a period, and checks the count it kept.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param period  the period, by its start
     * @param items   the scenario's items in it
     * @throws Exception if the count fails or doesn't hold
     */
    private static void count(Harness harness, String stage, String period,
            List<String> items) throws Exception
    {
        Map<String, Object> answer = harness.stage(stage).action(OPERATOR,
                "POST", "/accounting/counts", Steps.body("harness accounting",
                        "period", period, "length", String.valueOf(LENGTH)))
                .expect(200).json();
        List<Map<String, Object>> counts = maps(answer.get("counts"));
        // Landing counts the producer's point beside its own (§14).
        List<String> expected = Target.LANDING.equals(stage)
                ? List.of(stage, "producer") : List.of(stage);
        HarnessFailure.check(counts.stream().map(each -> each.get("stage"))
                .toList().equals(expected),
                stage + " counted other than its own points: " + answer);
        Map<String, Object> count = counts.getFirst();
        if (counts.size() > 1)
        {
            Map<String, Object> producer = counts.get(1);
            HarnessFailure.check(Boolean.TRUE.equals(producer.get("sumHolds"))
                    && Steps.number(producer, "passed") >= items.size(),
                    "The producer's point doesn't show the batch in "
                            + period + ": " + producer);
        }
        HarnessFailure.check(Steps.number(count, "mismatched") == 0,
                stage + " found documents other than declared in " + period
                        + ": " + count);
        HarnessFailure.check(Boolean.TRUE.equals(count.get("sumHolds")),
                stage + "'s own sum doesn't hold for " + period + ": "
                        + count);
        HarnessFailure.check(Steps.number(count, "items") >= items.size(),
                stage + " counted fewer items than landed in " + period
                        + ": " + count);
        for (String itemId : items)
        {
            HarnessFailure.check(!String.valueOf(count.get(
                    "unbalancedItems")).contains(itemId), stage + ": item "
                            + itemId + " unbalanced");
        }
    }

    /**
     * Balances a period, and checks nothing is unexplained.
     *
     * @param harness the harness
     * @param period  the period, by its start
     * @param items   the scenario's items in it
     * @return the period's verdict
     * @throws Exception if the balance fails or doesn't hold
     */
    private static String balance(Harness harness, String period,
            List<String> items) throws Exception
    {
        Map<String, Object> verdict = harness.stage(Target.SPLIT).get(VIEWER,
                "/accounting?period=" + URLEncoder.encode(period,
                        StandardCharsets.UTF_8) + "&length=" + LENGTH)
                .expect(200).json();
        String state = String.valueOf(verdict.get("state"));
        HarnessFailure.check(!"UNEXPLAINED".equals(state),
                "Period " + period + " unexplained: " + verdict);
        List<Map<String, Object>> links = maps(verdict.get("links"));
        for (int index = 0; index + 1 < STAGES.size(); index++)
        {
            String from = STAGES.get(index);
            String to = STAGES.get(index + 1);
            Map<String, Object> link = links.stream()
                    .filter(each -> from.equals(each.get("from"))
                            && to.equals(each.get("to")))
                    .findFirst().orElse(null);
            HarnessFailure.check(link != null, "No balance of " + from
                    + " against " + to + " for " + period + ": " + verdict);
            HarnessFailure.check(String.valueOf(link.get("differingBuckets"))
                    .equals("[]") && Steps.number(link, "passedOn")
                            >= items.size(), from + " passed on other than "
                                    + to + " took in, in " + period + ": "
                                    + link);
        }
        return state;
    }

    /**
     * The period of the given length an item landed in, named by its
     * start: from the time in its UUIDv7 ID, as the stages read it.
     *
     * @param itemId the item
     * @return the period's start
     */
    static String period(String itemId)
    {
        long landed = UUID.fromString(itemId).getMostSignificantBits() >>> 16;
        long length = Duration.ofMinutes(LENGTH).toMillis();
        return Instant.ofEpochMilli(landed - Math.floorMod(landed, length))
                .toString();
    }

    /**
     * A JSON list of objects.
     *
     * @param value the list
     * @return its objects
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> maps(Object value)
    {
        List<Map<String, Object>> found = new ArrayList<>();
        if (value instanceof List<?> list)
        {
            for (Object each : list)
            {
                if (each instanceof Map<?, ?> map)
                {
                    found.add((Map<String, Object>) map);
                }
            }
        }
        return found;
    }
}
