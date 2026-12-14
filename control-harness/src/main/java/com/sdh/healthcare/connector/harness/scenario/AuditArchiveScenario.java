/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.AUDITOR;
import static com.sdh.healthcare.connector.harness.Harness.EXPORTER;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import com.sdh.healthcare.connector.harness.Unsealer;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code audit}: the audit archive (DESIGN.md (jc)). Each stage's journal
 * is copied to the archive and checks out against it; {@code audit-find}
 * gives the events about an item, sealed, the same entries the journal
 * exports; after the store is cut off and back the archive catches up;
 * and, where the target can, a chain deleted whole from the database is
 * found by the archive, then put back.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditArchiveScenario implements Scenario
{

    /** How long the archive may take to catch up. */
    static final Duration CATCH_UP = Duration.ofMinutes(3);

    /** How long the store is cut off. */
    static final Duration CUT = Duration.ofSeconds(40);

    /** Reads the sealed lines. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Creates the scenario. */
    public AuditArchiveScenario()
    {
    }

    @Override
    public String name()
    {
        return "audit";
    }

    @Override
    public String summary()
    {
        return "journals archived and checked against the archive; an"
                + " item's events found, sealed; catch-up after a store"
                + " outage; a deleted chain found";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        Instant start = Instant.now().minus(Duration.ofHours(1));
        String itemId = Steps.push(harness, Samples.single(harness
                .samples().document(Samples.SYNTHEA, Samples.tag("audit"))));
        Steps.complete(harness, Target.CONVERT, itemId);
        for (String stage : harness.target().stages())
        {
            archived(harness, stage, start);
        }

        found(harness, itemId, start);

        Harness.say("Cutting off the store the archive is on");
        harness.target().cut(Target.Dependency.STORE);
        try
        {
            Thread.sleep(CUT.toMillis());
        }
        finally
        {
            harness.target().restore(Target.Dependency.STORE);
            Harness.say("Restored the store");
        }
        for (String stage : harness.target().stages())
        {
            archived(harness, stage, start);
        }

        if (!harness.target().tampersAudit())
        {
            Harness.say("The target can't delete a chain: left out");
            return;
        }
        for (String stage : harness.target().stages())
        {
            try (AutoCloseable hidden =
                    harness.target().hideAuditChain(stage))
            {
                if (hidden == null)
                {
                    continue;
                }
                Reply verify = harness.stage(stage).get(AUDITOR,
                        "/audit/verify?archive=true&from=" + start.minus(
                                Duration.ofDays(30)));
                HarnessFailure.check(verify.body().contains(
                        "CHAIN_DELETED") && JSON.readTree(verify.body())
                                .path("changed").asLong() > 0,
                        "A chain deleted from the database wasn't found as"
                                + " a change: " + verify);
                Harness.say("The deleted chain was found at " + stage
                        + " (" + verify.status() + ")");
            }
            archived(harness, stage, start);
            return;
        }
        Harness.say("No closed, archived chain to delete: left out");
    }

    /**
     * Waits until a stage's journal checks out against the archive: no
     * chain changed, no entry missing from either.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param start   from when to check
     * @throws Exception if it doesn't in time
     */
    private static void archived(Harness harness, String stage,
            Instant start) throws Exception
    {
        Harness.await(stage + "'s journal archived", CATCH_UP, () ->
        {
            Reply verify = harness.stage(stage).get(AUDITOR,
                    "/audit/verify?archive=true&from=" + start);
            JsonNode answer = JSON.readTree(verify.body());
            if (verify.status() != 200
                    || answer.path("changed").asLong(-1) != 0)
            {
                return false;
            }
            for (JsonNode chain : answer.path("chains"))
            {
                for (JsonNode problem : chain.path("problems"))
                {
                    if (problem.path("kind").asText().startsWith("ARCHIVE")
                            || problem.path("kind").asText()
                                    .equals("UNARCHIVED_TAIL"))
                    {
                        return false;
                    }
                }
            }
            return true;
        });
    }

    /**
     * Finds the item's events with audit-find, from the journal and with
     * the archive, and checks each is the journal's entry.
     *
     * @param harness the harness
     * @param itemId  the item
     * @param start   from when
     * @throws Exception if they don't match
     */
    private static void found(Harness harness, String itemId, Instant start)
            throws Exception
    {
        String stage = Target.CONVERT;
        harness.sealingKey(stage, EXPORTER);
        Instant to = Instant.now().plus(Duration.ofMinutes(5));
        Map<String, String> exported = new HashMap<>();
        String events = harness.stage(stage).get(AUDITOR, "/audit/events"
                + "?from=" + start + "&to=" + to).expect(200).body();
        for (String line : events.split("\n"))
        {
            if (!line.isBlank())
            {
                JsonNode event = JSON.readTree(line);
                exported.put(event.path("chain").asText() + ":"
                        + event.path("seq").asText(),
                        event.path("hash").asText());
            }
        }
        int journal = -1;
        for (boolean archive : List.of(false, true))
        {
            Reply sealed = harness.stage(stage).post(EXPORTER,
                    "/audit/find", Steps.body("harness audit report",
                            "sealTo", EXPORTER.fingerprint(), "from",
                            start.toString(), "to", to.toString(), "archive",
                            archive, "identifiers", List.of(itemId)))
                    .expect(200);
            int count = 0;
            for (byte[] part : Unsealer.parts(sealed.body(),
                    EXPORTER.sealing().getPrivate()))
            {
                for (String line : new String(part, UTF_8).split("\n"))
                {
                    if (line.isBlank())
                    {
                        continue;
                    }
                    JsonNode event = JSON.readTree(line);
                    HarnessFailure.check(itemId.equals(event
                            .path("attributes").path("sdh.item_id")
                            .asText()), "An event of another item found");
                    String key = event.path("chain").asText() + ":"
                            + event.path("seq").asText();
                    HarnessFailure.check(event.path("hash").asText()
                            .equals(exported.get(key)), "Event " + key
                                    + " isn't the journal's");
                    count++;
                }
            }
            HarnessFailure.check(count > 0, "No events found about the"
                    + " item");
            HarnessFailure.check(journal < 0 || journal == count,
                    "The archive gave the journal's events again or left"
                            + " some out: " + journal + " then " + count);
            journal = count;
        }
        Harness.say(journal + " events found about the item, sealed");
    }
}
