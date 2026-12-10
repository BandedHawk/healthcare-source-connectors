/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.APPROVER;
import static com.sdh.healthcare.connector.harness.Harness.AUDITOR;
import static com.sdh.healthcare.connector.harness.Harness.DEBUGGER;
import static com.sdh.healthcare.connector.harness.Harness.VERIFIER;
import static com.sdh.healthcare.connector.harness.Harness.VIEWER;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Operator;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import com.sdh.healthcare.connector.harness.Unsealer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Debug access (DEBUG-ACCESS.md, build step DA8) on the split and convert
 * stages, as a buyer's people would use it on a failed record: its shape
 * at tier 0; a debug case over its item, approved by another; a tier 1
 * grant, then a tier 2 one, each item's forms at each stage under it,
 * masked at tier 1 and as stored at tier 2; a verifier's grant, another
 * person's; each grant revoked and attested; the case closed with every
 * read in its summary; and each refusal on the way: the opener approving,
 * an approver holding a grant, the debugger verifying, a read with no
 * grant, above the grant's tier, of an item the case doesn't cover, after
 * the close, and the close with a read unattested. The replay (DA7) is the
 * transform stage's, which no harness pipeline has: split has no such
 * operation, convert refuses it under a tier 2 grant, having no set to run,
 * and {@code scripts/sandbox.sh debug-access-check} tries it; so with
 * coverage by a signed set not yet deployed (DEBUG-ACCESS.md §13.18).
 *
 * <p>The record's title carries the run's tag, a value: no tier 0 or tier
 * 1 answer, and no audit event, may hold it; tier 2 does, as stored.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DebugScenario implements Scenario
{

    /** Reads the forms and indexes. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Creates the scenario. */
    public DebugScenario()
    {
    }

    @Override
    public String name()
    {
        return "debug";
    }

    @Override
    public String summary()
    {
        return "a failed record's shape, a debug case, its grants and the"
                + " item's forms at each tier, a verifier, the case closed";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        Instant start = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Samples samples = harness.samples();
        String tag = Samples.tag("debug");
        String value = tag.substring(tag.indexOf(' ') + 1);
        String itemId = Steps.push(harness, Samples.batch(
                samples.document(Samples.SYNTHEA, tag),
                Samples.unconvertible(samples.document(Samples.ALICE, tag))));
        Map<String, Object> progress = Steps.settled(harness,
                Target.CONVERT, itemId);
        HarnessFailure.check(Steps.number(progress, "failed") == 1,
                "Not one record failed: " + progress);
        long seq = Steps.number(FailuresScenario.open(harness,
                Target.CONVERT, itemId), "seq");
        // A key registered at one stage is known at each (the pipeline's
        // shared schema, DESIGN.md (hy)): registered at convert only.
        harness.sealingKey(Target.CONVERT, DEBUGGER);
        harness.sealingKey(Target.CONVERT, VERIFIER);

        shape(harness, itemId, seq, value);
        String caseId = openCase(harness, itemId);
        int read = 0;

        Reply early = lineage(harness, Target.CONVERT, DEBUGGER, itemId,
                caseId, 1);
        refused(early, 403, "no-active-grant", "A read before a grant");
        refused(grantAsked(harness, caseId, APPROVER, 1, "diagnose"), 403,
                "separation-of-duties", "An approver holding a grant");
        String tierOne = grantAsked(harness, caseId, DEBUGGER, 1,
                "diagnose").expect(200).field("id");
        refused(decide(harness, caseId, tierOne, DEBUGGER, "approve"), 403,
                null, "The debugger approving their own grant");
        HarnessFailure.check("active".equals(decide(harness, caseId, tierOne,
                APPROVER, "approve").expect(200).field("state")),
                "The tier 1 grant isn't active");

        for (String stage : List.of(Target.SPLIT, Target.CONVERT))
        {
            read += masked(harness, stage, itemId, caseId, tierOne, value);
        }
        refused(lineage(harness, Target.CONVERT, DEBUGGER, itemId, caseId,
                2), 403, "no-active-grant", "A tier 2 read under a tier 1"
                        + " grant");
        refused(lineage(harness, Target.CONVERT, DEBUGGER,
                UUID.randomUUID().toString(), caseId, 1), 403,
                "no-active-grant", "A read of an item the case doesn't"
                        + " cover");
        refused(replay(harness, Target.SPLIT, itemId, caseId), 404,
                "not-on-this-stage", "A replay at split");
        end(harness, caseId, tierOne);

        String tierTwo = grantAsked(harness, caseId, DEBUGGER, 2,
                "diagnose").expect(200).field("id");
        decide(harness, caseId, tierTwo, APPROVER, "approve").expect(200);
        read += stored(harness, itemId, caseId, tierTwo, value);
        refused(replay(harness, Target.CONVERT, itemId, caseId), 409,
                "replay-refused", "A replay at convert, which has no set");
        refused(grantAsked(harness, caseId, DEBUGGER, 1, "verify"), 403,
                "separate-verifier", "The debugger verifying");
        Reply unattested = harness.stage(Target.CONVERT).action(APPROVER,
                "POST", "/debug-cases/" + caseId + "/close", Steps.body(
                        "harness close, a grant unattested"));
        HarnessFailure.check(unattested.status() == 409,
                "Closed with a grant's reads unattested: " + unattested);
        end(harness, caseId, tierTwo);

        String verify = grantAsked(harness, caseId, VERIFIER, 1, "verify")
                .expect(200).field("id");
        decide(harness, caseId, verify, APPROVER, "approve").expect(200);
        read += masked(harness, Target.SPLIT, itemId, caseId, verify, value,
                VERIFIER);
        end(harness, caseId, verify);

        closed(harness, caseId, read, List.of(tierOne, tierTwo, verify));
        refused(lineage(harness, Target.SPLIT, DEBUGGER, itemId, caseId, 1),
                403, "no-active-grant", "A read after the close");
        // Each stage journals the calls made to it: the case was opened at
        // convert and approved at split, and each gave its forms.
        for (Map.Entry<String, String> stage : Map.of(Target.SPLIT,
                "control.debug_case_approve", Target.CONVERT,
                "control.debug_case_open").entrySet())
        {
            Reply events = harness.stage(stage.getKey()).get(AUDITOR,
                    "/audit/events?from=" + start.minusSeconds(5))
                    .expect(200);
            HarnessFailure.check(events.body().contains("control.lineage")
                    && events.body().contains(stage.getValue()),
                    stage.getKey() + "'s journal has no lineage or "
                            + stage.getValue() + " event");
            HarnessFailure.check(!events.body().contains(value),
                    stage.getKey() + "'s journal holds a value of the"
                            + " record");
        }
    }

    /**
     * The failed record's shape at tier 0: sealed, holding no value;
     * refused to a viewer.
     *
     * @param harness the harness
     * @param itemId  the item
     * @param seq     the failed record
     * @param value   the value no answer may hold
     * @throws Exception if a call fails
     */
    private static void shape(Harness harness, String itemId, long seq,
            String value) throws Exception
    {
        String path = "/failures/" + itemId + "/" + seq + "/shape";
        refused(harness.stage(Target.CONVERT).post(VIEWER, path,
                Steps.body("harness shape without data.shape", "sealTo",
                        DEBUGGER.fingerprint())), 403, null,
                "A shape without data.shape");
        Reply sealed = harness.stage(Target.CONVERT).post(DEBUGGER, path,
                Steps.body("harness shape", "sealTo",
                        DEBUGGER.fingerprint())).expect(200);
        String shape = new String(Unsealer.unseal(sealed.body(),
                DEBUGGER.sealing().getPrivate()), UTF_8);
        HarnessFailure.check(JSON.readTree(shape).path("tier").asInt(-1)
                == 0, "The shape isn't tier 0");
        HarnessFailure.check(!shape.contains(value),
                "The shape holds a value of the record");
    }

    /**
     * Opens a case over the item at split and convert; its opener can't
     * approve it, the approver does.
     *
     * @param harness the harness
     * @param itemId  the item
     * @return the case's ID
     * @throws Exception if a call fails
     */
    private static String openCase(Harness harness, String itemId)
            throws Exception
    {
        Reply opened = harness.stage(Target.CONVERT).action(DEBUGGER, "POST",
                "/debug-cases", Steps.body("harness debug case", "ticket",
                        "HARNESS-" + Instant.now().getEpochSecond(),
                        "stages", List.of(Target.SPLIT, Target.CONVERT),
                        "items", List.of(itemId))).expect(200);
        HarnessFailure.check("awaiting-approval".equals(
                opened.field("state")), "A case not awaiting approval: "
                        + opened);
        String caseId = opened.field("id");
        String path = "/debug-cases/" + caseId + "/approve";
        refused(harness.stage(Target.CONVERT).action(DEBUGGER, "POST", path,
                Steps.body("harness: the opener approving")), 403,
                "not-for-yourself", "The opener approving the case");
        // Approved at split: the case is the pipeline's, not convert's.
        Reply approved = harness.stage(Target.SPLIT).action(APPROVER, "POST",
                path, Steps.body("harness approval")).expect(200);
        HarnessFailure.check("open".equals(approved.field("state")),
                "The case isn't open: " + approved);
        return caseId;
    }

    /**
     * Asks for a grant in the case.
     *
     * @param harness the harness
     * @param caseId  the case
     * @param grantee who asks, for themselves
     * @param tier    the tier
     * @param phase   {@code diagnose}, {@code fix-check} or {@code verify}
     * @return the answer
     * @throws Exception if the call can't be made
     */
    private static Reply grantAsked(Harness harness, String caseId,
            Operator grantee, int tier, String phase) throws Exception
    {
        return harness.stage(Target.CONVERT).action(grantee, "POST",
                "/debug-cases/" + caseId + "/grants", Steps.body("harness "
                        + phase + " grant", "tier", tier, "phase", phase,
                        "hours", 1));
    }

    /**
     * Approves, revokes or attests a grant.
     *
     * @param harness the harness
     * @param caseId  the case
     * @param grantId the grant
     * @param caller  who decides
     * @param what    {@code approve}, {@code revoke} or {@code attest}
     * @return the answer
     * @throws Exception if the call can't be made
     */
    private static Reply decide(Harness harness, String caseId,
            String grantId, Operator caller, String what) throws Exception
    {
        return harness.stage(Target.CONVERT).action(caller, "POST",
                "/debug-cases/" + caseId + "/grants/" + grantId + "/" + what,
                Steps.body("harness grant " + what));
    }

    /**
     * Ends a grant as its approver would: revoked, then its reads
     * attested.
     *
     * @param harness the harness
     * @param caseId  the case
     * @param grantId the grant
     * @throws Exception if either is refused
     */
    private static void end(Harness harness, String caseId, String grantId)
            throws Exception
    {
        HarnessFailure.check("revoked".equals(decide(harness, caseId,
                grantId, APPROVER, "revoke").expect(200).field("state")),
                "The grant isn't revoked");
        Reply attested = decide(harness, caseId, grantId, APPROVER,
                "attest").expect(200);
        HarnessFailure.check(APPROVER.name().equals(
                attested.field("attestedBy")), "The grant isn't attested: "
                        + attested);
    }

    /**
     * A lineage call.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param caller  who reads, sealed to their key
     * @param itemId  the item
     * @param caseId  the case
     * @param tier    the tier
     * @return the answer
     * @throws Exception if the call can't be made
     */
    private static Reply lineage(Harness harness, String stage,
            Operator caller, String itemId, String caseId, int tier)
            throws Exception
    {
        return harness.stage(stage).post(caller, "/items/" + itemId
                + "/lineage", Steps.body("harness lineage", "sealTo",
                        caller.fingerprint(), "caseId", caseId, "tier", tier));
    }

    /**
     * A replay call by the debugger, with the stage's own set.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @param caseId  the case
     * @return the answer
     * @throws Exception if the call can't be made
     */
    private static Reply replay(Harness harness, String stage, String itemId,
            String caseId) throws Exception
    {
        return harness.stage(stage).post(DEBUGGER, "/items/" + itemId
                + "/replay", Steps.body("harness replay at " + stage,
                        "sealTo", DEBUGGER.fingerprint(), "caseId", caseId));
    }

    /**
     * The item's forms at a stage at tier 1, read by the debugger.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @param caseId  the case
     * @param grantId the grant read under
     * @param value   the value no form may hold
     * @return how many forms were read
     * @throws Exception if a call fails or a check doesn't hold
     */
    private static int masked(Harness harness, String stage, String itemId,
            String caseId, String grantId, String value) throws Exception
    {
        return masked(harness, stage, itemId, caseId, grantId, value,
                DEBUGGER);
    }

    /**
     * The item's forms at a stage at tier 1: each value but codes written
     * as its form, none holding the record's value; the index naming the
     * stage, tier and grant.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @param caseId  the case
     * @param grantId the grant read under
     * @param value   the value no form may hold
     * @param caller  who reads
     * @return how many forms were read
     * @throws Exception if a call fails or a check doesn't hold
     */
    private static int masked(Harness harness, String stage, String itemId,
            String caseId, String grantId, String value, Operator caller)
            throws Exception
    {
        List<JsonNode> forms = forms(lineage(harness, stage, caller, itemId,
                caseId, 1).expect(200), caller, stage, 1, grantId);
        long masked = 0;
        for (JsonNode form : forms)
        {
            HarnessFailure.check(!form.toString().contains(value),
                    stage + ": a tier 1 form holds a value of the record");
            masked += form.path("masked").asLong();
        }
        HarnessFailure.check(masked > 0, stage + ": nothing masked at tier 1");
        return forms.size();
    }

    /**
     * The item's forms at convert at tier 2: each as stored, its stated
     * length, the record's value in them; the failure in the index.
     *
     * @param harness the harness
     * @param itemId  the item
     * @param caseId  the case
     * @param grantId the grant read under
     * @param value   the value the forms hold
     * @return how many forms were read
     * @throws Exception if a call fails or a check doesn't hold
     */
    private static int stored(Harness harness, String itemId, String caseId,
            String grantId, String value) throws Exception
    {
        Reply sealed = lineage(harness, Target.CONVERT, DEBUGGER, itemId,
                caseId, 2).expect(200);
        List<byte[]> parts = Unsealer.parts(sealed.body(),
                DEBUGGER.sealing().getPrivate());
        JsonNode index = JSON.readTree(parts.get(parts.size() - 1));
        HarnessFailure.check(index.path("failures").size() > 0,
                "The tier 2 index lists no failure");
        List<JsonNode> forms = forms(sealed, DEBUGGER, Target.CONVERT, 2,
                grantId);
        boolean holds = false;
        for (JsonNode form : forms)
        {
            byte[] stored = Base64.getDecoder().decode(form.path("content")
                    .asText());
            HarnessFailure.check(!form.has("bytes")
                    || form.path("bytes").asLong() == stored.length,
                    "A tier 2 form not its stated length");
            holds |= new String(stored, UTF_8).contains(value);
        }
        HarnessFailure.check(holds, "No tier 2 form is the record as stored");
        return forms.size();
    }

    /**
     * Opens a lineage answer's parts: the forms, then the index, which
     * must name the stage, tier and grant and list each form.
     *
     * @param sealed  the answer
     * @param caller  whose key it was sealed to
     * @param stage   the stage
     * @param tier    the tier
     * @param grantId the grant
     * @return the forms
     * @throws Exception if a part can't be read or the index doesn't match
     */
    private static List<JsonNode> forms(Reply sealed, Operator caller,
            String stage, int tier, String grantId) throws Exception
    {
        List<byte[]> parts = Unsealer.parts(sealed.body(),
                caller.sealing().getPrivate());
        JsonNode index = JSON.readTree(parts.get(parts.size() - 1));
        List<JsonNode> forms = new ArrayList<>();
        for (byte[] part : parts.subList(0, parts.size() - 1))
        {
            forms.add(JSON.readTree(part));
        }
        HarnessFailure.check(!forms.isEmpty()
                && stage.equals(index.path("stage").asText())
                && index.path("tier").asInt() == tier
                && grantId.equals(index.path("grantId").asText())
                && index.path("forms").size() == forms.size(),
                stage + ": a tier " + tier + " lineage whose index doesn't"
                        + " match its forms");
        return forms;
    }

    /**
     * Closes the case: its summary lists each grant and every form read
     * under them; a viewer reads it closed.
     *
     * @param harness the harness
     * @param caseId  the case
     * @param read    how many forms were read in it
     * @param grants  its grants
     * @throws Exception if a call fails or a check doesn't hold
     */
    private static void closed(Harness harness, String caseId, int read,
            List<String> grants) throws Exception
    {
        Reply closed = harness.stage(Target.CONVERT).action(APPROVER, "POST",
                "/debug-cases/" + caseId + "/close", Steps.body("harness"
                        + " close")).expect(200);
        JsonNode answer = JSON.readTree(closed.body());
        HarnessFailure.check("closed".equals(answer.path("state").asText()),
                "The case isn't closed: " + closed);
        JsonNode listed = answer.path("summary").path("grants");
        int reads = 0;
        List<String> found = new ArrayList<>();
        for (JsonNode grant : listed)
        {
            found.add(grant.path("id").asText());
            reads += grant.path("readList").size();
        }
        HarnessFailure.check(found.containsAll(grants)
                && found.size() == grants.size(), "The summary's grants are "
                        + found + ", not " + grants);
        HarnessFailure.check(reads == read, "The summary lists " + reads
                + " reads, not the " + read + " forms read");
        Reply shown = harness.stage(Target.SPLIT).get(VIEWER, "/debug-cases/"
                + caseId).expect(200);
        HarnessFailure.check("closed".equals(shown.field("state")),
                "A viewer at split doesn't read it closed: " + shown);
    }

    /**
     * Checks a refusal.
     *
     * @param reply  the answer
     * @param status its status
     * @param title  its problem's title, or null for any
     * @param what   what was refused, for the failure
     */
    private static void refused(Reply reply, int status, String title,
            String what)
    {
        HarnessFailure.check(reply.status() == status
                && (title == null || title.equals(reply.problem())),
                what + " wasn't refused " + status
                        + (title == null ? "" : " " + title) + ": " + reply);
    }
}
