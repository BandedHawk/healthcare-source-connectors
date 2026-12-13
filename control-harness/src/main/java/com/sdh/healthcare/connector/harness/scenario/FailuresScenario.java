/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness.scenario;

import static com.sdh.healthcare.connector.harness.Harness.EXPORTER;
import static com.sdh.healthcare.connector.harness.Harness.OPERATOR;
import static com.sdh.healthcare.connector.harness.Harness.VIEWER;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.harness.Harness;
import com.sdh.healthcare.connector.harness.HarnessFailure;
import com.sdh.healthcare.connector.harness.Reply;
import com.sdh.healthcare.connector.harness.Samples;
import com.sdh.healthcare.connector.harness.Scenario;
import com.sdh.healthcare.connector.harness.Target;
import com.sdh.healthcare.connector.harness.Unsealer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import java.security.KeyPair;
import java.security.interfaces.ECPrivateKey;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Failures and remediation (CONTROL-API.md): a document that doesn't
 * convert fails at the convert stage and the rest of its batch completes;
 * the failure is listed without its content, exported sealed to the
 * exporter's own key and opened; a dry retry run by its code chooses
 * it, and it is declined for its producer. An item
 * cut off part-way
 * fails at the split stage; it is declined, and its corrected version is
 * pushed as a new item replacing it whole, which supersedes the failure
 * once it splits with none (STAGES.md §15.9, 4b). A document of a third
 * item fails at the convert stage and is declined for its producer: it is
 * listed as waiting for the producer's resend, and in the producer's
 * failure report, sealed to the producer's key where the target pins one
 * (4d, 4e); the producer's corrected document, pushed alone naming it as
 * {@code <item>:<seq>}, supersedes it when it passes (4b). The earlier
 * failures are kept, never replaced.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class FailuresScenario implements Scenario
{

    /** Creates the scenario. */
    public FailuresScenario()
    {
    }

    @Override
    public String name()
    {
        return "failures";
    }

    @Override
    public String summary()
    {
        return "failures listed, exported sealed, chosen by a retry run,"
                + " declined; resends supersede them, item and document";
    }

    @Override
    public void run(Harness harness) throws Exception
    {
        Samples samples = harness.samples();
        String good = samples.document(Samples.SYNTHEA, Samples.tag("fail"));
        String broken = Samples.unconvertible(samples.document(Samples.ALICE,
                Samples.tag("fail")));
        String batch = Steps.push(harness, Samples.batch(good, broken));
        Map<String, Object> progress = Steps.settled(harness,
                Target.CONVERT, batch);
        HarnessFailure.check(Steps.number(progress, "failed") == 1
                && Steps.number(progress, "expected") == 2,
                "Not one record of two failed: " + progress);
        HarnessFailure.check(progress.get("completedAt") == null,
                "An item complete with a failure open: " + progress);
        Map<String, Object> failure = open(harness, Target.CONVERT, batch);
        long seq = Steps.number(failure, "seq");
        HarnessFailure.check(!failure.toString().contains("&nbsp;"),
                "A failure listed with its content");

        harness.sealingKey(Target.CONVERT, EXPORTER);
        String path = "/failures/" + batch + "/" + seq;
        Reply refused = harness.stage(Target.CONVERT).post(OPERATOR,
                path + "/export", Steps.body("export without phi.export",
                        "sealTo", EXPORTER.fingerprint()));
        HarnessFailure.check(refused.status() == 403,
                "An export without phi.export: " + refused);
        Reply sealed = harness.stage(Target.CONVERT).post(EXPORTER,
                path + "/export", Steps.body("harness export",
                        "sealTo", EXPORTER.fingerprint())).expect(200);
        String opened = new String(Unsealer.unseal(sealed.body(),
                EXPORTER.sealing().getPrivate()), UTF_8);
        HarnessFailure.check(opened.contains("&nbsp;(amended)"),
                "The export isn't the record that failed");
        harness.note("convertFailure", path);

        // The pipeline edits no data: no correction is taken (STAGES.md
        // §15.6c). A retry run chooses the failure by its code, dry; the
        // fault is the data's, so it is declined for its producer.
        Reply dry = harness.stage(Target.CONVERT).action(OPERATOR, "POST",
                "/retry-runs", Steps.body("harness dry retry run", "code",
                        failure.get("errorCode"), "dryRun", true))
                .expect(200);
        HarnessFailure.check(dry.body().contains(batch)
                && dry.body().contains("\"runId\":null"),
                "A dry retry run didn't choose the failure alone: " + dry);
        harness.stage(Target.CONVERT).action(OPERATOR, "POST",
                path + "/decline", Steps.body("harness decline: the"
                        + " producer resends", "category", "producer"))
                .expect(200);
        Steps.complete(harness, Target.CONVERT, batch);

        String first = samples.document(Samples.EPIC, Samples.tag("cut"));
        String second = samples.document(Samples.MASTER, Samples.tag("cut"));
        String cut = Steps.push(harness, Samples.truncated(first, second));
        Harness.await("the cut-off item failed at the split stage",
                Steps.ITEM, () -> !harness.stage(Target.SPLIT).get(VIEWER,
                        "/failures?itemId=" + cut).expect(200).body()
                        .contains("\"failures\":[]"));
        Map<String, Object> splitFailure = open(harness, Target.SPLIT, cut);
        long splitSeq = Steps.number(splitFailure, "seq");
        harness.stage(Target.SPLIT).action(OPERATOR, "POST", "/failures/"
                + cut + "/" + splitSeq + "/decline",
                Steps.body("harness decline: resent corrected", "category",
                        "producer")).expect(200);
        HarnessFailure.check("DECLINED".equals(state(harness, Target.SPLIT,
                cut, splitSeq)), "Not declined");
        String resent = Steps.push(harness, Samples.batch(first, second),
                Map.of("Replaces", cut));
        Steps.complete(harness, Target.CONVERT, resent);
        Harness.await("the declined split failure superseded by the resend",
                Steps.ITEM, () -> "SUPERSEDED".equals(state(harness,
                        Target.SPLIT, cut, splitSeq)));

        resendOneDocument(harness, samples);
    }

    /**
     * A document that fails at the convert stage, declined for its
     * producer, waiting for their resend and in their failure report, then
     * superseded by their corrected document sent alone, naming it.
     *
     * @param harness the harness
     * @param samples the samples
     * @throws Exception if a step fails
     */
    @SuppressWarnings("unchecked")
    private static void resendOneDocument(Harness harness, Samples samples)
            throws Exception
    {
        String good = samples.document(Samples.SYNTHEA,
                Samples.tag("resend"));
        String fixed = samples.document(Samples.ALICE, Samples.tag("resend"));
        String batch = Steps.push(harness, Samples.batch(good,
                Samples.unconvertible(fixed)));
        Steps.settled(harness, Target.CONVERT, batch);
        long seq = Steps.number(open(harness, Target.CONVERT, batch), "seq");
        String ref = batch + ":" + seq;
        harness.stage(Target.CONVERT).action(OPERATOR, "POST", "/failures/"
                + batch + "/" + seq + "/decline",
                Steps.body("harness decline: the producer resends",
                        "category", "producer")).expect(200);
        Reply waiting = harness.stage(Target.CONVERT).get(VIEWER,
                "/failures/waiting?days=0").expect(200);
        HarnessFailure.check(waiting.body().contains(batch),
                "The declined failure isn't waiting for the producer: "
                        + waiting);

        Optional<KeyPair> producer = harness.target().producerKey();
        if (producer.isPresent())
        {
            String from = LocalDate.now(ZoneOffset.UTC).minusDays(1)
                    .toString();
            String to = LocalDate.now(ZoneOffset.UTC).plusDays(1).toString();
            Map<String, Object> answer = harness.stage(Target.CONVERT).get(
                    OPERATOR, "/failures/report?from=" + from + "&to=" + to)
                    .expect(200).json();
            HarnessFailure.check(!answer.toString().contains(batch),
                    "The report's answer names a document in the clear");
            Map<String, Object> report = opened(String.valueOf(
                    answer.get("report")), producer.get());
            HarnessFailure.check(report.toString().contains(ref)
                    && "convert".equals(report.get("stage")),
                    "The producer's report doesn't list " + ref);
        }
        else
        {
            Harness.say("  no producer's key at this target: its failure"
                    + " report is left untried");
        }

        String resend = Steps.push(harness, fixed.getBytes(UTF_8),
                Map.of("Replaces", ref));
        Steps.complete(harness, Target.CONVERT, resend);
        Harness.await("the declined convert failure superseded by its"
                + " resend", Steps.ITEM, () -> "SUPERSEDED".equals(state(
                        harness, Target.CONVERT, batch, seq)));
        HarnessFailure.check(!harness.stage(Target.CONVERT).get(VIEWER,
                "/failures/waiting?days=0").expect(200).body()
                .contains(batch), "A superseded failure still waiting");
    }

    /**
     * Opens the producer's failure report as the producer would: decrypted
     * with their key, its signature's payload read.
     *
     * @param jwe      the sealed report
     * @param producer the producer's key pair
     * @return the report
     * @throws Exception if it can't be opened
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> opened(String jwe, KeyPair producer)
            throws Exception
    {
        JWEObject sealed = JWEObject.parse(jwe);
        sealed.decrypt(new ECDHDecrypter((ECPrivateKey) producer
                .getPrivate()));
        JWSObject signed = sealed.getPayload().toJWSObject();
        return new ObjectMapper().readValue(signed.getPayload().toBytes(),
                Map.class);
    }

    /**
     * An item's one open failure at a stage.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @return the failure, as listed
     * @throws Exception if it has none open
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> open(Harness harness, String stage,
            String itemId) throws Exception
    {
        Reply listed = harness.stage(stage).get(VIEWER, "/failures?itemId="
                + itemId).expect(200);
        for (Object each : (List<Object>) listed.json().get("failures"))
        {
            Map<String, Object> failure = (Map<String, Object>) each;
            if (isOpen(String.valueOf(failure.get("state"))))
            {
                return failure;
            }
        }
        throw new HarnessFailure(stage + ": no open failure for " + itemId);
    }

    /**
     * A failure's state.
     *
     * @param harness the harness
     * @param stage   the stage
     * @param itemId  the item
     * @param seq     the failure's record
     * @return its state
     * @throws Exception if it isn't listed
     */
    @SuppressWarnings("unchecked")
    static String state(Harness harness, String stage, String itemId,
            long seq) throws Exception
    {
        Reply listed = harness.stage(stage).get(VIEWER, "/failures?itemId="
                + itemId + "&all=true").expect(200);
        for (Object each : (List<Object>) listed.json().get("failures"))
        {
            Map<String, Object> failure = (Map<String, Object>) each;
            if (Steps.number(failure, "seq") == seq)
            {
                return String.valueOf(failure.get("state"));
            }
        }
        throw new HarnessFailure(stage + ": failure " + itemId + "/" + seq
                + " not listed");
    }

    /**
     * Whether a failure is still open.
     *
     * @param state its state
     * @return true if failed or awaiting a revision
     */
    static boolean isOpen(String state)
    {
        return "FAILED".equals(state) || "REVISION_PENDING".equals(state);
    }
}
