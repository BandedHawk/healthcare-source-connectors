/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.core.restrictions.ConsentFeedLedger;
import com.sdh.healthcare.connector.core.restrictions.ConsentProfile;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.Answering;
import com.sdh.healthcare.connector.stage.admin.Answers;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.Permission;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A person's restrictions added to the lockbox's register by hand, for a
 * custodian whose consent system doesn't feed the pipeline (LOCKBOX.md
 * §6.2, L2, L10, LB6): listed, added from a FHIR R4 {@code Consent}, and
 * withdrawn, under {@code consent.manage}, at the transform stage, which
 * holds the register. A restriction added has its first pass over stored
 * records run at once, so its records are held back from then. No answer
 * or event names the person, and a refused Consent is refused by its
 * reason and where, never a value.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class ConsentCommands
{

    /** Reads and writes a Consent. */
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    /** Where the register says a restriction came from, by hand. */
    static final String OPERATOR = "operator";

    /** Not created: a holder of the operations. */
    private ConsentCommands()
    {
    }

    /**
     * The operations.
     *
     * @param <P> the stage's settings
     * @return them
     */
    static <P extends RecordStageSettings>
            List<AdminCommand<RecordStageAdmin<P>>> all()
    {
        return List.of(new ListRestrictions<>(), new AddRestriction<>(),
                new WithdrawRestriction<>(), new Rematch<>(),
                new ListFeed<>());
    }

    /**
     * A restriction's version as answered: never its scope or Consent,
     * which may name the person or their documents.
     *
     * @param version the version
     * @return its fields
     */
    static Map<String, Object> answer(RestrictionRegister.Version version)
    {
        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("restriction", version.id());
        answer.put("version", version.version());
        answer.put("status", version.status());
        answer.put("kind", version.permit() ? "permit" : "deny");
        answer.put("basis", version.basis().code());
        answer.put("source", version.source());
        answer.put("receivedBy", version.receivedBy());
        answer.put("receivedAt", text(version.receivedAt()));
        answer.put("effectiveAt", text(version.effectiveAt()));
        answer.put("endedAt", text(version.endedAt()));
        answer.put("withdrawnAt", text(version.withdrawnAt()));
        return answer;
    }

    /**
     * A time as text.
     *
     * @param at the time
     * @return its ISO form; null for none
     */
    private static String text(Instant at)
    {
        return at == null ? null : at.toString();
    }

    /**
     * Takes a Consent into the register, as an operator gave it, and runs
     * its first pass if it made a new version still resolving.
     *
     * @param <P>        the stage's settings
     * @param context    the stage
     * @param register   the register
     * @param consent    the Consent's JSON
     * @param invocation the run
     * @return what it did
     * @throws AdminArgs.UsageException if the profile refuses the Consent
     * @throws Exception                if the register, the patient index
     *                                  or gold can't be read
     */
    static <P extends RecordStageSettings> Received take(
            RecordStageAdmin<P> context, RestrictionRegister register,
            byte[] consent, Invocation invocation) throws Exception
    {
        ConsentProfile.Outcome read = ConsentProfile.read(consent);
        if (!read.taken())
        {
            invocation.audit().add(Attr.OUTCOME, "refused");
            invocation.audit().add(Attr.ERROR_CODE, read.refusal().code());
            Telemetry.get().restrictionReceived("refused");
            throw new AdminArgs.UsageException("The Consent is refused: "
                    + read.refusal().code() + " at " + read.at()
                    + " (LOCKBOX.md §6.2)");
        }
        if (!read.restriction().withdrawn()
                && register.basisRefused(read.restriction()))
        {
            invocation.audit().add(Attr.OUTCOME, "refused");
            invocation.audit().add(Attr.ERROR_CODE, BASIS_JURISDICTION);
            Telemetry.get().restrictionReceived("refused");
            throw new AdminArgs.UsageException("The Consent is refused: "
                    + BASIS_JURISDICTION + ": its basis isn't one the"
                    + " pipeline's sdh.compliance.jurisdictions take"
                    + " (LOCKBOX.md §6.8)");
        }
        RestrictionRegister.Received received = register.receive(
                read.restriction(), OPERATOR, invocation.principal());
        String change = received.change().name().toLowerCase(Locale.ROOT);
        String name = read.restriction().id() + "/" + received.version();
        invocation.audit().add(Attr.RESTRICTIONS, name);
        invocation.audit().add(Attr.OUTCOME, change);
        Telemetry.get().restrictionReceived(change);
        Telemetry.get().audit("restriction.received", Fields.of(
                Attr.RESTRICTIONS, name).with(Attr.OUTCOME, change)
                .with(Attr.INTAKE, OPERATOR)
                .with(Attr.OPERATOR, invocation.principal()));
        // Kept in the store too, so a restore can put it back (§6.11).
        context.journalLockbox();
        Optional<Integer> found = received.change()
                == RestrictionRegister.Change.NEW_VERSION
                && !read.restriction().withdrawn()
                        ? context.firstPass(register, read.restriction().id())
                        : Optional.empty();
        found.ifPresent(count -> invocation.audit().add(Attr.COUNT, count));
        return new Received(read.restriction().id(), received.version(),
                change, found.orElse(null));
    }

    /**
     * The refusal of a Consent whose basis none of the pipeline's
     * jurisdictions takes (LOCKBOX.md §6.8).
     */
    static final String BASIS_JURISDICTION = "basis-jurisdiction";

    /**
     * What taking a Consent did.
     *
     * @param restriction the restriction's name
     * @param version     the version it is now at
     * @param change      {@code new_version}, {@code unchanged},
     *                    {@code withdrawn}, {@code already_withdrawn} or
     *                    {@code unknown}
     * @param firstPass   the gold records its first pass found it to
     *                    cover; null if none was run here
     */
    record Received(String restriction, int version, String change,
            Integer firstPass)
    {
    }

    /**
     * An operation on the register.
     *
     * @param <P> the stage's settings
     * @param <Q> what it is asked
     * @param <R> what it gives
     */
    abstract static class Base<P extends RecordStageSettings, Q, R>
            implements CliOperation<RecordStageAdmin<P>, Q, R>, Answering<R>
    {

        /** Its name. */
        private final String name;

        /** How it is asked. */
        private final String usage;

        /** Its options. */
        private final Set<String> options;

        /**
         * Names it.
         *
         * @param name    its name
         * @param usage   how it is asked
         * @param options its options
         */
        Base(String name, String usage, Set<String> options)
        {
            this.name = name;
            this.usage = usage;
            this.options = options;
        }

        @Override
        public String name()
        {
            return name;
        }

        @Override
        public String usage()
        {
            return usage;
        }

        @Override
        public Set<String> options()
        {
            return options;
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Permission permission()
        {
            return Permission.CONSENT_MANAGE;
        }

        @Override
        public Kind kind()
        {
            return Kind.ACTION;
        }

        @Override
        public Lockbox lockbox()
        {
            // Reads no record: it says whose may not be read.
            return Lockbox.NO_RECORD_CONTENT;
        }
    }

    /**
     * An operation that takes a Consent.
     *
     * @param <P> the stage's settings
     * @param <Q> what it is asked
     */
    abstract static class Taking<P extends RecordStageSettings, Q>
            extends Base<P, Q, Received>
    {

        /**
         * Names it.
         *
         * @param name    its name
         * @param usage   how it is asked
         * @param options its options
         */
        Taking(String name, String usage, Set<String> options)
        {
            super(name, usage, options);
        }

        @Override
        public Map<String, Object> answer(Received received)
        {
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("restriction", received.restriction());
            answer.put("version", received.version());
            answer.put("change", received.change());
            answer.put("firstPass", received.firstPass());
            return answer;
        }

        @Override
        public void print(Received received, PrintStream out)
        {
            out.println(received.restriction() + "/" + received.version()
                    + " " + received.change() + (received.firstPass() == null
                            ? "" : " first pass: " + received.firstPass()
                                    + " records"));
        }
    }

    /**
     * {@code restrictions}: the latest version of each restriction, newest
     * received first.
     *
     * @param <P> the stage's settings
     */
    static final class ListRestrictions<P extends RecordStageSettings>
            extends Base<P, Integer, List<RestrictionRegister.Version>>
    {

        /** Created by {@link ConsentCommands#all()}. */
        ListRestrictions()
        {
            super("restrictions", "restrictions [--limit n]",
                    Set.of("limit"));
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public Integer bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            try
            {
                return arguments.option("limit").map(Integer::parseInt)
                        .orElse(100);
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("limit must be a number");
            }
        }

        @Override
        public List<RestrictionRegister.Version> run(Integer limit,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            List<RestrictionRegister.Version> found =
                    context.restrictionRegister().list(limit);
            invocation.audit().add(Attr.COUNT, found.size());
            return found;
        }

        @Override
        public Map<String, Object> answer(
                List<RestrictionRegister.Version> found)
        {
            return Answers.object("restrictions", Answers.list(found,
                    ConsentCommands::answer));
        }

        @Override
        public void print(List<RestrictionRegister.Version> found,
                PrintStream out)
        {
            for (RestrictionRegister.Version each : found)
            {
                out.println(each.id() + "/" + each.version() + " "
                        + each.status() + " " + each.basis().code());
            }
        }
    }

    /**
     * {@code restriction-add}: takes a Consent, on standard input or in the
     * request's body, into the register.
     *
     * @param <P> the stage's settings
     */
    static final class AddRestriction<P extends RecordStageSettings>
            extends Taking<P, byte[]>
    {

        /** Created by {@link ConsentCommands#all()}. */
        AddRestriction()
        {
            super("restriction-add", "restriction-add < consent.json",
                    Set.of());
        }

        @Override
        public byte[] bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            try
            {
                byte[] consent = FailureCommands.input(arguments.input(
                        context::reasonInput), ConsentProfile.MAX_BYTES,
                        "consent");
                if (consent.length == 0)
                {
                    throw new AdminArgs.UsageException("A FHIR R4 Consent"
                            + " is required, on standard input or as"
                            + " consent");
                }
                return consent;
            }
            catch (IOException unread)
            {
                throw new UncheckedIOException(unread);
            }
        }

        @Override
        public Received run(byte[] consent, RecordStageAdmin<P> context,
                Invocation invocation) throws Exception
        {
            return take(context, context.restrictionRegister(), consent,
                    invocation);
        }
    }

    /**
     * {@code restriction-withdraw}: withdraws a restriction by its name,
     * as its own Consent made {@code inactive}.
     *
     * @param <P> the stage's settings
     */
    static final class WithdrawRestriction<P extends RecordStageSettings>
            extends Taking<P, String>
    {

        /** Created by {@link ConsentCommands#all()}. */
        WithdrawRestriction()
        {
            super("restriction-withdraw",
                    "restriction-withdraw --restriction <system|value>",
                    Set.of("restriction"));
        }

        @Override
        public String bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            String name = arguments.required("restriction");
            if (name.length() > 512 || name.chars().anyMatch(
                    Character::isISOControl))
            {
                throw new AdminArgs.UsageException("restriction must be a"
                        + " restriction's name, system|value");
            }
            return name;
        }

        @Override
        public Received run(String name, RecordStageAdmin<P> context,
                Invocation invocation) throws Exception
        {
            RestrictionRegister register = context.restrictionRegister();
            RestrictionRegister.Version latest = register.latest(name)
                    .orElseThrow(() -> new AdminArgs.UsageException(
                            "The register holds no such restriction"));
            if (RestrictionRegister.WITHDRAWN.equals(latest.status()))
            {
                invocation.audit().add(Attr.OUTCOME, "already_withdrawn");
                return new Received(name, latest.version(),
                        "already_withdrawn", null);
            }
            byte[] sealed = register.consent(name, latest.version())
                    .orElseThrow(() -> new IllegalStateException("The"
                            + " register holds no Consent for the"
                            + " restriction's latest version"));
            JsonNode consent = JSON.readTree(sealed);
            ((ObjectNode) consent).put("status", "inactive");
            return take(context, register, JSON.writeValueAsString(consent)
                    .getBytes(UTF_8), invocation);
        }
    }

    /**
     * {@code restriction-rematch}: matches a restriction, or every active
     * one, again (LOCKBOX.md §6.11): back to resolving until the duty's
     * passes over stored records and its test are done again, holding
     * back meanwhile what it was found to cover. For when what the passes
     * found can't be trusted: a patient index rebuilt, identifiers
     * linked since, a fault found in matching.
     *
     * @param <P> the stage's settings
     */
    static final class Rematch<P extends RecordStageSettings>
            extends Base<P, String, List<String>>
    {

        /** What {@code --restriction} is given for every active one. */
        static final String ALL = "all";

        /** Created by {@link ConsentCommands#all()}. */
        Rematch()
        {
            super("restriction-rematch",
                    "restriction-rematch --restriction <system|value | all>",
                    Set.of("restriction"));
        }

        @Override
        public String bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            String name = arguments.required("restriction");
            if (name.length() > 512 || name.chars().anyMatch(
                    Character::isISOControl))
            {
                throw new AdminArgs.UsageException("restriction must be a"
                        + " restriction's name, system|value, or all");
            }
            return name;
        }

        @Override
        public List<String> run(String name, RecordStageAdmin<P> context,
                Invocation invocation) throws Exception
        {
            RestrictionRegister register = context.restrictionRegister();
            boolean all = ALL.equals(name);
            List<String> rematched = register.rematch(all ? null : name);
            invocation.audit().add(Attr.COUNT, rematched.size());
            if (!all)
            {
                invocation.audit().add(Attr.RESTRICTIONS, name);
                if (!rematched.isEmpty())
                {
                    // At once, as a new restriction's is; every one's
                    // passes are the duty's.
                    context.firstPass(register, name);
                }
            }
            Telemetry.get().audit("restriction.rematched", Fields.of(
                    Attr.COUNT, rematched.size()).with(Attr.OPERATOR,
                            invocation.principal()));
            return rematched;
        }

        @Override
        public Map<String, Object> answer(List<String> rematched)
        {
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("rematched", rematched);
            return answer;
        }

        @Override
        public void print(List<String> rematched, PrintStream out)
        {
            out.println(rematched.size() + " restriction(s) matched again,"
                    + " resolving until their passes are done");
            rematched.forEach(each -> out.println("  " + each));
        }
    }

    /**
     * {@code consent-feed}: the files the custodian's consent feed sent,
     * newest first, each taken or refused and what it did; never a Consent.
     *
     * @param <P> the stage's settings
     */
    static final class ListFeed<P extends RecordStageSettings>
            extends Base<P, Integer, List<ConsentFeedLedger.Kept>>
    {

        /** Created by {@link ConsentCommands#all()}. */
        ListFeed()
        {
            super("consent-feed", "consent-feed [--limit n]",
                    Set.of("limit"));
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public Integer bind(AdminArgs arguments, RecordStageAdmin<P> context)
        {
            try
            {
                return arguments.option("limit").map(Integer::parseInt)
                        .orElse(100);
            }
            catch (NumberFormatException wrong)
            {
                throw new AdminArgs.UsageException("limit must be a number");
            }
        }

        @Override
        public List<ConsentFeedLedger.Kept> run(Integer limit,
                RecordStageAdmin<P> context, Invocation invocation)
                throws Exception
        {
            List<ConsentFeedLedger.Kept> found = context.feedLedger()
                    .list(limit);
            invocation.audit().add(Attr.COUNT, found.size());
            return found;
        }

        @Override
        public Map<String, Object> answer(List<ConsentFeedLedger.Kept> found)
        {
            return Answers.object("files", Answers.list(found, each ->
            {
                Map<String, Object> file = new LinkedHashMap<>();
                file.put("id", each.id().toString());
                file.put("name", each.name());
                file.put("state", each.state());
                file.put("refusal", each.refusal());
                file.put("signer", each.signer());
                file.put("fullSet", each.fullSet());
                file.put("consents", each.consents());
                file.put("changed", each.changed());
                file.put("refused", each.refused());
                file.put("absent", each.absent());
                file.put("receivedAt", text(each.receivedAt()));
                return file;
            }));
        }

        @Override
        public void print(List<ConsentFeedLedger.Kept> found,
                PrintStream out)
        {
            for (ConsentFeedLedger.Kept each : found)
            {
                out.println(each.receivedAt() + " " + each.name() + " "
                        + each.state() + (each.refusal() == null ? ""
                                : " " + each.refusal()));
            }
        }
    }
}
