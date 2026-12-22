/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.stage.shape.TierOneView;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Gives the stage's slice of an item's lineage bundle (DEBUG-ACCESS.md
 * §8.1, build step DA6) under a debug grant: each form of the item the
 * stage holds, every generation, at tier 1 ({@link TierOneView}: codes
 * only) or tier 2 (as stored), with what each is and the versions and
 * links that made it, and the item's failures at the stage. Each stage
 * gives its own slice under the same grant; the debugger joins them.
 * <p>
 * Through the control API only, as the grants are kept there: the caller
 * needs {@code phi.debug} and an active grant naming them, of the tier
 * asked or above, in an open case that names the stage and covers the
 * item (or the record, with {@code seq}). Each form's read is recorded
 * under the grant before it is read, so the case's summary lists it. Each
 * form is a sealed part of its own; the last part is the index. Nothing is
 * held: the parts go to the caller as they are sealed.
 *
 * @param <C> the stage's context
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LineageCommand<C extends LineageAdmin>
        implements CliOperation<C, LineageCommand.Request, Integer>
{

    /** The most forms one call gives: past it, ask for one record. */
    public static final int MAX_FORMS = 1_000;

    /** The operation's name, as reads under a grant are recorded. */
    public static final String NAME = "lineage";

    /**
     * What is asked.
     *
     * @param itemId    the item
     * @param seq       one of its records; null for the whole item
     * @param caseId    the debug case
     * @param tier      the tier: 1 or 2
     * @param publicKey the key to seal to, PEM
     */
    public record Request(UUID itemId, Long seq, UUID caseId, int tier,
            Given<byte[]> publicKey)
    {
    }

    /** Creates the command. */
    public LineageCommand()
    {
    }

    @Override
    public String name()
    {
        return NAME;
    }

    @Override
    public Permission permission()
    {
        return Permission.PHI_DEBUG;
    }

    @Override
    public Lockbox lockbox()
    {
        return Lockbox.ASKS;
    }

    @Override
    public Kind kind()
    {
        return Kind.SEALED;
    }

    @Override
    public String usage()
    {
        return """
                lineage --item-id <id> [--seq <n>] --case-id <id>
                        --tier <1|2> < operator-public.pem
                    The control API's alone, under a debug grant
                    (DEBUG-ACCESS.md §8.1): the stage's forms of an item,
                    each generation, at tier 1 (codes only) or tier 2 (as
                    stored), each sealed to the caller's key.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("item-id", "seq", "case-id", "tier");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        String tier = arguments.required("tier");
        if (!"1".equals(tier) && !"2".equals(tier))
        {
            throw new AdminArgs.UsageException("--tier must be 1 or 2");
        }
        UUID caseId;
        try
        {
            caseId = UUID.fromString(arguments.required("case-id"));
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("--case-id must be a UUID");
        }
        return new Request(FailureCommands.itemId(
                arguments.required("item-id")),
                arguments.option("seq").map(FailureCommands::seq)
                        .orElse(null), caseId, Integer.parseInt(tier),
                () -> FailureCommands.input(
                        arguments.input(context::reasonInput),
                        ExportSealer.MAX_KEY_BYTES, "public key"));
    }

    /**
     * Seals each form, then the index, to the sink.
     *
     * @return how many forms were given
     * @throws Refusal               if no grant lets the read
     * @throws AdminArgs.UsageException outside the control API, or for too
     *                               many forms
     */
    @Override
    public Integer run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.ITEM_ID, request.itemId());
        if (request.seq() != null)
        {
            audit.add(Attr.SEQ, request.seq());
        }
        audit.add(Attr.CASE_ID, request.caseId());
        audit.add(Attr.TIER, request.tier());
        DebugGrants grants = invocation.debugGrants().orElseThrow(() ->
                new AdminArgs.UsageException("The lineage is read through"
                        + " the control API, under a debug grant"));
        DebugGrants.Access access = grants.access(request.caseId(),
                invocation.principal(), request.tier(), context.stage(),
                request.itemId(), request.seq()).orElseThrow(() ->
                        new Refusal(403, "no-active-grant", "No active"
                                + " grant of yours, of this tier or above, in"
                                + " an open case naming this stage and"
                                + " covering this item"));
        audit.add(Attr.GRANT_ID, access.grantId());
        LockboxAdmin.refuseHeld(context, audit, request.itemId(),
                request.seq());
        ExportSealer sealer = new ExportSealer(request.publicKey().get());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        List<LineageAdmin.Form> forms = context.forms(request.itemId(),
                request.seq());
        if (forms.size() > MAX_FORMS)
        {
            throw new AdminArgs.UsageException("The item has more than "
                    + MAX_FORMS + " forms here: ask for one record (seq)");
        }
        List<Map<String, Object>> index = new ArrayList<>();
        long bytes = 0;
        int part = 0;
        for (LineageAdmin.Form form : forms)
        {
            access.read(NAME, request.itemId(), form.seq());
            byte[] content = context.content(request.itemId(), form);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("part", ++part);
            entry.put("kind", form.kind());
            entry.putAll(form.about());
            byte[] json;
            try
            {
                bytes += content.length;
                json = part(form, entry, content, request.tier());
            }
            finally
            {
                Arrays.fill(content, (byte) 0);
            }
            try
            {
                invocation.sink().sealed(sealer.seal(json));
            }
            finally
            {
                Arrays.fill(json, (byte) 0);
            }
            index.add(entry);
        }
        Map<String, Object> last = new LinkedHashMap<>();
        last.put("stage", context.stage());
        last.put("itemId", request.itemId().toString());
        last.put("seq", request.seq());
        last.put("caseId", request.caseId().toString());
        last.put("grantId", access.grantId().toString());
        last.put("tier", request.tier());
        last.put("forms", index);
        last.put("failures", failures(context, request));
        byte[] json = JSONObjectUtils.toJSONString(last)
                .getBytes(StandardCharsets.UTF_8);
        invocation.sink().sealed(sealer.seal(json));
        audit.add(Attr.COUNT, forms.size());
        audit.add(Attr.BYTES, bytes);
        return forms.size();
    }

    /**
     * A form's part: what it is, and its content at the tier. At tier 1 a
     * format with no codes rule gives none, and says so, as does a form
     * that can't be read as its format (a landed item that isn't
     * well-formed, say): the other forms are still given.
     *
     * @param form    the form
     * @param entry   what it is, as the index lists it; gains the tier 1
     *                counts
     * @param content its content, as stored
     * @param tier    the tier
     * @return the part, as JSON, which the caller wipes
     */
    private static byte[] part(LineageAdmin.Form form,
            Map<String, Object> entry, byte[] content, int tier)
    {
        Map<String, Object> part = new LinkedHashMap<>(entry);
        if (tier == 1)
        {
            TierOneView view;
            try
            {
                view = TierOneView.of(content);
            }
            catch (IllegalStateException unreadable)
            {
                entry.put("view", "withheld");
                entry.put("shown", 0L);
                entry.put("masked", 0L);
                part.putAll(entry);
                // The message names the format, never a value.
                part.put("withheld", unreadable.getMessage()
                        + ": tier 2 shows it as stored");
                return JSONObjectUtils.toJSONString(part)
                        .getBytes(StandardCharsets.UTF_8);
            }
            entry.put("view", view.refused() ? "withheld" : view.format());
            entry.put("shown", view.shown());
            entry.put("masked", view.masked());
            entry.put("restricted", view.restricted());
            part.putAll(entry);
            if (view.refused())
            {
                part.put("withheld", "This format has no tier 1 rule:"
                        + " tier 2 shows it");
            }
            else
            {
                part.put("content", new String(view.content(),
                        StandardCharsets.UTF_8));
                Arrays.fill(view.content(), (byte) 0);
            }
        }
        else
        {
            part.put("encoding", "base64");
            part.put("content", Base64.getEncoder().encodeToString(content));
        }
        return JSONObjectUtils.toJSONString(part)
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The item's failures at the stage, by number, state and code: no
     * reason, which {@code export} gives under {@code phi.export}.
     *
     * @param context the stage
     * @param request what is asked
     * @return them
     * @throws Exception if the fail store can't be read
     */
    private static List<Map<String, Object>> failures(LineageAdmin context,
            Request request) throws Exception
    {
        List<Map<String, Object>> answer = new ArrayList<>();
        for (FailureStore.Listed listed
                : context.failures().listItem(request.itemId()))
        {
            FailureStore.Failure failure = listed.stored().failure();
            if (request.seq() != null && failure.seq() != request.seq())
            {
                continue;
            }
            Map<String, Object> each = new LinkedHashMap<>();
            each.put("seq", failure.seq());
            each.put("state", listed.stored().state().toString());
            each.put("errorCode", failure.errorCode());
            each.put("version", failure.version());
            each.put("lineage", failure.lineage() == null ? null
                    : failure.lineage().toString());
            each.put("failedAt", listed.failedAt() == null ? null
                    : listed.failedAt().toString());
            answer.add(each);
        }
        return answer;
    }

    /**
     * Prints nothing more: the sealed parts went to the sink.
     *
     * @param result the number of forms
     * @param out    unused
     */
    @Override
    public void print(Integer result, PrintStream out)
    {
    }
}
