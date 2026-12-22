/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Replays an item's records under a debug grant (DEBUG-ACCESS.md §8.2,
 * build step DA7): the stage's code run again on each, in the control
 * API's pod, with a full trace (each rule that fired, each value read or
 * not, every issue with its text, what was made) and the stage's own
 * outcome, sealed to the caller. Nothing is committed, sent, logged or
 * counted.
 * <p>
 * Through the control API only, as the grants are kept there: the caller
 * needs {@code phi.debug} and an active tier 2 grant naming them in an
 * open case that names the stage and covers the item (or the record, with
 * {@code seq}). With an unsigned WSTL set, given after the key, the
 * replay runs that set instead, to check a fix on the real items, and the
 * grant must be a fix check's; the set's digest is audited. Signed sets
 * are still the only ones the stage runs. Each record's read is recorded
 * under the grant before it is read. Each record's trace is a sealed part
 * of its own; the last part is the index. Nothing is held: the parts go to
 * the caller as they are sealed.
 *
 * @param <C> the stage's context
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ReplayCommand<C extends ReplayAdmin>
        implements CliOperation<C, ReplayCommand.Request, Integer>
{

    /** The operation's name, as reads under a grant are recorded. */
    public static final String NAME = "replay";

    /** The tier a replay is read at: it shows every value. */
    public static final int TIER = 2;

    /** The phase whose grant may bring an unsigned set. */
    public static final String FIX_CHECK = "fix-check";

    /** The largest unsigned set taken, as a {@code .tar.gz}. */
    public static final int MAX_SET_BYTES = 8 << 20;

    /** The most records one call replays: past it, ask for one. */
    public static final int MAX_RECORDS = 100;

    /** The end of a PEM public key, after which the set starts. */
    private static final String PEM_END = "-----END PUBLIC KEY-----";

    /**
     * What is asked.
     *
     * @param itemId the item
     * @param seq    one of its records; null for the whole item
     * @param caseId the debug case
     * @param given  the key to seal to, and the unsigned set if any
     */
    public record Request(UUID itemId, Long seq, UUID caseId,
            Given<KeyAndSet> given)
    {
    }

    /**
     * What standard input gives.
     *
     * @param key the key to seal to, PEM
     * @param set the unsigned set's {@code .tar.gz}; empty for none
     */
    public record KeyAndSet(byte[] key, byte[] set)
    {
    }

    /** Creates the command. */
    public ReplayCommand()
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
                replay --item-id <id> [--seq <n>] --case-id <id>
                       < operator-public.pem [then set.tar.gz]
                    The control API's alone, under a tier 2 debug grant
                    (DEBUG-ACCESS.md §8.2): the stage's code run again on
                    an item's records with a full trace, nothing stored or
                    sent, each record's trace sealed to the caller's key.
                    With an unsigned WSTL set after the key, a fix check's
                    grant runs that set instead. A stage that maps
                    only: the transform stage.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("item-id", "seq", "case-id");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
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
                        .orElse(null), caseId,
                () -> keyAndSet(arguments.input(context::reasonInput)));
    }

    /**
     * Splits standard input into the key and the set after it.
     *
     * @param in standard input
     * @return the key, and the set's bytes; empty for none
     * @throws IOException if it can't be read
     * @throws AdminArgs.UsageException if there is no key, or the set is
     *                                  too large
     */
    public static KeyAndSet keyAndSet(InputStream in) throws IOException
    {
        byte[] input = FailureCommands.input(in,
                ExportSealer.MAX_KEY_BYTES + 1L + MAX_SET_BYTES,
                "key and set");
        String head = new String(input, 0,
                Math.min(input.length, ExportSealer.MAX_KEY_BYTES),
                StandardCharsets.ISO_8859_1);
        int end = head.indexOf(PEM_END);
        if (end < 0)
        {
            Arrays.fill(input, (byte) 0);
            throw new AdminArgs.UsageException("Give a PEM public key on"
                    + " standard input, then any unsigned set");
        }
        end += PEM_END.length();
        int start = end;
        while (start < input.length
                && (input[start] == '\n' || input[start] == '\r'))
        {
            start++;
        }
        byte[] key = Arrays.copyOfRange(input, 0, end);
        byte[] set = Arrays.copyOfRange(input, start, input.length);
        Arrays.fill(input, (byte) 0);
        if (set.length > MAX_SET_BYTES)
        {
            throw new AdminArgs.UsageException("The unsigned set is longer"
                    + " than " + MAX_SET_BYTES + " bytes");
        }
        return new KeyAndSet(key, set);
    }

    /**
     * Seals each record's trace, then the index, to the sink.
     *
     * @return how many records were replayed
     * @throws Refusal               if no grant lets the replay, the set
     *                               won't load, or another replay is
     *                               running
     * @throws AdminArgs.UsageException outside the control API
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
        audit.add(Attr.TIER, TIER);
        DebugGrants grants = invocation.debugGrants().orElseThrow(() ->
                new AdminArgs.UsageException("The replay is run through"
                        + " the control API, under a debug grant"));
        KeyAndSet given = request.given().get();
        boolean unsigned = given.set().length > 0;
        audit.add(Attr.KIND, unsigned ? "unsigned" : "own");
        DebugGrants.Access access = grants.access(request.caseId(),
                invocation.principal(), TIER, context.stage(),
                request.itemId(), request.seq(),
                unsigned ? FIX_CHECK : null).orElseThrow(() ->
                        new Refusal(403, "no-active-grant", unsigned
                                ? "No active fix check grant of yours in an"
                                        + " open case naming this stage"
                                        + " and covering this item: only"
                                        + " a fix check replays an"
                                        + " unsigned set"
                                : "No active tier 2 grant of yours in an"
                                        + " open case naming this stage"
                                        + " and covering this item"));
        audit.add(Attr.GRANT_ID, access.grantId());
        audit.add(Attr.GRANT_PHASE, access.phase());
        LockboxAdmin.refuseHeld(context, audit, request.itemId(),
                request.seq());
        ExportSealer sealer = new ExportSealer(given.key());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        Path folder = unsigned ? unpackable(given.set()) : null;
        try (ReplayAdmin.Replay replay = ready(context, folder))
        {
            audit.add(Attr.SET_DIGEST, replay.digest());
            List<Map<String, Object>> records = new ArrayList<>();
            long[] bytes = {0};
            int replayed = context.replay(request.itemId(), request.seq(),
                    replay, new ReplayAdmin.Replayed()
                    {
                        @Override
                        public void reading(long seq)
                        {
                            if (records.size() >= MAX_RECORDS)
                            {
                                throw new AdminArgs.UsageException("The"
                                        + " item has more than "
                                        + MAX_RECORDS + " records here:"
                                        + " ask for one (seq)");
                            }
                            access.read(NAME, request.itemId(), seq);
                        }

                        @Override
                        public void replayed(long seq, byte[] trace)
                                throws Exception
                        {
                            bytes[0] += trace.length;
                            invocation.sink().sealed(sealer.seal(trace));
                            Map<String, Object> entry =
                                    new LinkedHashMap<>();
                            entry.put("part", records.size() + 1);
                            entry.put("seq", seq);
                            records.add(entry);
                        }
                    });
            Map<String, Object> last = new LinkedHashMap<>();
            last.put("stage", context.stage());
            last.put("itemId", request.itemId().toString());
            last.put("seq", request.seq());
            last.put("caseId", request.caseId().toString());
            last.put("grantId", access.grantId().toString());
            last.put("phase", access.phase());
            last.put("set", replay.set());
            last.put("setDigest", replay.digest());
            last.put("own", replay.own());
            last.put("records", records);
            byte[] json = JSONObjectUtils.toJSONString(last)
                    .getBytes(StandardCharsets.UTF_8);
            invocation.sink().sealed(sealer.seal(json));
            audit.add(Attr.COUNT, replayed);
            audit.add(Attr.BYTES, bytes[0]);
            return replayed;
        }
        finally
        {
            if (folder != null)
            {
                delete(folder);
            }
        }
    }

    /**
     * Readies the replay, a refusal for what the caller can act on.
     *
     * @param context the stage
     * @param folder  where the unsigned set was written; null for the
     *                stage's own
     * @return the replay
     * @throws Refusal if the set won't load, or the replay can't run now
     */
    private static ReplayAdmin.Replay ready(ReplayAdmin context,
            Path folder)
    {
        try
        {
            return context.replayer(folder == null ? null
                    : folder.resolve("set.tar.gz"));
        }
        catch (IllegalArgumentException notLoaded)
        {
            // The message names the set's fault, never a record's value.
            throw new Refusal(422, "set-not-loaded",
                    notLoaded.getMessage());
        }
        catch (IllegalStateException cannot)
        {
            throw new Refusal(409, "replay-refused", cannot.getMessage());
        }
    }

    /**
     * Writes the unsigned set where only this process can read it.
     *
     * @param set the set's {@code .tar.gz}
     * @return the folder it is in, as {@code set.tar.gz}
     * @throws IOException if it can't be written
     */
    public static Path unpackable(byte[] set) throws IOException
    {
        Path folder = Files.createTempDirectory("replay-set-",
                PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rwx------")));
        Files.write(folder.resolve("set.tar.gz"), set);
        return folder;
    }

    /**
     * Removes the folder the unsigned set was written to.
     *
     * @param folder the folder
     */
    public static void delete(Path folder)
    {
        try
        {
            Files.deleteIfExists(folder.resolve("set.tar.gz"));
            Files.deleteIfExists(folder);
        }
        catch (IOException ignored)
        {
            // A temporary file, holding no record; the pod's own.
        }
    }

    /**
     * Prints nothing more: the sealed parts went to the sink.
     *
     * @param result how many records were replayed
     * @param out    unused
     */
    @Override
    public void print(Integer result, PrintStream out)
    {
    }
}
