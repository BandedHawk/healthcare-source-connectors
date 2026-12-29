/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.interfaces.ECPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.text.ParseException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * {@code accounting-verify}: checks a closed period's signed report in the
 * audit archive, its amendments and its acknowledgement
 * (docs/PIPELINE-ACCOUNTING.md §12.2, DESIGN.md (lk)), for someone who may
 * not read the archive: the landing node reads it, with its own role. The
 * key to check with is given by who asks, not taken from the node's
 * settings, so a report signed with another key isn't taken as good.
 * <p>
 * An independent check, of a node not trusted, is still made outside it:
 * by someone who may read the archive, on their own machine.
 *
 * @param <C> what it reads from
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingVerifyCommand<C extends AccountingAdmin>
        implements CliOperation<C, AccountingVerifyCommand.Request,
                AccountingVerifyCommand.Result>
{

    /**
     * What is asked.
     *
     * @param schema the pipeline's shared control schema
     * @param period the period's name: its start
     * @param key    the accounting key's public half
     */
    public record Request(String schema, String period, ECPublicKey key)
    {
    }

    /**
     * One signed document checked.
     *
     * @param name    its name: {@code report}, {@code amendment-1} and on,
     *                or {@code acknowledgement}
     * @param sha256  its SHA-256, in hex; null if it is missing
     * @param problem what is wrong with it; null if nothing
     */
    public record Checked(String name, String sha256, String problem)
    {
    }

    /**
     * What was found.
     *
     * @param period   the period
     * @param checked  each document
     * @param standing the standing the signed report says; null if the
     *                 report isn't good
     * @param reasons  what it says isn't balanced, or was purged; empty if
     *                 it isn't good
     */
    public record Result(String period, List<Checked> checked,
            String standing, List<String> reasons)
    {

        /**
         * Whether every document is good.
         *
         * @return true if none has a problem
         */
        public boolean good()
        {
            return checked.stream().allMatch(each -> each.problem() == null);
        }
    }

    /** Creates the command. */
    public AccountingVerifyCommand()
    {
    }

    @Override
    public Permission permission()
    {
        return Permission.PIPELINE_VIEW;
    }

    @Override
    public Kind kind()
    {
        return Kind.QUERY;
    }

    @Override
    public String name()
    {
        return "accounting-verify";
    }

    @Override
    public String usage()
    {
        return """
                accounting-verify --schema <s> --period <start>
                        --public-key <base64>
                    Checks a closed period's signed report in the audit
                    archive: its SHA-256 against the period's row, and
                    its signature with --public-key, the accounting key's
                    public half (the PEM file's text between its BEGIN
                    and END lines, on one line). Then each amendment's
                    signature and place in the chain, and the
                    acknowledgement. Fails if one is missing or wrong.
                    At the landing node only. Reads only.
                """;
    }

    @Override
    public Set<String> options()
    {
        return Set.of("schema", "period", "public-key");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        String schema = AccountingCommands.schema(arguments);
        String period = arguments.option("period").orElseThrow(() ->
                new AdminArgs.UsageException("--period is needed"));
        try
        {
            period = Instant.parse(period).toString();
        }
        catch (DateTimeParseException wrong)
        {
            throw new AdminArgs.UsageException("--period must be a period's"
                    + " start, such as 2026-12-14T00:00:00Z");
        }
        String key = arguments.option("public-key").orElseThrow(() ->
                new AdminArgs.UsageException("--public-key is needed: the"
                        + " accounting key's public half"));
        try
        {
            return new Request(schema, period, (ECPublicKey) KeyFactory
                    .getInstance("EC").generatePublic(new X509EncodedKeySpec(
                            Base64.getDecoder().decode(key))));
        }
        catch (GeneralSecurityException | IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("--public-key must be a P-256"
                    + " public key (SubjectPublicKeyInfo), in base64 on one"
                    + " line");
        }
    }

    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        invocation.audit().add(Attr.STAGE, context.stage());
        invocation.audit().add(Attr.PERIOD, request.period());
        AccountingCloses.Row row = new AccountingCloses(
                context.accountingDatabase(), request.schema())
                .of(request.period())
                .filter(found -> found.digest() != null)
                .orElseThrow(() -> new AdminArgs.UsageException(
                        "The period isn't closed: it has no signed report"));
        try (AuditArchive archive = context.accountingArchive(
                request.schema()).orElseThrow(() ->
                        new AdminArgs.UsageException("No audit archive is"
                                + " set (sdh.telemetry.journal.archive)")))
        {
            Result result = check(request, row, archive);
            invocation.audit().add(Attr.OUTCOME, result.good() ? "intact"
                    : "changed");
            return result;
        }
    }

    /**
     * Checks a period's documents.
     *
     * @param request what is asked
     * @param row     the period's standing
     * @param archive the archive
     * @return what was found
     */
    private static Result check(Request request, AccountingCloses.Row row,
            AuditArchive archive)
    {
        String base = "accounting/" + request.period().replace(':', '-');
        List<Checked> checked = new ArrayList<>();
        Signed report = Signed.read(archive, base + ".jws", request.key());
        checked.add(report.checked("report", row.digest()));
        String previous = report.sha256();
        for (int number = 1; number <= row.amendments(); number++)
        {
            Signed amendment = Signed.read(archive, base + "/amendment-"
                    + number + ".jws", request.key());
            Checked found = amendment.checked("amendment-" + number, null);
            if (found.problem() == null && !(row.digest().equals(
                    amendment.says().get("reportSha256"))
                    && previous != null && previous.equals(
                            amendment.says().get("previousSha256"))))
            {
                found = new Checked(found.name(), found.sha256(),
                        "it doesn't follow the document before it");
            }
            checked.add(found);
            previous = amendment.sha256();
        }
        if (row.acknowledgementDigest() != null)
        {
            checked.add(Signed.read(archive, base + "/acknowledgement.jws",
                    request.key()).checked("acknowledgement",
                            row.acknowledgementDigest()));
        }
        boolean good = checked.getFirst().problem() == null;
        return new Result(request.period(), List.copyOf(checked),
                good ? String.valueOf(report.says().get("standing")) : null,
                good && report.says().get("reasons") instanceof List<?> said
                        ? said.stream().map(String::valueOf).toList()
                        : List.of());
    }

    /**
     * Prints each document with what is wrong with it.
     *
     * @param result what was found
     * @param out    where to
     * @throws StatusParts.Unavailable if one is missing or wrong, so the
     *                                 exit status is 1
     */
    @Override
    public void print(Result result, PrintStream out)
            throws StatusParts.Unavailable
    {
        out.println("period " + result.period());
        for (Checked each : result.checked())
        {
            out.println("  " + each.name() + ": " + (each.problem() == null
                    ? "signature good, sha256 " + each.sha256()
                    : "NOT GOOD: " + each.problem()));
        }
        if (result.standing() != null)
        {
            out.println("  the report says: " + result.standing());
            result.reasons().forEach(reason ->
                    out.println("    " + reason));
        }
        if (!result.good())
        {
            throw new StatusParts.Unavailable();
        }
    }

    /**
     * A signed document as read.
     *
     * @param sha256  its SHA-256, in hex; null if it is missing
     * @param problem what is wrong with its signature; null if nothing
     * @param says    what it says; empty if its signature isn't good
     */
    private record Signed(String sha256, String problem,
            Map<String, Object> says)
    {

        /**
         * Reads a document and checks its signature.
         *
         * @param archive the archive
         * @param name    its name there
         * @param key     the key it must be signed with
         * @return the document
         */
        static Signed read(AuditArchive archive, String name,
                ECPublicKey key)
        {
            Optional<byte[]> found = archive.readObject(name);
            if (found.isEmpty())
            {
                return new Signed(null, "it isn't in the archive", Map.of());
            }
            String sha256 = sha256Hex(found.get());
            try
            {
                JWSObject jws = JWSObject.parse(new String(found.get(),
                        StandardCharsets.US_ASCII));
                if (!JWSAlgorithm.ES256.equals(jws.getHeader().getAlgorithm())
                        || !jws.verify(new ECDSAVerifier(key)))
                {
                    return new Signed(sha256, "it isn't signed with this key",
                            Map.of());
                }
                Map<String, Object> says = jws.getPayload().toJSONObject();
                return says == null
                        ? new Signed(sha256, "it isn't a report", Map.of())
                        : new Signed(sha256, null, says);
            }
            catch (ParseException | JOSEException malformed)
            {
                return new Signed(sha256, "it isn't a signed document",
                        Map.of());
            }
        }

        /**
         * The document, checked against the digest kept of it.
         *
         * @param name     its name
         * @param expected the digest in the period's row; null if none is
         *                 kept
         * @return what was found
         */
        Checked checked(String name, String expected)
        {
            return new Checked(name, sha256, problem == null
                    && expected != null && !expected.equals(sha256)
                            ? "it isn't the one the period's row names"
                            : problem);
        }

        /**
         * Bytes' SHA-256, in hex.
         *
         * @param bytes the bytes
         * @return the digest
         */
        private static String sha256Hex(byte[] bytes)
        {
            try
            {
                return HexFormat.of().formatHex(MessageDigest.getInstance(
                        "SHA-256").digest(bytes));
            }
            catch (NoSuchAlgorithmException missing)
            {
                throw new IllegalStateException("SHA-256 is missing",
                        missing);
            }
        }
    }
}
