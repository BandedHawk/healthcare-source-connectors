/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.time.Instant;
import java.util.Set;

/**
 * {@code patients-index}: indexes the records a stage wrote in a span of
 * time in its patient index (DESIGN.md §11.4), such as those written
 * before the index was made, so the patient lookup finds them. Reads each
 * FHIR record, audited as the lookup's reads are, and writes only keyed
 * hashes of the identifiers it names; shows and audits counts only. Run
 * again over a span, it indexes the span again, which a lookup counts
 * once. When the span reaches the time the index holds every record from,
 * that time moves back to the span's start.
 *
 * @param <C> what the command reads from
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class PatientsIndexCommand<C extends PatientAdmin>
        implements CliOperation<C, PatientsIndexCommand.Request,
                PatientAdmin.Indexed>
{

    /**
     * What is asked: a span of time.
     *
     * @param from the span's start
     * @param to   its end, exclusive
     */
    public record Request(Instant from, Instant to)
    {
    }

    /** Creates the command. */
    public PatientsIndexCommand()
    {
    }

    @Override
    public Permission permission()
    {
        return Permission.DATA_ADMIN;
    }

    @Override
    public Kind kind()
    {
        return Kind.LONG;
    }

    @Override
    public String name()
    {
        return "patients-index";
    }

    @Override
    public String usage()
    {
        return """
                patients-index --from <date|instant> --to <date|instant>
                    Indexes the records written in the span in the
                    stage's patient index, so the patient lookup finds
                    them: for records written before the index was made,
                    or by a release without it. Reads every FHIR record
                    of the span (each read audited) and writes keyed
                    hashes of the patient identifiers they name, never
                    the identifiers. If the span reaches the time the
                    index holds every record from, that time moves back
                    to the span's start: index backwards from it, a span
                    at a time. Shows counts only.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("from", "to");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        return new Request(AuditCommands.time("from",
                arguments.required("from")), AuditCommands.time("to",
                        arguments.required("to")));
    }

    @Override
    public PatientAdmin.Indexed run(Request request, C context,
            Invocation invocation) throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        if (!request.to().isAfter(request.from()))
        {
            throw new AdminArgs.UsageException("--to must be after --from");
        }
        PatientAdmin.Index index = context.patientIndex().orElseThrow(() ->
                new IllegalStateException("The stage has no patient index:"
                        + " its records aren't FHIR, or it has never run"));
        PatientAdmin.Indexed indexed = index.index(request.from(),
                request.to());
        audit.add(Attr.COUNT, indexed.read());
        return indexed;
    }

    @Override
    public void print(PatientAdmin.Indexed result, PrintStream out)
    {
        out.println("records read " + result.read() + ", not FHIR "
                + result.skipped() + ", with patients "
                + result.withPatients() + "; the index holds every record"
                + " from " + result.indexedFrom());
    }
}
