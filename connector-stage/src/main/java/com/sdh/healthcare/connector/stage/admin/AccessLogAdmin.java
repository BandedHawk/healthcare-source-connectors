/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * What {@code access-log} reads (ACCESS-LOG.md §6): the access subject
 * registers and the stages' audit journals. The transform stage gives it
 * for the whole pipeline; another stage has no registers to give.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface AccessLogAdmin
{

    /**
     * The stage's name, for the audit event.
     *
     * @return the name
     */
    String stage();

    /**
     * The access subject registers: split's and transform's.
     *
     * @return them; those not yet made left out
     * @throws AdminArgs.UsageException if this stage doesn't give the
     *                                  access log
     * @throws Exception                if one can't be opened
     */
    List<AccessLogView.Register> accessRegisters() throws Exception;

    /**
     * The audit journals read: this stage's and those of
     * {@code sdh.stage.access-log.journals}.
     *
     * @param archive whether their archives are searched too
     * @return them
     * @throws AdminArgs.UsageException if an archive is asked for but none
     *                                  is set
     */
    List<AccessLogView.Journal> accessJournals(boolean archive);

    /**
     * Records whom a run of the log showed, under the run's ID, so that
     * showing a patient's log is itself in the patient's log
     * (ACCESS-LOG.md §6.3).
     *
     * @param run   the run's ID, which its {@code access_log.produced}
     *              event names as its item
     * @param shown the people it showed
     * @return how many were recorded; 0 if no register is kept here
     * @throws Exception if the register can't be written
     */
    int recordShown(UUID run, List<Person> shown) throws Exception;

    /**
     * The role the buyer names accountable for the stages' handling.
     *
     * @return it; empty if not set
     */
    Optional<String> accountable();
}
