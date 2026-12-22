/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * A stage whose forms of an item make its slice of the lineage bundle
 * (DEBUG-ACCESS.md §8.1, build step DA6): what the stage holds of the item,
 * every generation of it, with the links between them and the versions
 * that made each. Each stage gives its own slice, under the same grant;
 * the split stage's begins with the item as landed.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface LineageAdmin extends FailureAdmin
{

    /** A form's kind: the item as landed. */
    String LANDED = "landed";

    /** A form's kind: a record the stage made and stored. */
    String OUTPUT = "output";

    /**
     * A form's kind: a record that failed at the stage, stored as it came,
     * which is what failed.
     */
    String FAILED_INPUT = "failed-input";

    /**
     * One form of the item the stage holds.
     *
     * @param kind    {@link #LANDED}, {@link #OUTPUT} or
     *                {@link #FAILED_INPUT}
     * @param seq     its record's number; null for the item as landed
     * @param about   what it is, with no value: its record ID, format,
     *                length, version, lineage and links, as an answer
     * @param locator where the stage reads it from; never answered
     */
    record Form(String kind, Long seq, Map<String, Object> about,
            Object locator)
    {
    }

    /**
     * The stage's forms of an item, without their content.
     *
     * @param itemId the item
     * @param seq    one of its records; null for all, and the item as
     *               landed where the stage holds it
     * @return the forms, in the order stored
     * @throws Exception if the stage's tables can't be read
     */
    List<Form> forms(UUID itemId, Long seq) throws Exception;

    /**
     * A form's content, decrypted, through an audited reader.
     *
     * @param itemId the item
     * @param form   one of its forms
     * @return the content, which the caller wipes
     * @throws Exception if it can't be read
     */
    byte[] content(UUID itemId, Form form) throws Exception;

    /**
     * What a stored row is, as a form's {@code about}: no value of the
     * record, only its place, kind, versions and links.
     *
     * @param row the row
     * @return the answer
     */
    static Map<String, Object> about(CommittedRecords.Row row)
    {
        Map<String, Object> about = new LinkedHashMap<>();
        about.put("recordId", row.recordId());
        about.put("seq", row.seq());
        about.put("format", row.format());
        about.put("contentType", row.contentType());
        about.put("bytes", row.plaintextLength());
        about.put("mapping", row.mapping());
        about.put("stageVersion", row.stageVersion());
        about.put("errorCode", row.errorCode());
        about.put("errorAt", row.errorAt() == null ? null
                : row.errorAt().toString());
        about.put("lineage", row.lineage() == null ? null
                : row.lineage().toString());
        about.put("cause", row.cause());
        about.put("runId", row.runId());
        about.put("correctionOf", row.correctionOf());
        about.put("confidentiality", row.confidentiality());
        about.put("policy", row.policy().isEmpty() ? null
                : String.join(",", row.policy()));
        // A digest, never the prefix (DS4P-TAGGING.md §5.2).
        about.put("facility", row.facility());
        about.put("sourceOffset", row.sourceOffset());
        about.put("sourceLength", row.sourceLength());
        about.put("ingestedDate", row.ingestedDate() == null ? null
                : row.ingestedDate().toString());
        about.put("landedAt", row.landedAt() == null ? null
                : row.landedAt().toString());
        about.put("itemSha256", row.itemSha256());
        return about;
    }
}
