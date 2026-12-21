/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.table;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.types.Types;

/**
 * The layout of a stage's access subject register (ACCESS-LOG.md §5.1):
 * for each record the stage handles, whom it is about, so the access log
 * can name the patient of every event about a record, even after the
 * record itself is gone. One row for each key of each identifier the
 * record names; a record naming no one that can be read has one row with
 * no key. The identifiers themselves are only in {@link #SUBJECT}, sealed
 * under the register's own KEK.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessSubjectsTable
{

    /** What a stage's name is followed by to name its register. */
    public static final String SUFFIX = "_access_subjects";

    /**
     * The keyed hash of an identifier (of its system and value, or of its
     * value alone), in base32; null for a record whose subject couldn't
     * be read.
     */
    public static final String SUBJECT_KEY = "subject_key";

    /** The record's item. */
    public static final String ITEM_ID = RecordsTable.ITEM_ID;

    /** The record's number in its item. */
    public static final String SEQ = RecordsTable.SEQ;

    /** The record's ID; null if the stage didn't make one. */
    public static final String RECORD_ID = RecordsTable.RECORD_ID;

    /** The generation of the record's item, from 1. */
    public static final String GENERATION = RecordsTable.GENERATION;

    /** The stage that read the subject: {@code split} or {@code transform}. */
    public static final String STAGE = "stage";

    /**
     * Whom the record is about, as JSON, encrypted with a key derived from
     * {@link #BDK_WRAPPED} for the row's item and number, as a record's
     * chunk is; null if no one could be read.
     */
    public static final String SUBJECT = "subject";

    /** The length of the subject's JSON, in bytes; null without one. */
    public static final String SUBJECT_LENGTH = "subject_length";

    /** The batch's data key, wrapped by {@link #KEK_REF}. */
    public static final String BDK_WRAPPED = RecordsTable.BDK_WRAPPED;

    /** The KEK the data key is wrapped with. */
    public static final String KEK_REF = RecordsTable.KEK_REF;

    /**
     * The types of information the record holds, as its form names them,
     * such as {@code http://loinc.org|34133-9}: not PHI.
     */
    public static final String TYPES = "types";

    /**
     * The categories the types map to (the EHDS priority categories, or
     * {@code other}), by the stage's settings when the row was written.
     */
    public static final String CATEGORIES = "categories";

    /** The intake the record arrived through: the stage's namespace. */
    public static final String INTAKE = "intake";

    /** The record's format, such as {@code ccda}. */
    public static final String FORMAT = RecordsTable.FORMAT;

    /** When the record's item landed; null if not known. */
    public static final String LANDED_AT = RecordsTable.LANDED_AT;

    /** When the row was written: the day it is kept by. */
    public static final String WRITTEN_AT = "written_at";

    /** The table's columns, with their Iceberg field ids. */
    public static final Schema SCHEMA = new Schema(
            optional(1, SUBJECT_KEY, Types.StringType.get(),
                    "keyed hash of a patient identifier"),
            required(2, ITEM_ID, Types.UUIDType.get()),
            required(3, SEQ, Types.LongType.get()),
            optional(4, RECORD_ID, Types.StringType.get()),
            required(5, GENERATION, Types.IntegerType.get()),
            required(6, STAGE, Types.StringType.get()),
            optional(7, SUBJECT, Types.BinaryType.get(),
                    "sealed subject"),
            required(8, BDK_WRAPPED, Types.BinaryType.get()),
            required(9, KEK_REF, Types.StringType.get()),
            required(10, TYPES, Types.ListType.ofRequired(13,
                    Types.StringType.get())),
            required(11, CATEGORIES, Types.ListType.ofRequired(14,
                    Types.StringType.get())),
            optional(12, INTAKE, Types.StringType.get()),
            required(15, FORMAT, Types.StringType.get()),
            optional(16, LANDED_AT, Types.TimestampType.withZone()),
            required(17, WRITTEN_AT, Types.TimestampType.withZone()),
            optional(18, SUBJECT_LENGTH, Types.IntegerType.get()));

    /** The partitioning: by the day the row was written. */
    public static final PartitionSpec SPEC =
            PartitionSpec.builderFor(SCHEMA).day(WRITTEN_AT).build();

    /**
     * The sort order: by key, so compacted files each hold a range of keys
     * and a lookup by patient opens few.
     */
    public static final SortOrder SORT_ORDER = SortOrder.builderFor(SCHEMA)
            .asc(SUBJECT_KEY)
            .build();

    /** Not instantiated: this class only holds constants. */
    private AccessSubjectsTable()
    {
    }
}
