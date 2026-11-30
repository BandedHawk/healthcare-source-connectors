/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.table;

import static org.apache.iceberg.types.Types.NestedField.required;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.types.Types;

/**
 * The layout of a record stage's patient index (design §11.4): beside a
 * sink of FHIR records, such as gold, one row for each patient identifier
 * a record names, so the patient lookup reads only the records naming a
 * patient, not every record. No identifier is stored: each row holds a
 * keyed hash of one, made with the pipeline's ID key, which says nothing
 * without that key.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class PatientIndexTable
{

    /** What a sink's name is followed by to name its index. */
    public static final String SUFFIX = "_patients";

    /**
     * The keyed hash of an identifier: of its system and value, or of its
     * value alone, each a row of its own, in base32.
     */
    public static final String PATIENT_KEY = "patient_key";

    /** The record's item. */
    public static final String ITEM_ID = RecordsTable.ITEM_ID;

    /** The record's number in its item. */
    public static final String SEQ = RecordsTable.SEQ;

    /** The record's ID. */
    public static final String RECORD_ID = RecordsTable.RECORD_ID;

    /**
     * When the record's rows were written: the day the sink holds it in,
     * so retention removes the record's index rows with it.
     */
    public static final String INGESTED_AT = RecordsTable.INGESTED_AT;

    /**
     * The table property saying from when the index holds every record the
     * sink holds: when the index was made, or the start of the earliest
     * span an operator indexed to it after (DESIGN.md §11.4).
     */
    public static final String INDEXED_FROM = "sdh.patient-index.indexed-from";

    /** The table's columns, with their Iceberg field ids. */
    public static final Schema SCHEMA = new Schema(
            required(1, PATIENT_KEY, Types.StringType.get(),
                    "keyed hash of a patient identifier"),
            required(2, ITEM_ID, Types.UUIDType.get()),
            required(3, SEQ, Types.LongType.get()),
            required(4, RECORD_ID, Types.StringType.get()),
            required(5, INGESTED_AT, Types.TimestampType.withZone()));

    /** The partitioning: by the day the record was written, as the sink. */
    public static final PartitionSpec SPEC =
            PartitionSpec.builderFor(SCHEMA).day(INGESTED_AT).build();

    /**
     * The sort order: by key, so compacted files each hold a range of keys
     * and a lookup opens few.
     */
    public static final SortOrder SORT_ORDER = SortOrder.builderFor(SCHEMA)
            .asc(PATIENT_KEY)
            .build();

    /** Not instantiated: this class only holds constants. */
    private PatientIndexTable()
    {
    }
}
