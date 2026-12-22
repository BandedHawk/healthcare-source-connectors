/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.convert.Representation;
import com.sdh.healthcare.connector.core.labels.RowLabels;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import java.util.List;
import java.util.Locale;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * A transform for the library's tests: upper-cases a record's text. A
 * piece the splitter couldn't parse is stored as it came with its error,
 * a record of format {@code raw} as it came with none, and one larger than
 * {@link #MAX_BYTES} as it came, too large. A record that says
 * {@code bad} fails there; one that says {@code check} fails at line 2,
 * column 3 of the record, as a mapping's issue gives it, and one that says
 * {@code nowhere} fails with no place; one that says {@code boom} throws.
 * One that finishes its outputs ends each with {@link #FINISH} and keeps
 * whether an earlier output was given to it. One that says {@code secret}
 * is labelled V with the policy code {@code HIPAAPsyNotes}; one given a
 * floor holds it on every row ({@link #rowLabels}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class UpperTransform implements RecordTransform
{

    /** The largest record transformed. */
    static final long MAX_BYTES = 1 << 10;

    /** What made the output. */
    static final String MAPPING = "upper/1";

    /** The only version. */
    static final String VERSION = "test-build/" + MAPPING + "/0";

    /** What a finishing transform ends its outputs with. */
    static final String FINISH = " finished";

    /** The stage it runs as. */
    private final StageMessages messages;

    /** Whether it finishes its outputs. */
    private final boolean finishes;

    /** The least labels every row holds. */
    private final RowLabels floor;

    /**
     * A transform for a stage.
     *
     * @param messages the stage's messages
     */
    UpperTransform(StageMessages messages)
    {
        this(messages, false);
    }

    /**
     * A transform for a stage that may finish its outputs.
     *
     * @param messages the stage's messages
     * @param finishes whether it finishes them
     */
    UpperTransform(StageMessages messages, boolean finishes)
    {
        this(messages, finishes, RowLabels.NONE);
    }

    /**
     * A transform for a stage whose every row holds labels at least.
     *
     * @param messages the stage's messages
     * @param finishes whether it finishes its outputs
     * @param floor    the labels every row holds at least
     */
    UpperTransform(StageMessages messages, boolean finishes, RowLabels floor)
    {
        this.messages = messages;
        this.finishes = finishes;
        this.floor = floor;
    }

    @Override
    public RowLabels rowLabels(RecordInStorage input)
    {
        return floor;
    }

    @Override
    public boolean finishes()
    {
        return finishes;
    }

    /**
     * Ends the output with {@link #FINISH}; keeps {@code first} or, given an
     * earlier output, {@code after} and its provenance.
     */
    @Override
    public Finished finish(RecordInStorage input, Result.Made made,
            String digest, Finish finish)
    {
        byte[] end = FINISH.getBytes(UTF_8);
        byte[] bytes = java.util.Arrays.copyOf(made.bytes(),
                made.bytes().length + end.length);
        System.arraycopy(end, 0, bytes, made.bytes().length, end.length);
        return new Finished(bytes, finish.earlier() == null ? "first"
                : "after " + finish.earlier().provenance());
    }

    @Override
    public StageMessages messages()
    {
        return messages;
    }

    @Override
    public String version(RecordInStorage input)
    {
        return VERSION;
    }

    @Override
    public SortedSet<String> versions()
    {
        return new TreeSet<>(java.util.List.of(VERSION));
    }

    @Override
    public long maxBytes()
    {
        return MAX_BYTES;
    }

    /** The record's own type, and for a stored record its mapping. */
    @Override
    public Representation asIs(RecordInStorage input)
    {
        return new Representation(input.contentType(),
                input instanceof RecordStored stored ? stored.mapping()
                        : null);
    }

    @Override
    public Plan plan(RecordInStorage input, int attempt)
    {
        if (input instanceof RecordSplit split && split.errorCode() != null)
        {
            return new Plan.AsIs(ErrorCode.valueOf(split.errorCode()),
                    split.errorAt());
        }
        if ("raw".equals(input.format()))
        {
            return new Plan.AsIs(null, null);
        }
        if (input.plaintextLength() > MAX_BYTES)
        {
            return new Plan.AsIs(ErrorCode.CONVERT_TOO_LARGE, null);
        }
        return new Plan.Apply(input.plaintextLength() * 2);
    }

    @Override
    public Result apply(RecordInStorage input, byte[] bytes)
    {
        String text = new String(bytes, UTF_8);
        if (text.contains("boom"))
        {
            throw new IllegalStateException("a bug");
        }
        if (text.contains("check"))
        {
            // A warning before the error, as a mapping raises them.
            return Result.Failed.at(ErrorCode.TRANSFORM_CHECK_FAILED,
                    new SourcePosition(2, 3), List.of(
                            new RecordIssue(RecordIssue.Severity.WARNING,
                                    "DATE-1", new SourcePosition(1, 2)),
                            new RecordIssue(RecordIssue.Severity.ERROR,
                                    "PATIENT-5", new SourcePosition(2, 3))));
        }
        if (text.contains("warn"))
        {
            // Made with warnings, one with no place and no rule.
            return new Result.Made(text.toUpperCase(Locale.ROOT)
                    .getBytes(UTF_8), new Representation(
                            Representation.JSON, MAPPING), null, List.of(
                            new RecordIssue(RecordIssue.Severity.WARNING,
                                    "DATE-1", new SourcePosition(1, 4)),
                            new RecordIssue(RecordIssue.Severity.WARNING,
                                    null, null)));
        }
        if (text.contains("nowhere"))
        {
            return Result.Failed.at(ErrorCode.TRANSFORM_FAILED, null);
        }
        int bad = text.indexOf("bad");
        if (bad >= 0)
        {
            return new Result.Failed(ErrorCode.CONVERT_CSV_MALFORMED, bad);
        }
        // A FHIR resource already, as for the patient index: kept as it is.
        if (text.contains("\"resourceType\""))
        {
            return new Result.Made(bytes.clone(), new Representation(
                    "application/fhir+json", MAPPING), null);
        }
        if (text.contains("secret"))
        {
            return new Result.Made(text.toUpperCase(Locale.ROOT)
                    .getBytes(UTF_8), new Representation(
                            Representation.JSON, MAPPING), "V",
                    new TreeSet<>(List.of("HIPAAPsyNotes")), List.of());
        }
        // Labelled as a mapping labels its output: "restricted" in the
        // record makes it R.
        return new Result.Made(text.toUpperCase(Locale.ROOT).getBytes(UTF_8),
                new Representation(messages == StageMessages.TRANSFORM
                        ? "application/fhir+json" : Representation.JSON,
                        MAPPING), text.contains("restricted") ? "R" : null);
    }

    @Override
    public ErrorCode unexpected()
    {
        return ErrorCode.CONVERT_FAILED;
    }
}
