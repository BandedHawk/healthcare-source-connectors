/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.table;

import com.sdh.healthcare.connector.contract.position.SourcePosition;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * An issue a stage's step raised on a record, as its row keeps it
 * ({@link RecordsTable#ISSUES}): its severity, the rule ID of the check that
 * raised it, and where it is, and nothing else. A step's message for an
 * issue could quote the record, so it is never kept; the rule ID names the
 * check, and the step's rule catalogue says what it means (a WSTL set's
 * {@code rules.json}).
 * <p>
 * A row keeps them as text ({@link #encode}): each issue as
 * {@code <severity> <rule> <line>:<column>}, the severity {@code e} or
 * {@code w}, a {@code -} for a rule or a place not given, joined by
 * {@code ;}; for example {@code w DATE-1 955:41;e PATIENT-5 14:9}. Only
 * these characters can appear: a rule ID is capitals, digits and hyphens,
 * checked here, so a row's issues can be shown at tier 0.
 *
 * @param severity whether the issue failed the record
 * @param rule     the rule ID of the check; null if it gave none
 * @param at       where the issue is, in the item; null if not known
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record RecordIssue(Severity severity, String rule, SourcePosition at)
{

    /** The most issues a row keeps; it counts them all. */
    public static final int MAX_KEPT = 256;

    /** The longest rule ID. */
    public static final int RULE_MAX_LENGTH = 40;

    /**
     * The form of a rule ID, as the Whistle runtime gives it: up to four
     * groups of capitals and digits joined by hyphens, starting with a
     * letter.
     */
    private static final Pattern RULE_FORM =
            Pattern.compile("[A-Z][A-Z0-9]*(-[A-Z0-9]+){0,3}");

    /** One issue as a row keeps it. */
    private static final Pattern KEPT = Pattern.compile(
            "([ew]) (-|[A-Z][A-Z0-9-]*) (-|([0-9]+):([0-9]+))");

    /** The form, as a failure to read one names it. */
    private static final String ISSUE_FORM =
            "<e|w> <rule|-> <line>:<column>|-, joined by ;";

    /** How serious an issue is. */
    public enum Severity
    {
        /** It failed the record. */
        ERROR,

        /** The step left out, defaulted or substituted something. */
        WARNING;

        /**
         * Gives the name used in output.
         *
         * @return {@code error} or {@code warning}
         */
        public String label()
        {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Checks the issue.
     *
     * @throws NullPointerException     if the severity is null
     * @throws IllegalArgumentException if the rule isn't a rule ID
     */
    public RecordIssue
    {
        if (severity == null)
        {
            throw new NullPointerException("severity");
        }
        if (rule != null && !isRule(rule))
        {
            throw new IllegalArgumentException(
                    "Not a rule ID (capitals, digits and hyphens)");
        }
    }

    /**
     * Tells whether text is a rule ID.
     *
     * @param text the text; may be null
     * @return true if it is one
     */
    public static boolean isRule(String text)
    {
        return text != null && text.length() <= RULE_MAX_LENGTH
                && RULE_FORM.matcher(text).matches();
    }

    /**
     * Gives issues as a row keeps them: the first {@value #MAX_KEPT}.
     *
     * @param issues the issues; null or empty gives null
     * @return the text; null if there are none
     */
    public static String encode(List<RecordIssue> issues)
    {
        if (issues == null || issues.isEmpty())
        {
            return null;
        }
        StringBuilder text = new StringBuilder(issues.size() * 20);
        int kept = 0;
        for (RecordIssue issue : issues)
        {
            if (kept++ == MAX_KEPT)
            {
                break;
            }
            if (text.length() > 0)
            {
                text.append(';');
            }
            text.append(issue.severity() == Severity.ERROR ? 'e' : 'w')
                    .append(' ').append(issue.rule() == null ? "-"
                            : issue.rule())
                    .append(' ');
            if (issue.at() == null)
            {
                text.append('-');
            }
            else
            {
                text.append(issue.at().line()).append(':')
                        .append(issue.at().column());
            }
        }
        return text.toString();
    }

    /**
     * Reads issues as a row keeps them.
     *
     * @param text the text; null or empty gives none
     * @return the issues, in order
     * @throws IllegalArgumentException if the text isn't of that form
     */
    public static List<RecordIssue> decode(String text)
    {
        List<RecordIssue> issues = new ArrayList<>();
        if (text == null || text.isEmpty())
        {
            return issues;
        }
        for (String each : text.split(";", -1))
        {
            var m = KEPT.matcher(each);
            if (!m.matches())
            {
                throw new IllegalArgumentException(
                        "Not a row's issues: " + ISSUE_FORM);
            }
            Severity severity = m.group(1).equals("e") ? Severity.ERROR
                    : Severity.WARNING;
            String rule = m.group(2).equals("-") ? null : m.group(2);
            SourcePosition at = m.group(4) == null ? null
                    : new SourcePosition(Long.parseLong(m.group(4)),
                            Integer.parseInt(m.group(5)));
            issues.add(new RecordIssue(severity, rule, at));
        }
        return issues;
    }
}
