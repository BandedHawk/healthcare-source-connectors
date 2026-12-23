/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The pipeline's security label setting, {@code sdh.labels}
 * (DS4P-TAGGING.md §5.1), read alike by split, convert and transform: for
 * each intake, its declaration and labels, and its facilities'.
 *
 * <p>It is read from the settings as names and values, as the compliance
 * profile reads them ({@code sdh.labels.intakes.<intake>.policy[0]}), and
 * every setting under {@code sdh.labels.} must be one this class knows:
 * an unknown name, an unknown code or a facility told neither by
 * organization nor by prefix is malformed, which refuses start under any
 * profile ({@code labels-codes}). Messages name settings, never values.
 *
 * @param intakes each intake's labels, by the intake's name as landing
 *                names it
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record LabelSettings(SortedMap<String, IntakeLabels> intakes)
{

    /** The setting's prefix. */
    public static final String PREFIX = "sdh.labels.";

    /** The intakes' prefix. */
    public static final String INTAKES = PREFIX + "intakes.";

    /** The longest reason, as for a waiver's. */
    public static final int MAX_REASON = 200;

    /**
     * The settings that name a stage's intake, the first set winning: the
     * landing intake the splitter reads ({@code sdh.landing.intake}), else
     * the pipeline's name, which the reference deployment makes the same.
     */
    public static final List<String> STAGE_INTAKE =
            List.of("sdh.landing.intake", "sdh.telemetry.pipeline");

    /** No labels configured. */
    public static final LabelSettings NONE =
            new LabelSettings(new TreeMap<>());

    /** An intake's setting: the intake's name, and the rest. */
    private static final Pattern INTAKE = Pattern.compile(
            Pattern.quote(INTAKES) + "([^.\\[\\]]+)\\.(.+)");

    /** A facility's setting: its index, and the rest. */
    private static final Pattern FACILITY = Pattern.compile(
            "facilities\\[(\\d+)\\]\\.(.+)");

    /** A list's setting: its name, and an index if any. */
    private static final Pattern LIST = Pattern.compile(
            "(sensitivity|policy|handling)(?:\\[\\d+\\])?");

    /**
     * Keeps the intakes sorted and unchangeable.
     *
     * @param intakes as in the record, above
     */
    public LabelSettings
    {
        intakes = Collections.unmodifiableSortedMap(new TreeMap<>(intakes));
    }

    /**
     * What reading the setting found.
     *
     * @param settings  the labels, as far as they could be read
     * @param malformed the settings that are malformed, by name, never
     *                  their values: if any, the stage must not start
     */
    public record Parsed(LabelSettings settings, List<String> malformed)
    {

        /**
         * Keeps the list unchangeable.
         *
         * @param settings  as in the record, above
         * @param malformed as in the record, above
         */
        public Parsed
        {
            malformed = List.copyOf(malformed);
        }
    }

    /**
     * Reads the setting from a process's settings.
     *
     * @param settings the settings, by canonical name; others than
     *                 {@code sdh.labels.} are ignored
     * @return the labels and what is malformed
     */
    public static Parsed parse(Map<String, String> settings)
    {
        SortedMap<String, Draft> intakes = new TreeMap<>();
        Set<String> malformed = new LinkedHashSet<>();
        for (Map.Entry<String, String> entry : new TreeMap<>(settings)
                .entrySet())
        {
            String name = entry.getKey();
            if (!name.startsWith(PREFIX))
            {
                continue;
            }
            String value = entry.getValue() == null ? ""
                    : entry.getValue().strip();
            Matcher intake = INTAKE.matcher(name);
            if (!intake.matches())
            {
                malformed.add(name);
                continue;
            }
            Draft draft = intakes.computeIfAbsent(intake.group(1),
                    each -> new Draft(INTAKES + each));
            Matcher facility = FACILITY.matcher(intake.group(2));
            if (facility.matches())
            {
                int index = Integer.parseInt(facility.group(1));
                Draft at = draft.facilities.computeIfAbsent(index,
                        each -> new Draft(draft.base + ".facilities["
                                + each + "]"));
                at.set(facility.group(2), value, true, malformed);
            }
            else
            {
                draft.set(intake.group(2), value, false, malformed);
            }
        }
        SortedMap<String, IntakeLabels> read = new TreeMap<>();
        intakes.forEach((name, draft) ->
                read.put(name, draft.intake(malformed)));
        return new Parsed(new LabelSettings(read), new ArrayList<>(
                malformed));
    }

    /**
     * Whether any intake or facility has labels.
     *
     * @return true if one does
     */
    public boolean any()
    {
        return entries().values().stream()
                .flatMap(each -> each.values().stream())
                .anyMatch(Labels::labelled);
    }

    /**
     * An intake's own labels.
     *
     * @param name the intake's name; null for none
     * @return its labels; {@link Labels#NONE} if it has none
     */
    public Labels intake(String name)
    {
        IntakeLabels found = name == null ? null : intakes.get(name);
        return found == null ? Labels.NONE : found.labels();
    }

    /**
     * The intake a stage's records come through, whose labels apply to
     * them: a pipeline is one intake (DEPLOYMENT.md), named by the first
     * of {@link #STAGE_INTAKE} that is set.
     *
     * @param settings the stage's settings, by canonical name
     * @return the intake's name; null if none is set
     */
    public static String stageIntake(Map<String, String> settings)
    {
        for (String name : STAGE_INTAKE)
        {
            String value = settings.get(name);
            if (value != null && !value.isBlank())
            {
                return value.strip();
            }
        }
        return null;
    }

    /**
     * Every intake's labels and its facilities', as the ledger keeps them:
     * by intake, then by facility key ({@link Facility#key}), the intake's
     * own under the empty key.
     *
     * @return them
     */
    public SortedMap<String, SortedMap<String, Labels>> entries()
    {
        SortedMap<String, SortedMap<String, Labels>> entries =
                new TreeMap<>();
        intakes.forEach((name, intake) ->
        {
            SortedMap<String, Labels> each = new TreeMap<>();
            each.put("", intake.labels());
            intake.facilities().forEach(facility ->
                    each.put(facility.key(), facility.labels()));
            entries.put(name, each);
        });
        return entries;
    }

    /**
     * A digest of the labels in force, reasons left out: two stages with
     * the same one treat every intake alike.
     *
     * @return SHA-256, in hex
     */
    public String digest()
    {
        StringBuilder text = new StringBuilder();
        entries().forEach((intake, each) ->
        {
            text.append(intake).append('\n');
            each.forEach((key, labels) -> text.append(key).append('\t')
                    .append(labels.codes()).append('\n'));
        });
        try
        {
            return HexFormat.of().formatHex(MessageDigest
                    .getInstance("SHA-256")
                    .digest(text.toString().getBytes(UTF_8)));
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException(missing);
        }
    }

    /**
     * What these settings declare Part 2 for one intake, as a reader gives
     * them to {@code QueueReader.Builder.part2Sources} (LOCKBOX.md
     * §6.4a): whether the intake is, and the digests of its prefix
     * facilities that are, as the rows' {@code facility} column holds
     * them. An organization facility isn't on the row, so it isn't here:
     * its records need a reprocess (DS4P-TAGGING.md §5.8).
     *
     * @param intake the intake's name, as landing names it
     * @return what is declared Part 2; nothing for an intake not set
     */
    public Part2Sources part2Sources(String intake)
    {
        IntakeLabels labels = intakes.get(intake);
        if (labels == null)
        {
            return new Part2Sources(false, List.of());
        }
        List<String> facilities = new ArrayList<>();
        for (Facility facility : labels.facilities())
        {
            if (facility.prefix() != null
                    && facility.labels().declared() == Declaration.PART2)
            {
                facilities.add(facility.digest());
            }
        }
        return new Part2Sources(
                labels.labels().declared() == Declaration.PART2,
                facilities);
    }

    /**
     * What an intake's settings declare Part 2.
     *
     * @param intake     whether the intake is
     * @param facilities the digests of its prefix facilities that are
     */
    public record Part2Sources(boolean intake, List<String> facilities)
    {

        /**
         * Keeps the facilities unchangeable.
         *
         * @param intake     as in the record, above
         * @param facilities as in the record, above
         */
        public Part2Sources
        {
            facilities = List.copyOf(facilities);
        }
    }

    /**
     * The settings an intake or facility declared {@code part2} lacks
     * ({@code labels-part2}): {@code 42CFRPart2}, {@code NORDSCLCD} (or
     * {@code NORDSCLCDS}), or confidentiality of at least {@code R}. A
     * facility's labels count with its intake's.
     *
     * @return the settings, by name
     */
    public List<String> part2Gaps()
    {
        return gaps(Declaration.PART2, (labels, base) ->
        {
            List<String> gaps = new ArrayList<>();
            if (!labels.policy().contains(LabelCodes.PART2))
            {
                gaps.add(base + ".policy");
            }
            if (labels.handling().stream().noneMatch(
                    LabelCodes::noRedisclosure))
            {
                gaps.add(base + ".handling");
            }
            restricted(labels, base, gaps);
            return gaps;
        });
    }

    /**
     * The settings an intake or facility declared {@code specialty} lacks
     * ({@code labels-specialty}): a sensitivity code, or confidentiality
     * of at least {@code R}. A facility's labels count with its intake's.
     *
     * @return the settings, by name
     */
    public List<String> specialtyGaps()
    {
        return gaps(Declaration.SPECIALTY, (labels, base) ->
        {
            List<String> gaps = new ArrayList<>();
            if (labels.sensitivity().isEmpty())
            {
                gaps.add(base + ".sensitivity");
            }
            restricted(labels, base, gaps);
            return gaps;
        });
    }

    /**
     * The reasons missing ({@code labels-reason}): every intake or
     * facility with labels of its own must give one.
     *
     * @return the settings, by name
     */
    public List<String> missingReasons()
    {
        List<String> missing = new ArrayList<>();
        intakes.forEach((name, intake) ->
        {
            String base = INTAKES + name;
            if (intake.labels().labelled() && intake.labels().reason() == null)
            {
                missing.add(base + ".reason");
            }
            List<Facility> facilities = intake.facilities();
            for (int i = 0; i < facilities.size(); i++)
            {
                Labels labels = facilities.get(i).labels();
                if (labels.labelled() && labels.reason() == null)
                {
                    missing.add(base + ".facilities[" + i + "].reason");
                }
            }
        });
        return missing;
    }

    /**
     * Labels with more added, by the floor's rule (DS4P-TAGGING.md T2):
     * the stronger declaration, the more restrictive confidentiality, the
     * codes of both.
     *
     * @param labels the labels
     * @param more   what is added
     * @return both together, with the reason of {@code more} if it has one
     */
    public static Labels combined(Labels labels, Labels more)
    {
        SortedSet<String> sensitivity = new TreeSet<>(labels.sensitivity());
        sensitivity.addAll(more.sensitivity());
        SortedSet<String> policy = new TreeSet<>(labels.policy());
        policy.addAll(more.policy());
        SortedSet<String> handling = new TreeSet<>(labels.handling());
        handling.addAll(more.handling());
        return new Labels(
                labels.declared().compareTo(more.declared()) >= 0
                        ? labels.declared() : more.declared(),
                LabelCodes.rank(labels.confidentiality())
                        >= LabelCodes.rank(more.confidentiality())
                        ? labels.confidentiality() : more.confidentiality(),
                sensitivity, policy, handling,
                more.reason() != null ? more.reason() : labels.reason());
    }

    /**
     * Adds the confidentiality setting to the gaps if it is less than
     * {@code R}.
     *
     * @param labels the labels
     * @param base   their settings' prefix
     * @param gaps   where it is added
     */
    private static void restricted(Labels labels, String base,
            List<String> gaps)
    {
        if (LabelCodes.rank(labels.confidentiality())
                < LabelCodes.rank(LabelCodes.RESTRICTED))
        {
            gaps.add(base + ".confidentiality");
        }
    }

    /**
     * The gaps of every intake or facility with a declaration.
     *
     * @param declaration the declaration
     * @param check       what an intake's or facility's labels lack,
     *                    given them and their settings' prefix
     * @return the settings, by name
     */
    private List<String> gaps(Declaration declaration,
            BiFunction<Labels, String, List<String>> check)
    {
        List<String> gaps = new ArrayList<>();
        intakes.forEach((name, intake) ->
        {
            String base = INTAKES + name;
            if (intake.labels().declared() == declaration)
            {
                gaps.addAll(check.apply(intake.labels(), base));
            }
            List<Facility> facilities = intake.facilities();
            for (int i = 0; i < facilities.size(); i++)
            {
                Labels labels = facilities.get(i).labels();
                if (labels.declared() == declaration)
                {
                    gaps.addAll(check.apply(combined(intake.labels(),
                            labels), base + ".facilities[" + i + "]"));
                }
            }
        });
        return gaps;
    }

    /**
     * An intake's or facility's settings as they are read.
     *
     * @author Jonas Barnett
     * @since 0.1.0
     */
    private static final class Draft
    {

        /** Its settings' prefix. */
        private final String base;

        /** Its declaration; null if unset. */
        private Declaration declared;

        /** Its confidentiality; null if unset. */
        private String confidentiality;

        /** Its sensitivity codes. */
        private final SortedSet<String> sensitivity = new TreeSet<>();

        /** Its policy codes. */
        private final SortedSet<String> policy = new TreeSet<>();

        /** Its handling codes. */
        private final SortedSet<String> handling = new TreeSet<>();

        /** Its reason; null if unset. */
        private String reason;

        /** A facility's organization identifier's system; null if unset. */
        private String system;

        /** A facility's organization identifier's value; null if unset. */
        private String value;

        /** A facility's landing prefix; null if unset. */
        private String prefix;

        /** An intake's facilities, by index. */
        private final SortedMap<Integer, Draft> facilities = new TreeMap<>();

        /**
         * Starts a draft.
         *
         * @param base its settings' prefix
         */
        Draft(String base)
        {
            this.base = base;
        }

        /**
         * Takes one setting.
         *
         * @param rest      the setting's name after the prefix
         * @param text      its value, stripped
         * @param facility  whether this is a facility's
         * @param malformed where a malformed setting's name is added
         */
        void set(String rest, String text, boolean facility,
                Set<String> malformed)
        {
            String name = base + "." + rest;
            Matcher list = LIST.matcher(rest);
            if (list.matches())
            {
                String field = list.group(1);
                Predicate<String> known = switch (field)
                {
                    case "sensitivity" -> LabelCodes::sensitivity;
                    case "policy" -> LabelCodes::policy;
                    default -> LabelCodes::handling;
                };
                SortedSet<String> codes = switch (field)
                {
                    case "sensitivity" -> sensitivity;
                    case "policy" -> policy;
                    default -> handling;
                };
                for (String code : text.split(","))
                {
                    String each = code.strip();
                    if (each.isEmpty())
                    {
                        continue;
                    }
                    if (!known.test(each))
                    {
                        malformed.add(base + "." + field);
                    }
                    else
                    {
                        codes.add(each);
                    }
                }
                return;
            }
            if (text.isEmpty())
            {
                return;
            }
            switch (rest)
            {
                case "declared" -> declared = Declaration.parse(text)
                        .orElseGet(() ->
                        {
                            malformed.add(name);
                            return null;
                        });
                case "confidentiality" ->
                {
                    if (LabelCodes.confidentiality(text))
                    {
                        confidentiality = text;
                    }
                    else
                    {
                        malformed.add(name);
                    }
                }
                case "reason" ->
                {
                    if (text.length() > MAX_REASON || text.chars()
                            .anyMatch(Character::isISOControl))
                    {
                        malformed.add(name);
                    }
                    else
                    {
                        reason = text;
                    }
                }
                default ->
                {
                    if (facility && rest.equals("organization.system"))
                    {
                        system = text;
                    }
                    else if (facility && rest.equals("organization.value"))
                    {
                        value = text;
                    }
                    else if (facility && rest.equals("prefix"))
                    {
                        prefix = text;
                    }
                    else
                    {
                        malformed.add(name);
                    }
                }
            }
        }

        /**
         * The labels read.
         *
         * @return them
         */
        Labels labels()
        {
            return new Labels(declared == null ? Declaration.NONE : declared,
                    confidentiality, sensitivity, policy, handling, reason);
        }

        /**
         * The intake read, with its facilities: a facility told neither
         * or both ways, by half an organization identifier, or the same
         * way as another, is malformed and left out.
         *
         * @param malformed where a malformed setting's name is added
         * @return the intake
         */
        IntakeLabels intake(Set<String> malformed)
        {
            List<Facility> read = new ArrayList<>();
            Set<String> keys = new HashSet<>();
            facilities.values().forEach(draft ->
            {
                boolean organization = draft.system != null
                        || draft.value != null;
                if (organization && (draft.system == null
                        || draft.value == null))
                {
                    malformed.add(draft.base + ".organization");
                    return;
                }
                if (organization == (draft.prefix != null))
                {
                    malformed.add(draft.base);
                    return;
                }
                Facility facility = new Facility(draft.system, draft.value,
                        draft.prefix, draft.labels());
                if (!keys.add(facility.key()))
                {
                    malformed.add(base + ".facilities");
                    return;
                }
                read.add(facility);
            });
            // An item matches one prefix at most (DS4P-TAGGING.md §5.2):
            // one starting another would leave which applies unclear.
            for (Facility one : read)
            {
                for (Facility other : read)
                {
                    if (one != other && one.prefix() != null
                            && other.prefix() != null
                            && other.prefix().startsWith(one.prefix()))
                    {
                        malformed.add(base + ".facilities");
                    }
                }
            }
            return new IntakeLabels(labels(), read);
        }
    }
}
