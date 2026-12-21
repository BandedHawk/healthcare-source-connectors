/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Checks no stage's application narrows to test scope a library this
 * module needs at run time: a module's own declaration overrides the scope
 * it inherits, so a test scope there leaves the library out of the image,
 * and only a deployment that uses it fails, at startup (found on the
 * sandbox 2026-12-20: BouncyCastle's OCSP classes, DESIGN.md (jm)).
 */
class RuntimeDependenciesTest
{

    /** This repository's root. */
    private static final Path ROOT = Path.of("").toAbsolutePath()
            .getParent();

    /** The applications that run connector-stage, by their pom. */
    private static final List<Path> APPLICATIONS = List.of(
            ROOT.resolve("landing-connector/pom.xml"),
            ROOT.resolve("file-connector/pom.xml"),
            ROOT.resolve("convert-stage/pom.xml"),
            ROOT.getParent().resolve(
                    "healthcare-data-transformer/transform-stage/pom.xml"));

    /** The libraries connector-stage needs at run time, by artifact. */
    private static final List<String> NEEDED = List.of("bcpkix-jdk18on",
            "bcprov-jdk18on");

    /** A dependency's artifact and its scope, if any. */
    private static final Pattern DEPENDENCY = Pattern.compile(
            "<dependency>\\s*<groupId>[^<]+</groupId>\\s*"
                    + "<artifactId>([^<]+)</artifactId>(.*?)</dependency>",
            Pattern.DOTALL);

    /**
     * No application declares a needed library at test scope.
     *
     * @throws IOException if a pom can't be read
     */
    @Test
    void noApplicationNarrowsWhatTheStageNeedsAtRunTime() throws IOException
    {
        List<String> narrowed = new ArrayList<>();
        for (Path pom : APPLICATIONS)
        {
            if (!Files.exists(pom))
            {
                continue;
            }
            Matcher m = DEPENDENCY.matcher(Files.readString(pom));
            while (m.find())
            {
                if (NEEDED.contains(m.group(1))
                        && m.group(2).contains("<scope>test</scope>"))
                {
                    narrowed.add(ROOT.getParent().relativize(pom) + ": "
                            + m.group(1));
                }
            }
        }
        assertThat(narrowed).as("libraries left out of an application's "
                + "image by a test scope").isEmpty();
    }
}
