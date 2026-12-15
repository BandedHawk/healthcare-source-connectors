/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link Manifest}: what a producer's manifest may hold, and that a
 * refusal never quotes it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ManifestTest
{
    /** A SHA-256, in upper case, as a producer may give it. */
    private static final String DIGEST = "AB".repeat(32);

    /** Reads a manifest with every field, and one with only names. */
    @Test
    void readsFilesAndTheirDeclarations()
    {
        Manifest manifest = parse("""
                {"batchId": "2026-12-15.run-7", "files": [
                  {"name": "a.xml", "size": 1024, "sha256": "%s",
                   "documents": 3},
                  {"name": "sub/b.csv"}]}""".formatted(DIGEST));

        assertThat(manifest.batchId()).isEqualTo("2026-12-15.run-7");
        assertThat(manifest.files()).containsExactly(
                new Manifest.File("a.xml", 1024, DIGEST.toLowerCase(), 3L),
                new Manifest.File("sub/b.csv", -1, null, null));
    }

    /** Refuses what a manifest may not hold, quoting none of it. */
    @Test
    void refusesWhatIsNotValid()
    {
        for (String text : new String[] {"not json", "{\"files\": []}",
            "{\"batchId\": \"has space\", \"files\": []}",
            "{\"batchId\": \"b\"}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"../MRN123\"}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"/MRN123\"}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"x\"},"
                    + " {\"name\": \"x\"}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"x\","
                    + " \"size\": -1}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"x\","
                    + " \"documents\": 1.5}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\": \"x\","
                    + " \"sha256\": \"MRN123\"}]}",
            "{\"batchId\": \"b\", \"files\": [{\"name\":"
                    + " \"y.sdh-manifest\"}]}"})
        {
            assertThatThrownBy(() -> parse(text))
                    .isInstanceOf(IllegalArgumentException.class)
                    .satisfies(refused -> assertThat(refused.getMessage())
                            .doesNotContain("MRN123"));
        }
    }

    /** Names files in the manifest's own folder. */
    @Test
    void namesFilesBesideIt()
    {
        assertThat(Manifest.names("in/run.sdh-manifest")).isTrue();
        assertThat(Manifest.names("in/run.xml")).isFalse();
        assertThat(Manifest.reference("in/run.sdh-manifest", "a.xml"))
                .isEqualTo("in/a.xml");
        assertThat(Manifest.reference("run.sdh-manifest", "a.xml"))
                .isEqualTo("a.xml");
    }

    /**
     * Reads a manifest from text.
     *
     * @param text the text
     * @return the manifest
     */
    private static Manifest parse(String text)
    {
        return Manifest.parse(text.getBytes(StandardCharsets.UTF_8));
    }
}
