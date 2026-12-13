/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.landing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link Replacing} and {@link RecordRef}: the three forms a
 * producer names what an item replaces in (STAGES.md §15.9).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ReplacingTest
{

    /** An earlier item. */
    static final UUID EARLIER =
            UUID.fromString("0190a3c4-1111-7000-8000-000000000001");

    /** Another earlier item. */
    static final UUID OTHER =
            UUID.fromString("0190a3c4-2222-7000-8000-000000000002");

    /** Creates the tests; JUnit runs each test on a new instance. */
    ReplacingTest()
    {
    }

    /** A bare item ID names a whole item, and no document. */
    @Test
    void anItemIdNamesAWholeItem()
    {
        Replacing replacing = Replacing.parse(" " + EARLIER + "\n");
        assertThat(replacing.item()).isEqualTo(EARLIER);
        assertThat(replacing.records()).isEmpty();
        assertThat(replacing.recordsText()).isNull();
    }

    /**
     * {@code <itemId>:<seq>} names the earlier document the item's one
     * document, number 0, replaces, and no whole item.
     */
    @Test
    void anItemAndNumberNamesTheOneDocument()
    {
        Replacing replacing = Replacing.parse(EARLIER + ":41");
        assertThat(replacing.item()).isNull();
        assertThat(replacing.records())
                .containsExactly(Map.entry(0L,
                        new RecordRef(EARLIER, 41)));
        assertThat(replacing.items()).containsExactly(EARLIER);
    }

    /**
     * A line per document names, by its number in the item, the earlier
     * document it replaces, of any earlier item; comments and blank lines
     * are left out, and what is kept reads back the same.
     */
    @Test
    void aLinePerDocumentNamesEach()
    {
        Replacing replacing = Replacing.parse("# resend of 3 failures\n"
                + "0 " + EARLIER + ":41\r\n\n"
                + "2\t" + OTHER + ":63\n"
                + "1 " + EARLIER + ":97\n");
        assertThat(replacing.item()).isNull();
        assertThat(replacing.records()).containsExactly(
                Map.entry(0L, new RecordRef(EARLIER, 41)),
                Map.entry(1L, new RecordRef(EARLIER, 97)),
                Map.entry(2L, new RecordRef(OTHER, 63)));
        assertThat(replacing.items()).containsExactly(EARLIER, OTHER);
        assertThat(Replacing.records(replacing.recordsText()))
                .isEqualTo(replacing.records());
    }

    /**
     * What is in no form, a number named twice, or both a whole item and
     * documents, is refused.
     */
    @Test
    void refusesWhatIsInNoForm()
    {
        assertThatThrownBy(() -> Replacing.parse("not-an-id"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Replacing.parse("0 " + EARLIER))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Replacing.parse("0 " + EARLIER + ":1\n0 "
                + EARLIER + ":2")).isInstanceOf(
                        IllegalArgumentException.class);
        assertThatThrownBy(() -> Replacing.parse("# nothing\n"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Replacing.parse(EARLIER + ":-1"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Replacing(EARLIER,
                new TreeMap<>(Map.of(0L,
                        new RecordRef(OTHER, 1)))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** A record's name reads back as written, and nothing else is one. */
    @Test
    void aRecordsNameReadsBack()
    {
        RecordRef record = new RecordRef(EARLIER, 7);
        assertThat(RecordRef.parse(record.toString())).contains(record);
        assertThat(RecordRef.parse(EARLIER + "/msg-7")).isEmpty();
        assertThat(RecordRef.parse(EARLIER + ":07")).isEmpty();
        assertThat(RecordRef.parse(null)).isEmpty();
    }
}
