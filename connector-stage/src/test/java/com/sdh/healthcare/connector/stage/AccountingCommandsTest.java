/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import com.sdh.healthcare.connector.core.accounting.SetDigest;
import com.sdh.healthcare.connector.stage.admin.AccountingAdmin;
import com.sdh.healthcare.connector.stage.admin.AccountingCommands;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.Operation;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the accounting commands (docs/PIPELINE-ACCOUNTING.md §10): each
 * stage keeps its own count of a period in the shared control schema, a
 * count again replaces it, and the balance reads them all back.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingCommandsTest
{
    /** The period counted. */
    private static final String DAY = "2026-12-14";

    /** The database. */
    private final DataSource database = StageTestSupport.database();

    /** The shared control schema. */
    private String schema;

    /** Two items landed in the period, each split into three records. */
    private final List<UUID> items = List.of(
            UUID.fromString("019b1c2e-0000-7000-8000-000000000001"),
            UUID.fromString("019b1c2e-0000-7000-8000-000000000002"));

    /** Makes the shared table, as the reference layout does. */
    @BeforeEach
    void table()
    {
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        new AccountingCounts(database, schema).createIfMissing();
    }

    /**
     * Landing and split keep their counts; the balance shows both, names
     * the stages not counted, and so leaves the period open; counting
     * again replaces a stage's count rather than adding one.
     *
     * @throws Exception if a command fails
     */
    @Test
    void keepsEachStagesCountAndBalancesThePeriod() throws Exception
    {
        Stage landing = new Stage("landing");
        Stage split = new Stage("split");

        String counted = run("accounting-count", landing, "--period", DAY);
        run("accounting-count", split, "--period", DAY);
        run("accounting-count", split, "--period", DAY);

        assertThat(counted).startsWith("landing: 2 in, 2 passed on");
        assertThat(new AccountingCounts(database, schema)
                .of("2026-12-14T00:00:00Z")).hasSize(2);
        String balance = run("accounting", landing, "--period", DAY);
        assertThat(balance)
                .startsWith("period 2026-12-14T00:00:00Z: OPEN")
                .contains("landing: 2 in", "split: 2 in",
                        "convert: not counted",
                        "landing -> split: 2 passed on, 2 taken in, the"
                                + " same");
        assertThat(landing.spans).singleElement().satisfies(span ->
                assertThat(span.name()).isEqualTo("2026-12-14T00:00:00Z"));
    }

    /**
     * With {@code --stages}, as a pipeline without transform sets
     * {@code sdh.accounting.stages}, the balance and the drill are over
     * those stages only: landing and split counted balance the period,
     * and the stages left out aren't named; stages out of order are
     * refused.
     *
     * @throws Exception if a command fails
     */
    @Test
    void balancesOnlyThePipelinesStages() throws Exception
    {
        Stage landing = new Stage("landing");
        Stage split = new Stage("split");
        run("accounting-count", landing, "--period", DAY);
        run("accounting-count", split, "--period", DAY);

        String balance = run("accounting", landing, "--period", DAY,
                "--stages", "landing,split");
        String periods = run("accounting-periods", landing, "--stages",
                "landing, split");
        String drill = run("accounting-drill", split, "--period", DAY,
                "--item", items.get(0).toString(), "--ticket", "DRILL-3",
                "--stages", "landing,split");

        assertThat(balance).startsWith("period 2026-12-14T00:00:00Z:"
                + " BALANCED").doesNotContain("convert");
        assertThat(periods).startsWith("2026-12-14T00:00:00Z BALANCED");
        assertThat(drill).contains("CAUGHT (balance UNEXPLAINED)");
        assertThatThrownBy(() -> run("accounting", landing, "--period", DAY,
                "--stages", "split,landing"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("--stages must start with landing");
    }

    /**
     * A drill leaves one item out of split's count and catches it lost
     * between landing and split, in the bucket the item falls in, keeping
     * nothing (the balance stays OPEN: the later stages haven't
     * counted); that bucket, listed at landing, names the item; and a
     * drill of an item the stage doesn't hold, or without a ticket, is
     * refused.
     *
     * @throws Exception if a command fails
     */
    @Test
    void drillsALostItemAndNamesItsBucket() throws Exception
    {
        Stage landing = new Stage("landing");
        Stage split = new Stage("split");
        run("accounting-count", landing, "--period", DAY);
        run("accounting-count", split, "--period", DAY);
        String lost = items.get(0).toString();
        int bucket = SetDigest.bucket(lost);

        String drill = run("accounting-drill", split, "--period", DAY,
                "--item", lost, "--ticket", "DRILL-1");
        String listed = run("accounting-bucket", landing, "--period", DAY,
                "--bucket", String.valueOf(bucket));

        assertThat(drill).startsWith("drill DRILL-1: item " + lost
                        + " left out at split, period"
                        + " 2026-12-14T00:00:00Z: CAUGHT (balance OPEN)")
                .containsPattern("expected to differ in buckets \\[.*\\b"
                        + bucket + "\\b")
                .containsPattern("landing -> split: buckets \\[.*\\b"
                        + bucket + "\\b");
        assertThat(new AccountingCounts(database, schema)
                .of("2026-12-14T00:00:00Z"))
                .allSatisfy(count -> assertThat(count.in()).isEqualTo(2));
        assertThat(listed).contains("landing in " + lost,
                "landing out " + lost);
        assertThatThrownBy(() -> run("accounting-drill", split, "--period",
                DAY, "--item", "019b1c2e-0000-7000-8000-0000000000ff",
                "--ticket", "DRILL-2"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("holds no such item");
        assertThatThrownBy(() -> run("accounting-drill", split, "--period",
                DAY, "--item", lost))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("--ticket");
    }

    /**
     * With no {@code --period}, the last whole period is counted; a
     * period may be named by any instant in it; and wrong options are
     * refused before anything is read.
     *
     * @throws Exception if a command fails
     */
    @Test
    void readsThePeriodAndRefusesWrongOptions() throws Exception
    {
        Stage landing = new Stage("landing");
        AccountingPeriod days = AccountingPeriod.utcDays();
        String yesterday = days.containing(days.containing(Instant.now())
                .start().minusMillis(1)).name();

        run("accounting-count", landing);
        run("accounting-count", landing, "--period", "2026-12-14T13:05:00Z",
                "--length", "60");

        assertThat(landing.spans).extracting(AccountingPeriod.Span::name)
                .containsExactly(yesterday, "2026-12-14T13:00:00Z");
        assertThatThrownBy(() -> run("accounting", landing, "--period",
                "14/12/2026")).isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run("accounting", landing, "--length",
                "7")).isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run("accounting", landing, "--zone",
                "Mars/Olympus")).isInstanceOf(
                        AdminArgs.UsageException.class);
        assertThatThrownBy(() -> new AccountingCommandsTest().runIn(
                "x; DROP TABLE y", "accounting", landing))
                .isInstanceOf(AdminArgs.UsageException.class);
    }

    /**
     * Lists the periods counted latest first, and reports one with each
     * point's Merkle roots, as kept; a period not named by its start, or
     * a limit below one, is refused.
     *
     * @throws Exception if a command fails
     */
    @Test
    void listsThePeriodsCountedAndReportsOne() throws Exception
    {
        Stage landing = new Stage("landing");
        run("accounting-count", landing, "--period", "2026-12-13");
        run("accounting-count", landing, "--period", DAY);

        String periods = run("accounting-periods", landing);
        String report = run("accounting-report", landing, "--period",
                "2026-12-14T00:00:00Z");

        assertThat(periods.lines()).containsExactly(
                "2026-12-14T00:00:00Z OPEN (1 counted)",
                "2026-12-13T00:00:00Z OPEN (1 counted)");
        assertThat(run("accounting-periods", landing, "--limit", "1")
                .lines()).hasSize(1);
        PointCount kept = new AccountingCounts(database, schema)
                .of("2026-12-14T00:00:00Z").getFirst();
        assertThat(report).startsWith("period 2026-12-14T00:00:00Z: OPEN")
                .contains("landing roots: in " + HexFormat.of().formatHex(
                        kept.inDigest().merkleRoot()) + ", out "
                        + HexFormat.of().formatHex(
                                kept.outDigest().merkleRoot()));
        assertThatThrownBy(() -> run("accounting-report", landing,
                "--period", DAY)).isInstanceOf(
                        AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run("accounting-periods", landing,
                "--limit", "0")).isInstanceOf(
                        AdminArgs.UsageException.class);
    }

    /**
     * A period closed with exceptions is acknowledged once, under a ticket,
     * by one person; with an unexplained line it needs a second person;
     * one closed clean, or open, is refused, as is a missing ticket.
     *
     * @throws Exception if a command fails
     */
    @Test
    void acknowledgesAPeriodClosedWithExceptionsOnce() throws Exception
    {
        Stage landing = new Stage("landing");
        AccountingCloses closes = new AccountingCloses(database, schema);
        closes.createIfMissing();
        Instant at = Instant.parse("2026-12-15T01:00:00Z");
        closes.close("2026-12-13T00:00:00Z",
                AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS, at, "aa",
                "mem://a", 2, false);
        closes.close("2026-12-12T00:00:00Z",
                AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS, at, "bb",
                "mem://b", 0, true);
        closes.close("2026-12-11T00:00:00Z",
                AccountingCloses.Standing.CLOSED, at, "cc", "mem://c", 0,
                false);
        assertThat(acknowledge(landing, "2026-12-13T00:00:00Z"))
                .isEqualTo(Operation.Approval.NONE);

        String done = run("accounting-acknowledge", landing, "--period",
                "2026-12-13T00:00:00Z", "--ticket", "OPS-12");

        assertThat(done).startsWith("2026-12-13T00:00:00Z acknowledged")
                .contains("alice, OPS-12");
        AccountingCloses.Row row = closes.of("2026-12-13T00:00:00Z")
                .orElseThrow();
        assertThat(row.acknowledgedBy()).isEqualTo("alice");
        assertThat(row.approvedBy()).isNull();
        assertThat(acknowledge(landing, "2026-12-12T00:00:00Z"))
                .isEqualTo(Operation.Approval.FOUR_EYES);
        assertThatThrownBy(() -> run("accounting-acknowledge", landing,
                "--period", "2026-12-13T00:00:00Z", "--ticket", "OPS-13"))
                .isInstanceOf(AdminArgs.UsageException.class)
                .hasMessageContaining("acknowledged already");
        assertThatThrownBy(() -> run("accounting-acknowledge", landing,
                "--period", "2026-12-11T00:00:00Z", "--ticket", "OPS-14"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run("accounting-acknowledge", landing,
                "--period", "2026-12-10T00:00:00Z", "--ticket", "OPS-15"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> run("accounting-acknowledge", landing,
                "--period", "2026-12-12T00:00:00Z"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThat(run("accounting-report", landing, "--period",
                "2026-12-13T00:00:00Z")).contains(
                        "0 amendment(s), acknowledged under OPS-12");
    }

    /**
     * The approval an acknowledgement of a period needs.
     *
     * @param context the stage
     * @param period  the period
     * @return the approval
     */
    @SuppressWarnings("unchecked")
    private Operation.Approval acknowledge(Stage context, String period)
    {
        CliOperation<Stage, Object, Object> command =
                (CliOperation<Stage, Object, Object>) (Object)
                        AccountingCommands.<Stage>acknowledge();
        Object request = command.bind(AdminArgs.parse(List.of(
                "accounting-acknowledge", "--schema", schema, "--period",
                period, "--ticket", "OPS-1"), command.flags()), context);
        return command.approval(request);
    }

    /**
     * Every accounting command, the landing node's too.
     *
     * @return them
     */
    private static List<AdminCommand<Stage>> commands()
    {
        List<AdminCommand<Stage>> all = new ArrayList<>(
                AccountingCommands.<Stage>all());
        all.add(AccountingCommands.<Stage>acknowledge());
        return all;
    }

    /**
     * Runs a command against the test's schema.
     *
     * @param name    the command
     * @param context the stage it runs at
     * @param options its options
     * @return what it printed
     * @throws Exception if it fails
     */
    private String run(String name, Stage context, String... options)
            throws Exception
    {
        return runIn(schema, name, context, options);
    }

    /**
     * Runs a command.
     *
     * @param in      the shared control schema
     * @param name    the command
     * @param context the stage it runs at
     * @param options its options
     * @return what it printed
     * @throws Exception if it fails
     */
    private String runIn(String in, String name, Stage context,
            String... options) throws Exception
    {
        AdminCommand<Stage> command = commands().stream()
                .filter(each -> each.name().equals(name))
                .findFirst().orElseThrow();
        List<String> all = new ArrayList<>(List.of(name, "--schema", in));
        all.addAll(List.of(options));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        command.run(AdminArgs.parse(all, command.flags()), context,
                new AuditRecord("alice"), new PrintStream(out, true, UTF_8));
        return out.toString(UTF_8);
    }

    /** A stage that counts the two items as all passed on. */
    private final class Stage implements AccountingAdmin
    {
        /** The stage's name. */
        private final String name;

        /** The periods it was asked to count. */
        private final List<AccountingPeriod.Span> spans = new ArrayList<>();

        /**
         * Creates it.
         *
         * @param name the stage's name
         */
        Stage(String name)
        {
            this.name = name;
        }

        @Override
        public String stage()
        {
            return name;
        }

        @Override
        public List<PointCount> countPoints(AccountingPeriod.Span span,
                Clock clock, Duration grace, Duration stuckAfter)
        {
            spans.add(span);
            PointTally tally = new PointTally(span.name(), name,
                    clock.instant(), grace, stuckAfter);
            for (UUID item : items)
            {
                String in = item.toString();
                String out = name.equals("landing") ? in : in + ":3";
                tally.add(new PointTally.Item(item, 1L, in, 1, 0, out, 0, 0,
                        0, 0));
            }
            return List.of(tally.count());
        }

        @Override
        public DataSource accountingDatabase()
        {
            return database;
        }
    }
}
