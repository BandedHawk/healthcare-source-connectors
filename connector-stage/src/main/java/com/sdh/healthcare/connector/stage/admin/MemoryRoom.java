package com.sdh.healthcare.connector.stage.admin;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;

/**
 * Whether a container has the memory for an operator command beside the
 * stage it runs. A command is a second JVM in the stage's container, and
 * where the two pass the container's limit the kernel ends both: the
 * landing node was stopped so by {@code accounting}, a query, after a large
 * load (AWS, 2026-12-27; DESIGN.md (lj)). So a command that doesn't fit is
 * refused before it starts anything.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class MemoryRoom
{

    /**
     * What must be free once the command's JVM is up: a query's peak was
     * measured at 190 MiB, some 65 of them in use by then, and the stage
     * needs some to go on with (2026-12-29).
     */
    static final long NEEDED = 192L << 20;

    /** The container's cgroup (v2). */
    private static final Path CGROUP = Path.of("/sys/fs/cgroup");

    /** The parts of a cgroup's memory the kernel can't take back. */
    private static final Set<String> HELD = Set.of("anon", "kernel",
            "shmem");

    /** Not instantiated. */
    private MemoryRoom()
    {
    }

    /**
     * Why a command can't be run in this container.
     *
     * @return the reason, for the operator; empty if it can, or if there is
     *         no limit or none can be read, as on a host
     */
    static Optional<String> refusal()
    {
        return refusal(CGROUP);
    }

    /**
     * Why a command can't be run, from a cgroup's files.
     *
     * @param cgroup the cgroup's directory
     * @return the reason; empty if it can, or if it can't be told
     */
    static Optional<String> refusal(Path cgroup)
    {
        long free;
        try
        {
            String limit = Files.readString(cgroup.resolve("memory.max"))
                    .strip();
            if (limit.equals("max"))
            {
                return Optional.empty();
            }
            long held = 0;
            for (String line : Files.readAllLines(
                    cgroup.resolve("memory.stat")))
            {
                String[] parts = line.split(" ");
                if (parts.length == 2 && HELD.contains(parts[0]))
                {
                    held += Long.parseLong(parts[1]);
                }
            }
            free = Long.parseLong(limit) - held;
        }
        catch (IOException | NumberFormatException unreadable)
        {
            return Optional.empty();
        }
        return free >= NEEDED ? Optional.empty() : Optional.of(
                "this container has " + Math.max(0, free >> 20)
                + " MiB of memory left, and a command needs "
                + (NEEDED >> 20) + ": run here, it could stop the stage."
                + " Nothing was done. Use the stage's control API, or run"
                + " the command in a pod of its own"
                + " (HIPAA-OPERATIONS.md §1)");
    }
}
