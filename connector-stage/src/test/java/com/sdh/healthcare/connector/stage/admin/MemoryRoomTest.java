package com.sdh.healthcare.connector.stage.admin;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that a command is refused where it could stop the stage.
 *
 * @author Jonas Barnett
 */
class MemoryRoomTest
{

    /** Stands for the container's cgroup. */
    @TempDir
    Path cgroup;

    /** Creates the tests; JUnit runs each test on a new instance. */
    MemoryRoomTest()
    {
    }

    /**
     * Writes the cgroup's files.
     *
     * @param max  its limit
     * @param anon the MiB of its programs' memory
     * @throws IOException if they can't be written
     */
    private void cgroup(String max, long anon) throws IOException
    {
        Files.writeString(cgroup.resolve("memory.max"), max + "\n");
        Files.writeString(cgroup.resolve("memory.stat"), "anon "
                + (anon << 20) + "\nfile " + (900L << 20) + "\nkernel "
                + (20L << 20) + "\nshmem 0\nkernel_stack 4096\n");
    }

    /**
     * Refused where the stage, as large as landing was after a load, and
     * the command wouldn't fit; run where they do, whatever the page
     * cache holds, which the kernel gives up.
     *
     * @throws IOException if the files can't be written
     */
    @Test
    void refusesACommandThatDoesNotFit() throws IOException
    {
        cgroup(Long.toString(1L << 30), 870);
        assertThat(MemoryRoom.refusal(cgroup)).hasValueSatisfying(
                reason -> assertThat(reason).contains("134 MiB"));

        cgroup(Long.toString(1L << 30), 470);
        assertThat(MemoryRoom.refusal(cgroup)).isEmpty();
    }

    /**
     * Run where there is no limit, or none that can be read, as on a host.
     *
     * @throws IOException if the files can't be written
     */
    @Test
    void runsWhereNoLimitIsKnown() throws IOException
    {
        assertThat(MemoryRoom.refusal(cgroup)).isEmpty();
        cgroup("max", 9000);
        assertThat(MemoryRoom.refusal(cgroup)).isEmpty();
    }
}
