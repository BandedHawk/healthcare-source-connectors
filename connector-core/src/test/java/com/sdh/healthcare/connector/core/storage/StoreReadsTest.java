/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Reading many files at once, and what is read taken in order.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StoreReadsTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    StoreReadsTest()
    {
    }

    /**
     * As many as it may are read at once, and what is read is taken on the
     * caller's thread, in the items' order, a null too.
     */
    @Test
    void readsManyAtOnceAndTakesThemInOrder()
    {
        List<Integer> items = IntStream.range(0, 500).boxed().toList();
        CountDownLatch together = new CountDownLatch(StoreReads.AT_ONCE);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        List<Integer> taken = new ArrayList<>();
        List<Integer> nulls = new ArrayList<>();
        Thread caller = Thread.currentThread();
        StoreReads.inOrder(items, item ->
        {
            most.accumulateAndGet(running.incrementAndGet(), Math::max);
            try
            {
                together.countDown();
                assertThat(together.await(30, TimeUnit.SECONDS)).isTrue();
            }
            catch (InterruptedException interrupted)
            {
                throw new IllegalStateException(interrupted);
            }
            finally
            {
                running.decrementAndGet();
            }
            return item % 7 == 0 ? null : item * 2;
        }, (item, found) ->
        {
            assertThat(Thread.currentThread()).isSameAs(caller);
            taken.add(item);
            if (found == null)
            {
                nulls.add(item);
            }
            else
            {
                assertThat(found).isEqualTo(item * 2);
            }
        });
        assertThat(taken).isEqualTo(items);
        assertThat(nulls).hasSize(72).allMatch(item -> item % 7 == 0);
        assertThat(most.get()).isEqualTo(StoreReads.AT_ONCE);
    }

    /**
     * A read that fails is the caller's failure, and the rest aren't begun.
     */
    @Test
    void aFailedReadIsTheCallersFailure()
    {
        AtomicInteger begun = new AtomicInteger();
        List<Integer> taken = new ArrayList<>();
        assertThatThrownBy(() -> StoreReads.inOrder(
                IntStream.range(0, 10_000).boxed().toList(), item ->
                {
                    begun.incrementAndGet();
                    if (item == 5)
                    {
                        throw new IllegalArgumentException("read " + item);
                    }
                    return item;
                }, (item, found) -> taken.add(item)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("read 5");
        assertThat(taken).containsExactly(0, 1, 2, 3, 4);
        assertThat(begun.get()).isLessThan(200);
    }
}
