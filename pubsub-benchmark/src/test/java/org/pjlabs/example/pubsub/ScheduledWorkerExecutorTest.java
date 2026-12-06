package org.pjlabs.example.pubsub;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

import com.google.api.gax.core.FixedExecutorProvider;
import io.github.pjlabs.blockless.Blockless;
import io.github.pjlabs.blockless.BlocklessHelpingExecutor;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class ScheduledWorkerExecutorTest {
  @Test
  void pubsubProviderKeepsHelpingActiveThroughAdapter() throws Exception {
    try (final var adapter =
        new ScheduledWorkerExecutor(
            BlocklessHelpingExecutor.newFixedThreadPool(1, 2),
            Executors.newSingleThreadScheduledExecutor())) {
      assertSame(adapter, FixedExecutorProvider.create(adapter, false).getExecutor());
      final var waiting = new CountDownLatch(1);
      final var outcome = new CompletableFuture<Integer>();
      final var first =
          adapter.submit(
              () -> {
                assertFalse(Thread.currentThread().isVirtual());
                waiting.countDown();
                return Blockless.get(outcome);
              });
      assertTrue(waiting.await(2, SECONDS));
      final var second =
          adapter.submit(
              () -> {
                assertTrue(Thread.currentThread().isVirtual(), "queued work must be helped");
                outcome.complete(42);
              });
      assertEquals(42, first.get(2, SECONDS));
      second.get(2, SECONDS);
    }
  }

  @Test
  void scheduledFutureTracksTaskCompletionAndValue() throws Exception {
    final var workers = Executors.newSingleThreadExecutor();
    final var timer = Executors.newSingleThreadScheduledExecutor();
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    try (final var adapter = new ScheduledWorkerExecutor(workers, timer)) {
      final var future =
          adapter.schedule(
              () -> {
                entered.countDown();
                release.await();
                return 17;
              },
              1,
              MILLISECONDS);
      assertTrue(entered.await(2, SECONDS));
      assertFalse(future.isDone(), "timer dispatch must not count as completion");
      release.countDown();
      assertEquals(17, future.get(2, SECONDS));
      assertNull(adapter.schedule(() -> {}, 0, MILLISECONDS).get(2, SECONDS));
    } finally {
      release.countDown();
    }
  }

  @Test
  void fixedDelayStartsAfterPreviousBodyFinishesAndDoesNotOverlap() throws Exception {
    try (final var adapter =
        new ScheduledWorkerExecutor(
            Executors.newVirtualThreadPerTaskExecutor(), Executors.newScheduledThreadPool(2))) {
      final var firstStarted = new CountDownLatch(1);
      final var releaseFirst = new CountDownLatch(1);
      final var secondStarted = new CountDownLatch(1);
      final var calls = new AtomicInteger();
      final var active = new AtomicInteger();
      final var peak = new AtomicInteger();
      final var task =
          adapter.scheduleWithFixedDelay(
              () -> {
                peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                try {
                  if (calls.incrementAndGet() == 1) {
                    firstStarted.countDown();
                    releaseFirst.await();
                  } else {
                    secondStarted.countDown();
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                } finally {
                  active.decrementAndGet();
                }
              },
              0,
              40,
              MILLISECONDS);
      try {
        assertTrue(firstStarted.await(2, SECONDS));
        assertFalse(secondStarted.await(100, MILLISECONDS));
        final var released = System.nanoTime();
        releaseFirst.countDown();
        assertTrue(secondStarted.await(2, SECONDS));
        assertTrue(System.nanoTime() - released >= MILLISECONDS.toNanos(35));
        assertEquals(1, peak.get());
        assertTrue(task.cancel(false));
      } finally {
        releaseFirst.countDown();
        task.cancel(true);
      }
    }
  }

  @Test
  void periodicFailureStopsRepetitionAndIsVisibleOnFuture() throws Exception {
    try (final var adapter =
        new ScheduledWorkerExecutor(
            Executors.newSingleThreadExecutor(), Executors.newSingleThreadScheduledExecutor())) {
      final var calls = new AtomicInteger();
      final var periodic =
          adapter.scheduleAtFixedRate(
              () -> {
                calls.incrementAndGet();
                throw new IllegalStateException("expected");
              },
              0,
              1,
              MILLISECONDS);
      final var failure = assertThrows(ExecutionException.class, () -> periodic.get(2, SECONDS));
      assertInstanceOf(IllegalStateException.class, failure.getCause());
      assertEquals(1, calls.get());
      assertTrue(periodic.isDone());
    }
  }

  @Test
  void terminationIncludesBothWorkerAndTimerBodies() throws Exception {
    final var release = new CountDownLatch(1);
    final var entered = new CountDownLatch(2);
    final var adapter =
        new ScheduledWorkerExecutor(
            Executors.newSingleThreadExecutor(), Executors.newSingleThreadScheduledExecutor());
    final Runnable body =
        () -> {
          entered.countDown();
          try {
            release.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    try {
      adapter.execute(body);
      adapter.schedule(body, 0, MILLISECONDS);
      assertTrue(entered.await(2, SECONDS));
      adapter.shutdown();
      assertTrue(adapter.isShutdown());
      assertFalse(adapter.awaitTermination(20, MILLISECONDS));
      assertFalse(adapter.isTerminated());
      release.countDown();
      assertTrue(adapter.awaitTermination(2, SECONDS));
      assertTrue(adapter.isTerminated());
    } finally {
      release.countDown();
      adapter.shutdownNow();
    }
  }

  @Test
  void shutdownNowInterruptsRunningWorkInBothDelegates() throws Exception {
    final var entered = new CountDownLatch(2);
    final var interrupted = new CountDownLatch(2);
    final var adapter =
        new ScheduledWorkerExecutor(
            Executors.newSingleThreadExecutor(), Executors.newSingleThreadScheduledExecutor());
    final Runnable body =
        () -> {
          entered.countDown();
          try {
            new CountDownLatch(1).await();
          } catch (InterruptedException e) {
            interrupted.countDown();
            Thread.currentThread().interrupt();
          }
        };
    try {
      adapter.execute(body);
      adapter.schedule(body, 0, MILLISECONDS);
      assertTrue(entered.await(2, SECONDS));
      adapter.shutdownNow();
      assertTrue(interrupted.await(2, SECONDS));
      assertTrue(adapter.awaitTermination(2, SECONDS));
    } finally {
      adapter.shutdownNow();
    }
  }
}
