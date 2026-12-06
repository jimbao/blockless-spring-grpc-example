package org.pjlabs.example.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Owns both delegates. Immediate tasks run on workers; delayed/periodic task bodies run on timer.
 * Keeping scheduled bodies on timer preserves the JDK's completion, cancellation and periodic
 * execution semantics. No timer-to-worker handoff is performed.
 */
public final class ScheduledWorkerExecutor extends AbstractExecutorService
    implements ScheduledExecutorService {
  private final ExecutorService workers;
  private final ScheduledExecutorService timer;

  public ScheduledWorkerExecutor(ExecutorService workers, ScheduledExecutorService timer) {
    this.workers = Objects.requireNonNull(workers);
    this.timer = Objects.requireNonNull(timer);
  }

  @Override
  public void execute(Runnable command) {
    workers.execute(command);
  }

  @Override
  public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
    return timer.schedule(command, delay, unit);
  }

  @Override
  public <V> ScheduledFuture<V> schedule(Callable<V> command, long delay, TimeUnit unit) {
    return timer.schedule(command, delay, unit);
  }

  @Override
  public ScheduledFuture<?> scheduleAtFixedRate(
      Runnable command, long initialDelay, long period, TimeUnit unit) {
    return timer.scheduleAtFixedRate(command, initialDelay, period, unit);
  }

  @Override
  public ScheduledFuture<?> scheduleWithFixedDelay(
      Runnable command, long initialDelay, long delay, TimeUnit unit) {
    return timer.scheduleWithFixedDelay(command, initialDelay, delay, unit);
  }

  @Override
  public void shutdown() {
    workers.shutdown();
    timer.shutdown();
  }

  @Override
  public List<Runnable> shutdownNow() {
    final var pending = new ArrayList<Runnable>(workers.shutdownNow());
    pending.addAll(timer.shutdownNow());
    return pending;
  }

  @Override
  public boolean isShutdown() {
    return workers.isShutdown() && timer.isShutdown();
  }

  @Override
  public boolean isTerminated() {
    return workers.isTerminated() && timer.isTerminated();
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    final var budget = Math.max(0, unit.toNanos(timeout));
    final var started = System.nanoTime();
    if (!workers.awaitTermination(budget, TimeUnit.NANOSECONDS)) return false;
    return timer.awaitTermination(
        Math.max(0, budget - (System.nanoTime() - started)), TimeUnit.NANOSECONDS);
  }
}
