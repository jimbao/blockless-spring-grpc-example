package org.pjlabs.example.pubsub;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.batching.FlowControlSettings;
import com.google.api.gax.core.FixedExecutorProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.cloud.pubsub.v1.Subscriber;
import com.google.cloud.pubsub.v1.SubscriptionAdminClient;
import com.google.cloud.pubsub.v1.SubscriptionAdminSettings;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.ProjectSubscriptionName;
import com.google.pubsub.v1.ProjectTopicName;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.Subscription;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.pjlabs.blockless.Blockless;
import io.github.pjlabs.blockless.BlocklessHelpingExecutor;
import io.grpc.ManagedChannelBuilder;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real Google Java Subscriber/StreamingPull against a loopback emulator and PostgreSQL pg_sleep.
 * Prepublished backlogs isolate subscriber processing from publishing. No cloud credentials.
 */
public final class PubSubBenchmark {
  private static final String BLOCKLESS_SHA = "5c6b5013d143f512a64d39bd6f523e4ca55f346a";
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SQL =
      "SELECT COUNT(*) FROM benchmark_products WHERE country = ? "
          + "AND (SELECT pg_sleep(?)) IS NOT NULL";

  enum Mode {
    PT_DIRECT(false),
    PT_BLOCKLESS(true),
    HELPING_DIRECT(false),
    HELPING_BLOCKLESS(true),
    PT_DB_SIZED_DIRECT(false),
    VT_DIRECT(false),
    VT_BLOCKLESS(true);

    final boolean useBlockless;

    Mode(boolean useBlockless) {
      this.useBlockless = useBlockless;
    }

    ExecutorService workers(Config config, int dbPool) {
      return switch (this) {
        case HELPING_DIRECT, HELPING_BLOCKLESS ->
            BlocklessHelpingExecutor.newFixedThreadPool(config.workers(), config.maxHelped());
        case VT_DIRECT, VT_BLOCKLESS -> Executors.newVirtualThreadPerTaskExecutor();
        case PT_DB_SIZED_DIRECT -> Executors.newFixedThreadPool(Math.max(config.workers(), dbPool));
        default -> Executors.newFixedThreadPool(config.workers());
      };
    }
  }

  public static void main(String[] args) throws Exception {
    final var config = Config.read();
    final var endpoint = property("benchmark.pubsubHost", "127.0.0.1:8085");
    // Prevent accidentally targeting production with NoCredentials/plaintext.
    if (!(endpoint.startsWith("127.0.0.1:") || endpoint.startsWith("localhost:"))) {
      throw new IllegalArgumentException("Benchmark requires a loopback Pub/Sub emulator");
    }
    final var channel = ManagedChannelBuilder.forTarget(endpoint).usePlaintext().build();
    final var transport =
        FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel));
    final var credentials = NoCredentialsProvider.create();
    final var topicSettings =
        TopicAdminSettings.newBuilder()
            .setTransportChannelProvider(transport)
            .setCredentialsProvider(credentials)
            .build();
    final var subscriptionSettings =
        SubscriptionAdminSettings.newBuilder()
            .setTransportChannelProvider(transport)
            .setCredentialsProvider(credentials)
            .build();
    final var samples = new ArrayList<Sample>();
    final var environment =
        new Environment(
            System.getProperty("java.runtime.version"),
            System.getProperty("java.vendor"),
            System.getProperty("os.name"),
            System.getProperty("os.arch"),
            Runtime.getRuntime().availableProcessors(),
            ManagementFactory.getRuntimeMXBean().getInputArguments(),
            property("benchmark.machine", "local"),
            property("benchmark.pubsubImage", "external-emulator"),
            property("benchmark.postgresImage", "external-postgres"));
    final var report =
        new Report(
            1,
            Instant.now().toString(),
            BLOCKLESS_SHA,
            property("benchmark.harnessRevision", "working-tree"),
            property("benchmark.pubsubVersion", "1.161.0"),
            environment,
            config,
            samples);
    final var output = Path.of(property("benchmark.output", "results/fork-1.json"));
    Files.createDirectories(output.toAbsolutePath().getParent());

    try (final var topics = TopicAdminClient.create(topicSettings);
        final var subscriptions = SubscriptionAdminClient.create(subscriptionSettings)) {
      for (final var dbPool : config.dbPools()) {
        try (final var database = database(dbPool)) {
          seedAndWarm(database, dbPool);
          for (final var delayMs : config.delaysMs()) {
            final var modes = new ArrayList<>(List.of(Mode.values()));
            Collections.shuffle(modes, new Random(config.seed() + dbPool * 101L + delayMs));
            for (int round = -config.warmups(); round < config.rounds(); round++) {
              for (int offset = 0; offset < modes.size(); offset++) {
                final var mode = modes.get(Math.floorMod(round + offset, modes.size()));
                final var sample =
                    runTrial(
                        config,
                        mode,
                        database,
                        dbPool,
                        delayMs,
                        round,
                        topics,
                        subscriptions,
                        transport);
                System.out.printf(
                    Locale.ROOT,
                    "%s db=%d delay=%d round=%d: %.2f msg/s; callback VT=%d PT=%d; duplicates=%d%n",
                    mode,
                    dbPool,
                    delayMs,
                    round,
                    sample.messagesPerSecond(),
                    sample.virtualCallbacks(),
                    sample.platformCallbacks(),
                    sample.duplicates());
                if (round >= 0) {
                  samples.add(sample);
                  JSON.writerWithDefaultPrettyPrinter().writeValue(output.toFile(), report);
                }
              }
            }
          }
        }
      }
    } finally {
      channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }
    System.out.println("Saved " + output.toAbsolutePath());
  }

  private static Sample runTrial(
      Config config,
      Mode mode,
      HikariDataSource database,
      int dbPool,
      int delayMs,
      int round,
      TopicAdminClient topics,
      SubscriptionAdminClient subscriptions,
      FixedTransportChannelProvider transport)
      throws Exception {
    final var id = "bench-" + UUID.randomUUID().toString().replace("-", "");
    final var topic = ProjectTopicName.of("blockless-benchmark", id);
    final var subscription = ProjectSubscriptionName.of("blockless-benchmark", id);
    topics.createTopic(topic);
    Subscriber subscriber = null;
    final var timer = Executors.newSingleThreadScheduledExecutor();
    try (final var executor = new ScheduledWorkerExecutor(mode.workers(config, dbPool), timer)) {
      subscriptions.createSubscription(
          Subscription.newBuilder()
              .setName(subscription.toString())
              .setTopic(topic.toString())
              .setAckDeadlineSeconds(60)
              .build());
      final var publisher =
          Publisher.newBuilder(topic)
              .setChannelProvider(transport)
              .setCredentialsProvider(NoCredentialsProvider.create())
              .build();
      try {
        final var publishes = new ArrayList<com.google.api.core.ApiFuture<String>>();
        for (int i = 0; i < config.messages(); i++) {
          publishes.add(
              publisher.publish(
                  PubsubMessage.newBuilder()
                      .setData(ByteString.copyFromUtf8(Integer.toString(i)))
                      .build()));
        }
        for (final var future : publishes) future.get(30, TimeUnit.SECONDS);
      } finally {
        publisher.shutdown();
        if (!publisher.awaitTermination(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Publisher did not stop");
        }
      }

      final var state = new TrialState(config.messages());
      final MessageReceiver receiver =
          (message, consumer) -> {
            final var began = System.nanoTime();
            state.first.compareAndSet(0, began);
            if (Thread.currentThread().isVirtual()) state.virtual.incrementAndGet();
            else state.platform.incrementAndGet();
            state.peak.accumulateAndGet(state.active.incrementAndGet(), Math::max);
            boolean finishedBatch = false;
            try {
              final var index = Integer.parseInt(message.getData().toStringUtf8());
              if (index < 0 || index >= config.messages()) {
                throw new IllegalStateException("Unexpected message index " + index);
              }
              final var query =
                  mode.useBlockless
                      ? Blockless.get(() -> query(database, delayMs))
                      : query(database, delayMs);
              if (query.count() != 20) {
                throw new IllegalStateException("Expected 20 products, got " + query.count());
              }
              consumer.ack();
              if (state.seen.compareAndSet(index, 0, 1)) {
                state.connectionWait[index] = query.connectionWaitMs();
                state.queryTime[index] = query.queryMs();
                state.callbackTime[index] = (System.nanoTime() - began) / 1_000_000.0;
                finishedBatch = state.unique.incrementAndGet() == config.messages();
              } else {
                state.duplicates.incrementAndGet();
              }
            } catch (Throwable failure) {
              state.errors.add(failure);
              consumer.nack();
              state.done.completeExceptionally(failure);
            } finally {
              state.active.decrementAndGet();
              if (finishedBatch) {
                state.last.set(System.nanoTime());
                state.done.complete(null);
              }
            }
          };
      subscriber =
          Subscriber.newBuilder(subscription, receiver)
              .setChannelProvider(transport)
              .setCredentialsProvider(NoCredentialsProvider.create())
              .setParallelPullCount(1)
              .setFlowControlSettings(
                  FlowControlSettings.newBuilder()
                      .setMaxOutstandingElementCount((long) config.outstanding())
                      .setMaxOutstandingRequestBytes(10L * 1024 * 1024)
                      .build())
              .setExecutorProvider(FixedExecutorProvider.create(executor, false))
              .build();
      final var cpuClock = ManagementFactory.getOperatingSystemMXBean();
      final var cpuBefore =
          cpuClock instanceof com.sun.management.OperatingSystemMXBean bean
              ? bean.getProcessCpuTime()
              : -1;
      final var started = System.nanoTime();
      try {
        subscriber.startAsync().awaitRunning(30, TimeUnit.SECONDS);
        state.done.get(config.trialTimeoutSeconds(), TimeUnit.SECONDS);
      } finally {
        subscriber.stopAsync().awaitTerminated(30, TimeUnit.SECONDS);
        subscriber = null;
      }
      final var cpuAfter =
          cpuClock instanceof com.sun.management.OperatingSystemMXBean bean
              ? bean.getProcessCpuTime()
              : -1;
      if (state.unique.get() != config.messages() || !state.errors.isEmpty()) {
        throw new IllegalStateException("Incomplete/failed trial");
      }
      if (mode == Mode.HELPING_BLOCKLESS
          && delayMs > 0
          && config.messages() > config.workers()
          && state.virtual.get() == 0) {
        throw new IllegalStateException("Helping did not run any virtual callbacks");
      }
      final var durationMs = (state.last.get() - state.first.get()) / 1_000_000.0;
      return new Sample(
          mode.name(),
          dbPool,
          delayMs,
          round,
          config.messages(),
          durationMs,
          config.messages() * 1000.0 / durationMs,
          (state.first.get() - started) / 1_000_000.0,
          (state.last.get() - started) / 1_000_000.0,
          state.virtual.get(),
          state.platform.get(),
          state.peak.get(),
          state.duplicates.get(),
          state.errors.size(),
          percentile(state.callbackTime, 0.50),
          percentile(state.callbackTime, 0.95),
          percentile(state.connectionWait, 0.50),
          percentile(state.connectionWait, 0.95),
          percentile(state.queryTime, 0.50),
          percentile(state.queryTime, 0.95),
          cpuBefore < 0 ? -1 : (cpuAfter - cpuBefore) / 1_000_000.0);
    } finally {
      if (subscriber != null) subscriber.stopAsync().awaitTerminated(30, TimeUnit.SECONDS);
      timer.shutdownNow();
      try {
        subscriptions.deleteSubscription(subscription);
      } finally {
        topics.deleteTopic(topic);
      }
    }
  }

  private static QueryResult query(HikariDataSource database, int delayMs) throws Exception {
    final var requested = System.nanoTime();
    try (final var connection = database.getConnection()) {
      final var acquired = System.nanoTime();
      try (final var statement = connection.prepareStatement(SQL)) {
        statement.setString(1, "SE");
        statement.setDouble(2, delayMs / 1000.0);
        statement.setQueryTimeout(15);
        final var started = System.nanoTime();
        try (final var result = statement.executeQuery()) {
          if (!result.next()) throw new IllegalStateException("Query returned no row");
          return new QueryResult(
              result.getInt(1),
              (acquired - requested) / 1_000_000.0,
              (System.nanoTime() - started) / 1_000_000.0);
        }
      }
    }
  }

  private static HikariDataSource database(int size) {
    final var config = new HikariConfig();
    config.setJdbcUrl(property("benchmark.jdbcUrl", "jdbc:postgresql://127.0.0.1:5432/benchmark"));
    config.setUsername(property("benchmark.dbUser", "benchmark"));
    config.setPassword(property("benchmark.dbPassword", "benchmark"));
    config.setMaximumPoolSize(size);
    config.setMinimumIdle(size);
    config.setConnectionTimeout(30_000);
    return new HikariDataSource(config);
  }

  private static void seedAndWarm(HikariDataSource database, int size) throws Exception {
    try (final var connection = database.getConnection();
        final var statement = connection.createStatement()) {
      statement.execute(
          "CREATE TABLE IF NOT EXISTS benchmark_products "
              + "(id INTEGER PRIMARY KEY, country TEXT NOT NULL)");
      statement.execute(
          "INSERT INTO benchmark_products SELECT id, "
              + "(ARRAY['SE','US','GB','DE','JP'])[(id-1)/20+1] "
              + "FROM generate_series(1,100) id ON CONFLICT (id) DO NOTHING");
    }
    final var connections = new ArrayList<java.sql.Connection>();
    try {
      for (int i = 0; i < size; i++) connections.add(database.getConnection());
      for (final var connection : connections) {
        try (final var statement = connection.prepareStatement(SQL)) {
          statement.setString(1, "SE");
          statement.setDouble(2, 0);
          try (final var result = statement.executeQuery()) {
            if (!result.next() || result.getInt(1) != 20) {
              throw new IllegalStateException("Unexpected seeded product count");
            }
          }
        }
      }
    } finally {
      for (final var connection : connections) connection.close();
    }
  }

  static double percentile(double[] values, double fraction) {
    final var sorted = values.clone();
    Arrays.sort(sorted);
    return sorted[Math.max(0, (int) Math.ceil(fraction * sorted.length) - 1)];
  }

  private static String property(String key, String fallback) {
    return System.getProperty(key, fallback);
  }

  private static List<Integer> integers(String key, String fallback) {
    return Arrays.stream(property(key, fallback).split(","))
        .map(String::trim)
        .map(Integer::parseInt)
        .toList();
  }

  public record Config(
      int messages,
      int rounds,
      int warmups,
      int workers,
      int maxHelped,
      int outstanding,
      List<Integer> dbPools,
      List<Integer> delaysMs,
      long seed,
      int trialTimeoutSeconds) {
    static Config read() {
      final var config =
          new Config(
              Integer.getInteger("benchmark.messages", 200),
              Integer.getInteger("benchmark.rounds", 3),
              Integer.getInteger("benchmark.warmups", 1),
              Integer.getInteger("benchmark.workers", 4),
              Integer.getInteger("benchmark.maxHelped", 60),
              Integer.getInteger("benchmark.outstanding", 64),
              integers("benchmark.dbPools", "4,16"),
              integers("benchmark.delaysMs", "10,50,100"),
              Long.getLong("benchmark.seed", 20261206L),
              Integer.getInteger("benchmark.trialTimeoutSeconds", 120));
      if (config.messages() < 2
          || config.rounds() < 1
          || config.warmups() < 1
          || config.workers() < 1
          || config.maxHelped() < 1
          || config.outstanding() < config.workers() + 1
          || config.dbPools().isEmpty()
          || config.delaysMs().isEmpty()
          || config.dbPools().stream().anyMatch(n -> n < 1)
          || config.delaysMs().stream().anyMatch(n -> n < 0)) {
        throw new IllegalArgumentException("Invalid benchmark configuration");
      }
      return config;
    }
  }

  private static final class TrialState {
    final AtomicLong first = new AtomicLong();
    final AtomicLong last = new AtomicLong();
    final AtomicInteger unique = new AtomicInteger();
    final AtomicInteger duplicates = new AtomicInteger();
    final AtomicInteger virtual = new AtomicInteger();
    final AtomicInteger platform = new AtomicInteger();
    final AtomicInteger active = new AtomicInteger();
    final AtomicInteger peak = new AtomicInteger();
    final CompletableFuture<Void> done = new CompletableFuture<>();
    final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
    final AtomicIntegerArray seen;
    final double[] callbackTime;
    final double[] connectionWait;
    final double[] queryTime;

    TrialState(int messages) {
      seen = new AtomicIntegerArray(messages);
      callbackTime = new double[messages];
      connectionWait = new double[messages];
      queryTime = new double[messages];
    }
  }

  record QueryResult(int count, double connectionWaitMs, double queryMs) {}

  public record Environment(
      String javaVersion,
      String javaVendor,
      String os,
      String architecture,
      int availableProcessors,
      List<String> jvmArguments,
      String machine,
      String pubsubImage,
      String postgresImage) {}

  public record Sample(
      String mode,
      int dbPool,
      int delayMs,
      int round,
      int messages,
      double durationMs,
      double messagesPerSecond,
      double startupMs,
      double totalMs,
      int virtualCallbacks,
      int platformCallbacks,
      int peakCallbacks,
      int duplicates,
      int errors,
      double callbackP50Ms,
      double callbackP95Ms,
      double connectionWaitP50Ms,
      double connectionWaitP95Ms,
      double queryP50Ms,
      double queryP95Ms,
      double processCpuMs) {}

  public record Report(
      int schemaVersion,
      String timestamp,
      String blocklessSha,
      String harnessRevision,
      String pubsubVersion,
      Environment environment,
      Config config,
      List<Sample> samples) {}
}
