/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.runners.flink;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.beam.model.jobmanagement.v1.JobApi;
import org.apache.beam.model.pipeline.v1.MetricsApi.MonitoringInfo;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.runners.core.metrics.MonitoringInfoConstants;
import org.apache.beam.runners.core.metrics.MonitoringInfoEncodings;
import org.apache.beam.runners.jobsubmission.JobInvocation;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PortablePipelineOptions;
import org.apache.beam.sdk.testing.CrashingRunner;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.util.construction.Environments;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.util.construction.graph.ExecutableStage;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.util.concurrent.ListeningExecutorService;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.util.concurrent.MoreExecutors;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * BENCHMARK ONLY (#24655): wall-clock cost of breaking fusion before a {@link
 * DoFn.RequiresStableInput} DoFn on the portable Flink runner. Toggled by the system property
 * {@value #BREAK_PROP}, read in {@code GreedyPCollectionFusers#canFuseParDo}.
 */
public class StableInputFusionBenchmarkTest {

  private static final String BREAK_PROP = "beam.bench.breakBeforeStableInput";
  private static final int[] SIZES = {300_000, 1_000_000};
  private static final long RUN_TIMEOUT_MS = 10 * 60 * 1000L;
  private static final int RUNS = 5;
  // BENCH_MODE=fused|break runs one mode only (one mode per Gradle invocation / JVM); unset = both.
  private static final String BENCH_MODE = System.getenv("BENCH_MODE");
  // K = N / ELEMENTS_PER_KEY (many small groups). Set to 0 for the original fixed 1000 keys.
  private static final int ELEMENTS_PER_KEY = 10;

  private static int numKeys(int n) {
    return ELEMENTS_PER_KEY > 0 ? n / ELEMENTS_PER_KEY : 1000;
  }

  private static final String COUNTER_NAME = "stableSinkCalls";

  // Same setup as FlinkRequiresStableInputTest.
  private static ListeningExecutorService flinkJobExecutor;
  private static final int PARALLELISM = 1;
  private static final long CHECKPOINT_INTERVAL = 2000L;
  // Raised from 3 * CHECKPOINT_INTERVAL (6s): a checkpoint must complete while the source is idle,
  // after GBK emits and before the stable stage enters flushData(); at N=1M a checkpoint took
  // ~9.4s, so 6s was too short and the run livelocked in ExecutableStageDoFnOperator.flushData.
  private static final long FINISH_SOURCE_INTERVAL = 30_000L;

  /** System.nanoTime() of the latest StableSink call (embedded env: same JVM). */
  private static final AtomicLong LAST_SINK_NANOS = new AtomicLong();

  /** Filesystem checkpoint storage dir (JobManager storage caps state at 5 MB). */
  private static String checkpointDir;

  @BeforeClass
  public static void setup() {
    // Cached (not single-thread) so a job left stuck by a per-run timeout can't block later runs.
    flinkJobExecutor = MoreExecutors.listeningDecorator(Executors.newCachedThreadPool());
    try {
      checkpointDir = Files.createTempDirectory("stable-input-bench-ckpt").toUri().toString();
    } catch (java.io.IOException e) {
      throw new RuntimeException(e);
    }
    System.out.println("[bench] checkpoint storage: " + checkpointDir + " mode=" + BENCH_MODE);
  }

  private static boolean[] modes() {
    if ("fused".equals(BENCH_MODE)) {
      return new boolean[] {false};
    } else if ("break".equals(BENCH_MODE)) {
      return new boolean[] {true};
    } else if (BENCH_MODE == null) {
      return new boolean[] {false, true};
    }
    throw new IllegalArgumentException("BENCH_MODE must be fused or break: " + BENCH_MODE);
  }

  @Test(timeout = 4 * 3_600_000)
  public void benchmarkBreakFusionBeforeStableInput() throws Exception {
    List<String> rows = new ArrayList<>();
    rows.add("N\tmode\trun\twall_s\tsink_s\tcounter\tstatus");
    List<Long> counters = new ArrayList<>();

    // Warm-up run (JVM/JIT, class loading) in this invocation's first mode; result discarded.
    System.setProperty(BREAK_PROP, Boolean.toString(modes()[0]));
    try {
      Pipeline warm = createPipeline(SIZES[0]);
      Result w = executePipeline(warm, PipelineTranslation.toProto(warm));
      System.out.printf(
          Locale.ROOT, "[bench] warmup (discarded) wall=%.3f status=%s%n", w.seconds, w.status);
    } finally {
      System.clearProperty(BREAK_PROP);
    }

    for (int n : SIZES) {
      for (boolean breakFusion : modes()) {
        String mode = breakFusion ? "break" : "fused";
        for (int run = 1; run <= RUNS; run++) {
          System.setProperty(BREAK_PROP, Boolean.toString(breakFusion));
          try {
            Pipeline p = createPipeline(n);
            RunnerApi.Pipeline proto = PipelineTranslation.toProto(p);
            if (run == 1) {
              verifyStages(proto, breakFusion, n);
            }
            Result r = executePipeline(p, proto);
            String row =
                String.format(
                    Locale.ROOT,
                    "%d\t%s\t%d\t%.3f\t%.3f\t%d\t%s",
                    n,
                    mode,
                    run,
                    r.seconds,
                    r.sinkSeconds,
                    r.counter,
                    r.status);
            System.out.println("[bench] " + row);
            rows.add(row);
            if ("OK".equals(r.status)) {
              counters.add(r.counter - numKeys(n));
            }
          } finally {
            System.clearProperty(BREAK_PROP);
          }
        }
      }
    }
    File out =
        new File(
            System.getProperty("user.dir"),
            "build/stable-input-bench-" + (BENCH_MODE == null ? "all" : BENCH_MODE) + ".tsv");
    Files.write(out.toPath(), rows, StandardCharsets.UTF_8);
    System.out.println("[bench] results written to " + out.getAbsolutePath());
    System.out.println(String.join("\n", rows));
    for (long diff : counters) {
      assertEquals("StableSink counter minus expected key count", 0L, diff);
    }
  }

  private static Pipeline createPipeline(int n) {
    List<Integer> input = new ArrayList<>(n);
    for (int i = 1; i <= n; i++) {
      input.add(i);
    }
    final int numKeys = numKeys(n);
    Pipeline p = Pipeline.create(getFlinkOptions());
    p.apply("Create", Create.of(input))
        .apply(
            "WithKeys",
            WithKeys.of((Integer i) -> i % numKeys).withKeyType(TypeDescriptors.integers()))
        .apply("GroupByKey", GroupByKey.create())
        .apply("Values", Values.create())
        .apply("StableSink", ParDo.of(new StableSink()));
    return p;
  }

  /** Prints the fused stages and checks where StableSink landed. */
  private static void verifyStages(RunnerApi.Pipeline proto, boolean breakFusion, int n)
      throws Exception {
    RunnerApi.Pipeline fused =
        new FlinkStreamingPortablePipelineTranslator().prepareForTranslation(proto);
    List<String> stableSinkStage = null;
    System.out.printf("[bench] fused stages for N=%d, %s=%s:%n", n, BREAK_PROP, breakFusion);
    for (RunnerApi.PTransform t : fused.getComponents().getTransformsMap().values()) {
      if (!ExecutableStage.URN.equals(t.getSpec().getUrn())) {
        continue;
      }
      RunnerApi.ExecutableStagePayload payload =
          RunnerApi.ExecutableStagePayload.parseFrom(t.getSpec().getPayload());
      List<String> names =
          payload.getTransformsList().stream()
              .map(id -> payload.getComponents().getTransformsOrThrow(id).getUniqueName())
              .sorted()
              .collect(Collectors.toList());
      System.out.printf(
          "[bench]   %s (input=%s)%n      %s%n",
          t.getUniqueName(), payload.getInput(), String.join("\n      ", names));
      if (names.stream().anyMatch(s -> s.startsWith("StableSink"))) {
        stableSinkStage = names;
      }
    }
    assertNotNull("StableSink not found in any ExecutableStage", stableSinkStage);
    boolean withValues = stableSinkStage.stream().anyMatch(s -> s.startsWith("Values"));
    if (breakFusion) {
      assertTrue(
          "StableSink should be alone in its stage: " + stableSinkStage,
          stableSinkStage.stream().allMatch(s -> s.startsWith("StableSink")));
    } else {
      assertTrue("StableSink should be fused with Values: " + stableSinkStage, withValues);
    }
  }

  private static class Result {
    final double seconds;
    final double sinkSeconds;
    final long counter;
    final String status;

    Result(double seconds, double sinkSeconds, long counter, String status) {
      this.seconds = seconds;
      this.sinkSeconds = sinkSeconds;
      this.counter = counter;
      this.status = status;
    }
  }

  // Same as FlinkRequiresStableInputTest#executePipeline (portable), but times the run and polls
  // every 10ms instead of 1s so the measurement isn't rounded to whole seconds, and gives up
  // (cancels, status TIMEOUT) after RUN_TIMEOUT_MS so a hang fails fast.
  private static Result executePipeline(Pipeline pipeline, RunnerApi.Pipeline pipelineProto)
      throws Exception {
    FlinkPipelineOptions flinkOpts = pipeline.getOptions().as(FlinkPipelineOptions.class);
    JobInvocation jobInvocation =
        FlinkJobInvoker.create(null)
            .createJobInvocation(
                "fakeId",
                "fakeRetrievalToken",
                flinkJobExecutor,
                pipelineProto,
                flinkOpts,
                new FlinkPipelineRunner(flinkOpts, null, Collections.emptyList()));
    long start = System.nanoTime();
    LAST_SINK_NANOS.set(start);
    jobInvocation.start();
    long deadline = start + RUN_TIMEOUT_MS * 1_000_000L;
    while (jobInvocation.getState() != JobApi.JobState.Enum.DONE
        && jobInvocation.getState() != JobApi.JobState.Enum.FAILED
        && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    double seconds = (System.nanoTime() - start) / 1e9;
    double sinkSeconds = (LAST_SINK_NANOS.get() - start) / 1e9;
    JobApi.JobState.Enum state = jobInvocation.getState();
    if (state != JobApi.JobState.Enum.DONE && state != JobApi.JobState.Enum.FAILED) {
      jobInvocation.cancel();
      return new Result(seconds, sinkSeconds, -1, "TIMEOUT");
    }
    if (state == JobApi.JobState.Enum.FAILED) {
      // Record and continue instead of aborting the remaining runs.
      return new Result(seconds, sinkSeconds, -1, "FAILED");
    }
    return new Result(seconds, sinkSeconds, readCounter(jobInvocation.getMetrics()), "OK");
  }

  private static long readCounter(JobApi.MetricResults metrics) {
    if (metrics == null) {
      return -1;
    }
    long sum = 0;
    boolean found = false;
    for (MonitoringInfo mi : metrics.getAttemptedList()) {
      if (MonitoringInfoConstants.Urns.USER_SUM_INT64.equals(mi.getUrn())
          && COUNTER_NAME.equals(mi.getLabelsMap().get(MonitoringInfoConstants.Labels.NAME))) {
        sum += MonitoringInfoEncodings.decodeInt64Counter(mi.getPayload());
        found = true;
      }
    }
    return found ? sum : -1;
  }

  // Based on FlinkRequiresStableInputTest#getFlinkOptions(true); differences are commented.
  private static FlinkPipelineOptions getFlinkOptions() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setParallelism(PARALLELISM);
    options.setCheckpointingInterval(CHECKPOINT_INTERVAL);
    options.setShutdownSourcesAfterIdleMs(FINISH_SOURCE_INTERVAL);
    // Don't restart on failure, so a failure surfaces as FAILED instead of a restart loop.
    // failOnCheckpointingErrors is left at Beam's default (true).
    options.setNumberOfExecutionRetries(0);
    // Filesystem checkpoint storage (heap state, like the default) instead of JobManager storage,
    // whose 5 MB limit failed every checkpoint at N=1M with K=N/10.
    options.setStateBackend("filesystem");
    options.setStateBackendStoragePath(checkpointDir);
    options.setFinishBundleBeforeCheckpointing(true);
    options.setMaxBundleTimeMills(100L);
    options.setStreaming(true);
    options.setRunner(CrashingRunner.class);
    options
        .as(PortablePipelineOptions.class)
        .setDefaultEnvironmentType(Environments.ENVIRONMENT_EMBEDDED);
    return options;
  }

  private static class StableSink extends DoFn<Iterable<Integer>, Void> {
    private final Counter calls = Metrics.counter(StableSink.class, COUNTER_NAME);

    @ProcessElement
    @RequiresStableInput
    public void process(@Element Iterable<Integer> ignored) {
      calls.inc();
      LAST_SINK_NANOS.set(System.nanoTime());
    }
  }
}
