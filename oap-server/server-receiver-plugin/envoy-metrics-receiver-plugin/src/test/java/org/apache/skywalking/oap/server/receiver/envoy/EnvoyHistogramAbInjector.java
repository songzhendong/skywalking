/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.skywalking.oap.server.receiver.envoy;

import com.google.protobuf.TextFormat;
import io.envoyproxy.envoy.service.metrics.v3.MetricsServiceGrpc;
import io.envoyproxy.envoy.service.metrics.v3.StreamMetricsMessage;
import io.envoyproxy.envoy.service.metrics.v3.StreamMetricsResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import io.prometheus.client.Metrics;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Local A/B driver: pushes GAUGE + HISTOGRAM envoy metrics with {@code System.currentTimeMillis()}.
 * <p>
 * Histogram families are reshaped each round with monotonic cumulative buckets so MAL
 * {@code increase('PT1M').histogram_percentile([50, 90, 99])} yields intuitive ms-scale values
 * (roughly rq p50≈4ms / p90≈18ms / p99≈40ms; connect p50≈12ms / p90≈28ms / p99≈48ms).
 */
public class EnvoyHistogramAbInjector {

    private static final double PROMETHEUS_INF = 1.7976931348623157E308;

    private static final double[] RQ_TIME_BOUNDS_MS =
        {1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, Double.POSITIVE_INFINITY};
    // Target minute-level percentile bucket le: p50≈5ms, p90≈25ms, p99≈50ms (values returned are bucket upper bounds).
    private static final double[] RQ_TIME_CUM_FRAC = {0.38, 0.58, 0.76, 0.89, 0.96, 0.99, 0.998, 1.0};

    private static final double[] CX_CONNECT_BOUNDS_MS =
        {1.0, 5.0, 10.0, 25.0, 50.0, 100.0, Double.POSITIVE_INFINITY};
    private static final double[] CX_CONNECT_CUM_FRAC = {0.22, 0.48, 0.68, 0.88, 0.96, 0.995, 1.0};

    private static final class HistogramAccumulator {
        long[] cumulative;
        long sampleCount;
        double sampleSum;
    }

    private static final Map<String, HistogramAccumulator> HISTOGRAMS = new HashMap<>();

    public static void main(String[] args) throws Exception {
        final int port = args.length > 0 ? Integer.parseInt(args[0]) : 11800;
        final int rounds = args.length > 1 ? Integer.parseInt(args[1]) : 30;
        final Path external = args.length > 2 ? Path.of(args[2]) : null;
        HISTOGRAMS.clear();

        final ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", port)
                                                            .usePlaintext()
                                                            .build();
        final MetricsServiceGrpc.MetricsServiceStub stub = MetricsServiceGrpc.newStub(channel);
        final CountDownLatch done = new CountDownLatch(1);

        final StreamObserver<StreamMetricsMessage> in = stub.streamMetrics(new StreamObserver<StreamMetricsResponse>() {
            @Override
            public void onNext(StreamMetricsResponse response) {
            }

            @Override
            public void onError(Throwable throwable) {
                throwable.printStackTrace();
                done.countDown();
            }

            @Override
            public void onCompleted() {
                done.countDown();
            }
        });

        try {
            for (int i = 0; i < rounds; i++) {
                final StreamMetricsMessage.Builder request = loadMessage(external);
                final long now = System.currentTimeMillis();
                for (Metrics.MetricFamily.Builder family : request.getEnvoyMetricsBuilderList()) {
                    for (Metrics.Metric.Builder metric : family.getMetricBuilderList()) {
                        metric.setTimestampMs(now);
                        switch (family.getType()) {
                            case COUNTER:
                                metric.getCounterBuilder()
                                      .setValue(metric.getCounter().getValue() + i * 20L);
                                break;
                            case GAUGE:
                                metric.getGaugeBuilder()
                                      .setValue(metric.getGauge().getValue() + (i % 5));
                                break;
                            case HISTOGRAM:
                                reshapeHistogram(family.getName(), metric.getHistogramBuilder(), i);
                                break;
                            default:
                                break;
                        }
                    }
                }
                in.onNext(request.build());
                Thread.sleep(args.length > 3 ? Long.parseLong(args[3]) : 300L);
            }
        } finally {
            in.onCompleted();
            done.await(10, TimeUnit.SECONDS);
            channel.shutdownNow();
        }
    }

    static void reshapeHistogram(final String familyName,
                                 final Metrics.Histogram.Builder histogram,
                                 final int round) {
        final double[] bounds;
        final double[] cumFrac;
        final double meanMs;
        if (familyName.contains("cx_connect")) {
            bounds = CX_CONNECT_BOUNDS_MS;
            cumFrac = CX_CONNECT_CUM_FRAC;
            meanMs = 14.0;
        } else if (familyName.contains("rq_time")) {
            bounds = RQ_TIME_BOUNDS_MS;
            cumFrac = RQ_TIME_CUM_FRAC;
            meanMs = 5.5;
        } else {
            return;
        }

        HistogramAccumulator acc = HISTOGRAMS.get(familyName);
        if (acc == null) {
            acc = new HistogramAccumulator();
            acc.cumulative = new long[bounds.length];
            if (histogram.getBucketCount() == bounds.length) {
                for (int b = 0; b < bounds.length; b++) {
                    acc.cumulative[b] = histogram.getBucket(b).getCumulativeCount();
                }
            } else {
                final long total = Math.max(histogram.getSampleCount(), 1L);
                long prev = 0L;
                for (int b = 0; b < bounds.length; b++) {
                    long at = Math.round(cumFrac[b] * total);
                    at = Math.max(at, prev);
                    acc.cumulative[b] = at;
                    prev = at;
                }
            }
            acc.sampleCount = histogram.getSampleCount();
            acc.sampleSum = histogram.getSampleSum();
            HISTOGRAMS.put(familyName, acc);
        }

        // Keep each finite `le` bucket's per-minute increase large enough for p90/p99 ranks.
        final long perRound = 100L;
        double prevFrac = 0.0;
        for (int b = 0; b < bounds.length; b++) {
            final double slice = cumFrac[b] - prevFrac;
            prevFrac = cumFrac[b];
            final long inc = Math.max(0L, Math.round(perRound * slice));
            for (int j = b; j < bounds.length; j++) {
                acc.cumulative[j] += inc;
            }
        }
        acc.sampleCount += perRound;
        acc.sampleSum += perRound * meanMs;

        histogram.clearBucket();
        for (int b = 0; b < bounds.length; b++) {
            double upper = bounds[b];
            if (Double.isInfinite(upper)) {
                upper = PROMETHEUS_INF;
            }
            histogram.addBucketBuilder()
                       .setUpperBound(upper)
                       .setCumulativeCount(acc.cumulative[b]);
        }
        histogram.setSampleCount(acc.sampleCount);
        histogram.setSampleSum(acc.sampleSum + round * 0.01);
    }

    private static StreamMetricsMessage.Builder loadMessage(final Path external) throws Exception {
        final StreamMetricsMessage.Builder request = StreamMetricsMessage.newBuilder();
        if (external != null && Files.isRegularFile(external)) {
            try (InputStreamReader reader = new InputStreamReader(Files.newInputStream(external))) {
                TextFormat.getParser().merge(reader, request);
            }
            return request;
        }
        try (InputStreamReader reader = new InputStreamReader(openResource("envoy-metric-histogram-ab.msg"))) {
            TextFormat.getParser().merge(reader, request);
        }
        return request;
    }

    private static InputStream openResource(final String name) {
        InputStream in = Thread.currentThread().getContextClassLoader().getResourceAsStream(name);
        if (in == null) {
            in = EnvoyHistogramAbInjector.class.getResourceAsStream("/" + name);
        }
        if (in == null) {
            throw new IllegalStateException("Missing resource " + name);
        }
        return in;
    }
}