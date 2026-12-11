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
 *
 */

package org.apache.skywalking.oap.server.receiver.envoy.metrics.adapters;

import io.prometheus.client.Metrics;
import lombok.SneakyThrows;
import org.apache.skywalking.oap.server.library.util.FieldsHelper;
import org.apache.skywalking.oap.server.library.util.prometheus.metrics.Histogram;
import org.apache.skywalking.oap.server.receiver.envoy.EnvoyMetricReceiverConfig;
import org.apache.skywalking.oap.server.testing.util.ReflectUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;

public class ProtoMetricFamily2MetricsAdapterTest {

    private ClusterManagerMetricsAdapter clusterManagerMetricsAdapter;
    private ListenerMetricsAdapter listenerMetricsAdapter;

    @SneakyThrows
    @BeforeEach
    public void setUp() {
        ReflectUtil.setInternalState(FieldsHelper.forClass(getClass()), "initialized", false);
        EnvoyMetricReceiverConfig config = new EnvoyMetricReceiverConfig();
        clusterManagerMetricsAdapter = new ClusterManagerMetricsAdapter(config);
        listenerMetricsAdapter = new ListenerMetricsAdapter();
        FieldsHelper.forClass(config.serviceMetaInfoFactory().clazz()).init("metadata-service-mapping.yaml");
    }

    @Test
    public void histogramCarriesEnvoyTimestampMs() {
        final long timestampMs = 1_609_459_200_000L;
        final Metrics.MetricFamily family = Metrics.MetricFamily.newBuilder()
            .setName("envoy.test_latency")
            .setType(Metrics.MetricType.HISTOGRAM)
            .addMetric(Metrics.Metric.newBuilder()
                .setTimestampMs(timestampMs)
                .setHistogram(Metrics.Histogram.newBuilder()
                    .setSampleCount(10)
                    .setSampleSum(1.5)
                    .addBucket(Metrics.Bucket.newBuilder()
                        .setUpperBound(1.0)
                        .setCumulativeCount(5)
                        .build())
                    .build())
                .build())
            .build();

        final ProtoMetricFamily2MetricsAdapter adapter = new ProtoMetricFamily2MetricsAdapter(
            family, clusterManagerMetricsAdapter, listenerMetricsAdapter);

        final List<Histogram> histograms = adapter.adapt()
            .filter(Histogram.class::isInstance)
            .map(Histogram.class::cast)
            .collect(toList());

        assertThat(histograms).hasSize(1);
        assertThat(histograms.get(0).getTimestamp()).isEqualTo(timestampMs);
    }

    @Test
    public void histogramNormalizesNanosecondTimestampLikeGaugeAndCounter() {
        final long timestampNs = 1_609_459_200_000_000_000L;
        final long expectedMs = timestampNs / 1_000_000;
        final Metrics.MetricFamily family = Metrics.MetricFamily.newBuilder()
            .setName("envoy.test_latency")
            .setType(Metrics.MetricType.HISTOGRAM)
            .addMetric(Metrics.Metric.newBuilder()
                .setTimestampMs(timestampNs)
                .setHistogram(Metrics.Histogram.newBuilder()
                    .setSampleCount(1)
                    .setSampleSum(0.1)
                    .addBucket(Metrics.Bucket.newBuilder()
                        .setUpperBound(Double.POSITIVE_INFINITY)
                        .setCumulativeCount(1)
                        .build())
                    .build())
                .build())
            .build();

        final ProtoMetricFamily2MetricsAdapter adapter = new ProtoMetricFamily2MetricsAdapter(
            family, clusterManagerMetricsAdapter, listenerMetricsAdapter);

        final Histogram histogram = adapter.adapt()
            .filter(Histogram.class::isInstance)
            .map(Histogram.class::cast)
            .findFirst()
            .orElseThrow();

        assertThat(histogram.getTimestamp()).isEqualTo(expectedMs);
    }
}