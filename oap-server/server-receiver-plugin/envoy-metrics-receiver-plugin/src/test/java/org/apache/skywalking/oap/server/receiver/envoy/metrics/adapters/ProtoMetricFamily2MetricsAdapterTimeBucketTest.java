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

package org.apache.skywalking.oap.server.receiver.envoy.metrics.adapters;

import com.google.common.collect.ImmutableMap;
import io.prometheus.client.Metrics;
import lombok.SneakyThrows;
import org.apache.skywalking.oap.meter.analyzer.v2.dsl.Sample;
import org.apache.skywalking.oap.meter.analyzer.v2.prometheus.PrometheusMetricConverter;
import org.apache.skywalking.oap.server.core.analysis.TimeBucket;
import org.apache.skywalking.oap.server.library.util.FieldsHelper;
import org.apache.skywalking.oap.server.library.util.prometheus.metrics.Histogram;
import org.apache.skywalking.oap.server.receiver.envoy.EnvoyMetricReceiverConfig;
import org.apache.skywalking.oap.server.testing.util.ReflectUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end within the JVM: envoy HISTOGRAM timestamp must land in the current-minute bucket after conversion.
 */
public class ProtoMetricFamily2MetricsAdapterTimeBucketTest {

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
    public void histogramSamplesUseCurrentMinuteBucketNotEpoch() {
        final long timestampMs = System.currentTimeMillis();
        final Metrics.MetricFamily family = Metrics.MetricFamily.newBuilder()
            .setName("cluster.outbound|9080||reviews.default.svc.cluster.local.upstream_rq_time")
            .setType(Metrics.MetricType.HISTOGRAM)
            .addMetric(Metrics.Metric.newBuilder()
                .setTimestampMs(timestampMs)
                .setHistogram(Metrics.Histogram.newBuilder()
                    .setSampleCount(10)
                    .setSampleSum(2.5)
                    .addBucket(Metrics.Bucket.newBuilder()
                        .setUpperBound(1.0)
                        .setCumulativeCount(4)
                        .build())
                    .addBucket(Metrics.Bucket.newBuilder()
                        .setUpperBound(Double.POSITIVE_INFINITY)
                        .setCumulativeCount(10)
                        .build())
                    .build())
                .build())
            .build();

        final ProtoMetricFamily2MetricsAdapter adapter = new ProtoMetricFamily2MetricsAdapter(
            family, clusterManagerMetricsAdapter, listenerMetricsAdapter);

        final Histogram histogram = (Histogram) adapter.adapt()
            .filter(Histogram.class::isInstance)
            .findFirst()
            .orElseThrow();

        final long expectedMinute = TimeBucket.getMinuteTimeBucket(timestampMs);
        final ImmutableMap<String, org.apache.skywalking.oap.meter.analyzer.v2.dsl.SampleFamily> families =
            PrometheusMetricConverter.convertPromMetricToSampleFamily(java.util.stream.Stream.of(histogram));

        assertThat(families).isNotEmpty();
        final Sample[] bucketSamples = families.values().iterator().next().samples;
        assertThat(bucketSamples.length).isGreaterThan(0);
        for (Sample sample : bucketSamples) {
            assertThat(TimeBucket.getMinuteTimeBucket(sample.getTimestamp()))
                .as("bucket sample timestamp")
                .isEqualTo(expectedMinute);
        }
        assertThat(TimeBucket.getMinuteTimeBucket(histogram.getTimestamp())).isEqualTo(expectedMinute);
        assertThat(TimeBucket.getMinuteTimeBucket(histogram.getTimestamp())).isGreaterThan(197001010000L);
    }
}