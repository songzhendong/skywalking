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

package org.apache.skywalking.oap.server.dsl.tester.mal;

import com.google.common.collect.ImmutableMap;
import org.apache.skywalking.oap.meter.analyzer.v2.Analyzer;
import org.apache.skywalking.oap.meter.analyzer.v2.dsl.Sample;
import org.apache.skywalking.oap.meter.analyzer.v2.dsl.SampleFamily;
import org.apache.skywalking.oap.meter.analyzer.v2.dsl.SampleFamilyBuilder;
import org.apache.skywalking.oap.server.core.analysis.meter.MeterEntity;
import org.apache.skywalking.oap.server.core.analysis.meter.MeterSystem;
import org.apache.skywalking.oap.server.core.analysis.meter.function.AcceptableValue;
import org.apache.skywalking.oap.server.core.analysis.meter.function.BucketedValues;
import org.apache.skywalking.oap.server.core.analysis.meter.function.PercentileArgument;
import org.apache.skywalking.oap.server.core.analysis.worker.MetricsStreamProcessor;
import org.apache.skywalking.oap.server.core.config.NamingControl;
import org.apache.skywalking.oap.server.core.config.group.EndpointNameGrouping;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;

import static com.google.common.collect.ImmutableMap.of;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Analyzer-level coverage for Envoy cluster histogram percentiles: millisecond bucket bounds
 * and percentile ranks must assemble {@link BucketedValues} without error.
 */
@ExtendWith(MockitoExtension.class)
class EnvoyClusterHistogramPercentileAnalyzerTest {

    @Mock
    private MeterSystem meterSystem;

    @BeforeAll
    static void setUpNaming() {
        MeterEntity.setNamingControl(new NamingControl(512, 512, 512, new EndpointNameGrouping()));
    }

    @AfterAll
    static void tearDownNaming() {
        MeterEntity.setNamingControl(null);
    }

    @Test
    void analyseUpstreamRqTimePercentileWithMillisecondBuckets() {
        final AcceptableValue<PercentileArgument> sink = mock(AcceptableValue.class);
        when(meterSystem.buildMetrics(anyString(), eq(PercentileArgument.class))).thenReturn(sink);
        doNothing().when(meterSystem).create(anyString(), anyString(), any());
        doNothing().when(meterSystem).doStreamingCalculation(any());

        final Analyzer analyzer = Analyzer.build(
            "envoy_cluster_up_rq_time_percentile",
            null,
            "envoy_cluster_metrics.tagMatch('metrics_name', '.+upstream_rq_time')"
                + ".sum(['app', 'instance', 'cluster_name', 'le'])"
                + ".histogram(\"le\", TimeUnit.MILLISECONDS)"
                + ".histogram_percentile([50, 90, 99])"
                + ".instance(['app'], ['instance'], Layer.MESH_DP)",
            meterSystem
        );

        final ImmutableMap<String, SampleFamily> input = of(
            "envoy_cluster_metrics",
            SampleFamilyBuilder.newBuilder(
                bucket("cluster.outbound|reviews.upstream_rq_time", "reviews", "pod-1", "reviews", "1", 5),
                bucket("cluster.outbound|reviews.upstream_rq_time", "reviews", "pod-1", "reviews", "5", 20),
                bucket("cluster.outbound|reviews.upstream_rq_time", "reviews", "pod-1", "reviews", "10", 25)
            ).build()
        );

        try (MockedStatic<MetricsStreamProcessor> ignored = mockStatic(MetricsStreamProcessor.class)) {
            final MetricsStreamProcessor processor = mock(MetricsStreamProcessor.class);
            ignored.when(MetricsStreamProcessor::getInstance).thenReturn(processor);
            assertDoesNotThrow(() -> analyzer.analyse(input));
        }

        final ArgumentCaptor<PercentileArgument> captor = ArgumentCaptor.forClass(PercentileArgument.class);
        verify(sink).accept(any(MeterEntity.class), captor.capture());
        final BucketedValues buckets = captor.getValue().getBucketedValues();
        assertArrayEquals(new long[] {1L, 5L, 10L}, buckets.getBuckets());
        assertArrayEquals(new long[] {5L, 20L, 25L}, buckets.getValues());
        assertArrayEquals(new int[] {50, 90, 99}, captor.getValue().getRanks());
    }

    private static Sample bucket(final String metricsName,
                                 final String app,
                                 final String instance,
                                 final String cluster,
                                 final String le,
                                 final double count) {
        return Sample.builder()
            .name("envoy_cluster_metrics")
            .labels(of(
                "metrics_name", metricsName,
                "app", app,
                "instance", instance,
                "cluster_name", cluster,
                "le", le
            ))
            .value(count)
            .build();
    }
}