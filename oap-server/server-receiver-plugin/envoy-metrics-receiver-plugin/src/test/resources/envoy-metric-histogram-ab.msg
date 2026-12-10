# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# A/B inject: GAUGE + HISTOGRAM (upstream_rq_time / upstream_cx_connect_ms); injector sets timestamp_ms.
identifier {
  node {
    id: "envoy-ab-sidecar"
    cluster: "Kubernetes"
    metadata {
      fields {
        key: "NAME"
        value { string_value: "envoy-ab-sidecar" }
      }
      fields {
        key: "NAMESPACE"
        value { string_value: "default" }
      }
      fields {
        key: "LABELS"
        value {
          struct_value {
            fields {
              key: "app"
              value { string_value: "reviews" }
            }
            fields {
              key: "service.istio.io/canonical-name"
              value { string_value: "reviews" }
            }
            fields {
              key: "service.istio.io/canonical-revision"
              value { string_value: "v1" }
            }
          }
        }
      }
    }
  }
}
envoy_metrics [
  {
    name: "server.memory_heap_size"
    type: GAUGE
    metric [
      {
        gauge { value: 4194304 }
        timestamp_ms: 0
      }
    ]
  },
  {
    name: "cluster.outbound|9080||reviews.default.svc.cluster.local.upstream_rq_time"
    type: HISTOGRAM
    metric [
      {
        histogram {
          sample_count: 120
          sample_sum: 660.0
          bucket [
            { upper_bound: 1.0 cumulative_count: 12 },
            { upper_bound: 2.0 cumulative_count: 30 },
            { upper_bound: 5.0 cumulative_count: 66 },
            { upper_bound: 10.0 cumulative_count: 94 },
            { upper_bound: 25.0 cumulative_count: 112 },
            { upper_bound: 50.0 cumulative_count: 118 },
            { upper_bound: 100.0 cumulative_count: 120 },
            { upper_bound: 1.7976931348623157e+308 cumulative_count: 120 }
          ]
        }
        timestamp_ms: 0
      }
    ]
  },
  {
    name: "cluster.outbound|9080||reviews.default.svc.cluster.local.upstream_cx_connect_ms"
    type: HISTOGRAM
    metric [
      {
        histogram {
          sample_count: 80
          sample_sum: 1120.0
          bucket [
            { upper_bound: 1.0 cumulative_count: 8 },
            { upper_bound: 5.0 cumulative_count: 22 },
            { upper_bound: 10.0 cumulative_count: 42 },
            { upper_bound: 25.0 cumulative_count: 72 },
            { upper_bound: 50.0 cumulative_count: 78 },
            { upper_bound: 100.0 cumulative_count: 80 },
            { upper_bound: 1.7976931348623157e+308 cumulative_count: 80 }
          ]
        }
        timestamp_ms: 0
      }
    ]
  }
]