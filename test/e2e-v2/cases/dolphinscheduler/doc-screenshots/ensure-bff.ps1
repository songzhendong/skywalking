# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# (Re)start Horizon BFF on :8081 for doc screenshots. Idempotent.
$ErrorActionPreference = "Stop"
$UiRepo = "C:\Users\Administrator\skywalking-horizon-ui-ds"

function Test-HttpOk($url) {
  try { return (Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 6).StatusCode -eq 200 }
  catch { return $false }
}

Push-Location $UiRepo
pnpm --filter @skywalking-horizon-ui/api-client run build | Out-Null
Pop-Location

if (Test-HttpOk "http://127.0.0.1:8081/api/health") {
  # Probe OAP reachability via a template-heavy route (requires session — health is enough if freshly started)
  return
}

$listen = Get-NetTCPConnection -LocalPort 8081 -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
if ($listen) {
  Stop-Process -Id $listen.OwningProcess -Force -ErrorAction SilentlyContinue
  Start-Sleep -Seconds 2
}

$env:HORIZON_CONFIG = Join-Path $UiRepo "horizon.yaml"
$env:HORIZON_TEMPLATES_MODE = "readonly"
$env:HORIZON_OAP_QUERY_URL = "http://127.0.0.1:12800"
$env:HORIZON_OAP_ADMIN_URL = "http://127.0.0.1:17128"
$env:HORIZON_AUTH_BACKEND = "local"
$env:HORIZON_AUTH_LOCAL_USERS = (Get-Content (Join-Path $UiRepo ".claude\skills\local-boot\dev-users.json") -Raw).Trim()
$env:HORIZON_PUBLIC_URL = "http://127.0.0.1:9091"
$env:NODE_ENV = "development"

Start-Process -FilePath "pnpm.cmd" -ArgumentList "exec", "tsx", "src/server.ts" `
  -WorkingDirectory (Join-Path $UiRepo "apps\bff") -WindowStyle Minimized
$deadline = (Get-Date).AddMinutes(2)
while ((Get-Date) -lt $deadline) {
  if (Test-HttpOk "http://127.0.0.1:8081/api/health") { return }
  Start-Sleep -Seconds 2
}
Write-Error "BFF did not become healthy on :8081"