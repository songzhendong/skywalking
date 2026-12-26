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
# Regenerate docs/en/setup/backend/images/dolphinscheduler/*.png
$ErrorActionPreference = "Stop"
$RepoRoot = (git -C $PSScriptRoot rev-parse --show-toplevel)
$Capture = Join-Path $RepoRoot "test/e2e-v2/cases/dolphinscheduler/doc-screenshots/capture.mjs"
$Demo = Join-Path $RepoRoot "local-demo/dolphinscheduler"
$UiRepo = "C:\Users\Administrator\skywalking-horizon-ui-ds"

function Test-HttpOk($url) {
  try { return (Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 8).StatusCode -eq 200 }
  catch { return $false }
}

if (-not (Test-HttpOk "http://127.0.0.1:12800/healthcheck")) {
  Write-Host "OAP not ready. Run:  cd $Demo ; .\boot-mock-ui.ps1"
  exit 1
}

& (Join-Path $PSScriptRoot "ensure-bff.ps1")
if (-not (Test-HttpOk "http://127.0.0.1:8081/api/auth/health")) {
  Write-Error "BFF :8081 down. Also start Vite :9091 (boot-mock-ui.ps1)."
}

if (-not (Test-NetConnection 127.0.0.1 -Port 9091 -WarningAction SilentlyContinue).TcpTestSucceeded) {
  Write-Error "UI :9091 not listening."
}

Push-Location $Demo
if (-not (Test-Path "node_modules/playwright")) {
  Write-Host "Installing playwright under local-demo/dolphinscheduler..."
  npm install playwright --no-save
}
$env:PLAYWRIGHT_ROOT = (Resolve-Path ".").Path
node $Capture
$code = $LASTEXITCODE
Pop-Location
exit $code