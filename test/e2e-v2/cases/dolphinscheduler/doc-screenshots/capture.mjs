/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/**
 * Capture DolphinScheduler Horizon screenshots for backend-dolphinscheduler-monitoring.md
 * Prereq: ds-mock-ui stack (OAP :12800) + Horizon BFF :8081 + UI :9091.
 *
 * Run: test/e2e-v2/cases/dolphinscheduler/doc-screenshots/retake.ps1
 */
import fs from 'fs';
import path from 'path';
import { createRequire } from 'module';
import { fileURLToPath } from 'url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '../../../../..');
const PLAYWRIGHT_ROOT =
  process.env.PLAYWRIGHT_ROOT || path.join(REPO_ROOT, 'local-demo/dolphinscheduler');
const require = createRequire(path.join(PLAYWRIGHT_ROOT, 'package.json'));
const { chromium } = require('playwright');
const OUT = path.join(REPO_ROOT, 'docs/en/setup/backend/images/dolphinscheduler');
const UI = process.env.HORIZON_UI_URL || 'http://127.0.0.1:9091';
const BFF = process.env.HORIZON_BFF_URL || 'http://127.0.0.1:8081';
const CLUSTER = 'ds-cluster';

const EXPECTED = {
  service: [
    'Task Success / Fail / Timeout',
    'Workflow Success / Fail',
    'Commands Created / Workflow Submit',
  ],
  'ds-master-1': [
    'Master Overload',
    'Commands Consumed',
    'Failover Checks',
    'RPC Exceptions',
  ],
  'ds-worker-1': [
    'Worker Tasks / Queue / Active Threads',
    'Worker CPU / JVM Memory',
    'Worker Free Memory',
    'Worker Overload / Full Submit Queue',
  ],
};

fs.mkdirSync(OUT, { recursive: true });

async function preflight() {
  const tips = [
    'Stack: local-demo/dolphinscheduler/boot-mock-ui.ps1',
    'BFF TalClient error: pnpm --filter @skywalking-horizon-ui/api-client build (in horizon-ui repo)',
    '8081 in use but dead: stop stale node on 8081, restart BFF + Vite',
  ];
  const fail = (msg) => {
    console.error('PREFLIGHT FAILED:', msg);
    tips.forEach((t) => console.error('  -', t));
    process.exit(1);
  };
  try {
    const uiRes = await fetch(UI, { redirect: 'manual' });
    if (!uiRes.ok && uiRes.status !== 302) fail(`UI ${UI} returned ${uiRes.status}`);
  } catch (e) {
    fail(`UI ${UI} not reachable (${e.message})`);
  }
  try {
    const bffRes = await fetch(`${BFF}/api/auth/health`);
    if (!bffRes.ok) fail(`BFF ${BFF}/api/auth/health returned ${bffRes.status}`);
  } catch (e) {
    fail(`BFF ${BFF} not reachable (${e.message})`);
  }
  try {
    const oapRes = await fetch('http://127.0.0.1:12800/healthcheck');
    if (!oapRes.ok) fail(`OAP healthcheck returned ${oapRes.status}`);
  } catch (e) {
    fail(`OAP :12800 not reachable (${e.message})`);
  }
}

function assertContains(body, needles, ctx) {
  const missing = needles.filter((n) => !body.toLowerCase().includes(n.toLowerCase()));
  if (missing.length) {
    console.error(`VERIFY FAILED (${ctx}): missing on page:`, missing.join(', '));
    process.exitCode = 1;
  }
}

async function login(page) {
  await page.goto(`${UI}/login`, { waitUntil: 'domcontentloaded' });
  await page.waitForTimeout(1200);
  await page.locator('input[type="text"], input[name="username"]').first().fill('admin');
  await page.locator('input[type="password"]').first().fill('admin');
  await page
    .locator('button[type="submit"], button:has-text("Sign"), button:has-text("Login")')
    .first()
    .click();
  await page.waitForTimeout(2000);
}

/** Wait until bundled layer templates + OAP link are ready (avoids "Initializing…" screenshots). */
async function waitHorizonReady(page, hint = '') {
  const deadline = Date.now() + 90_000;
  while (Date.now() < deadline) {
    const body = await page.locator('body').innerText();
    if (
      !body.includes('Initializing') &&
      !/\boffline\b/i.test(body) &&
      !body.includes('Loading layer registry')
    ) {
      return;
    }
    await page.waitForTimeout(2000);
    if (Date.now() % 10_000 < 2500) {
      await page.reload({ waitUntil: 'domcontentloaded' }).catch(() => {});
      await page.waitForTimeout(1500);
    }
  }
  throw new Error(`Horizon UI not ready (still initializing/offline) ${hint}`);
}

function pageLooksEmpty(body) {
  if (body.includes('no data for the selected time') || body.includes('There is no data')) return true;
  if (/\bno data\b/i.test(body) && body.toLowerCase().includes('task success')) return true;
  const kpiDash =
    (body.match(/RUNNING WORKFLOWS[\s\S]{0,80}?—/i) || body.match(/PREPARED TASKS[\s\S]{0,80}?—/i));
  return Boolean(kpiDash);
}

async function ensureHotStage(page) {
  /** Mock OTLP lands in hot/warm; Cold-only mode returns empty charts/KPIs. */
  const turnOff = page.getByRole('button', { name: /turn cold off/i }).first();
  if (await turnOff.isVisible().catch(() => false)) {
    await turnOff.click();
    await page.waitForTimeout(2000);
    return;
  }
  const coldOnly = (await page.locator('body').innerText()).includes('Cold-only read is active');
  if (coldOnly) {
    const anyCold = page.getByRole('button', { name: /cold/i }).first();
    if (await anyCold.isVisible().catch(() => false)) {
      await anyCold.click();
      await page.waitForTimeout(2000);
    }
  }
}

async function waitPanelTitles(page, titles, hint) {
  await waitHorizonReady(page, hint);
  await ensureHotStage(page);
  const deadline = Date.now() + 120_000;
  while (Date.now() < deadline) {
    const body = await page.locator('body').innerText();
    const hasTitles = titles.every((t) => body.toLowerCase().includes(t.toLowerCase()));
    if (hasTitles && !pageLooksEmpty(body)) return;
    await page.waitForTimeout(2000);
    if (Date.now() % 12_000 < 2500) {
      await ensureHotStage(page);
    }
  }
  const body = await page.locator('body').innerText();
  const missing = titles.filter((t) => !body.toLowerCase().includes(t.toLowerCase()));
  if (missing.length) {
    throw new Error(`missing panels (${hint}): ${missing.join(', ')}`);
  }
  throw new Error(`panels visible but no chart/KPI data (${hint}); try mock-sender rebuild + disable OAP Cold`);
}

async function pickCluster(page) {
  const pill = page.getByRole('button', { name: new RegExp(CLUSTER, 'i') }).first();
  if (await pill.isVisible().catch(() => false)) return true;
  const trigger = page
    .locator('button, [role="combobox"]')
    .filter({ hasText: /ds-|cluster|DOLPHINSCHEDULER/i })
    .first();
  if (await trigger.count()) {
    await trigger.click();
    await page.waitForTimeout(400);
  }
  const opt = page.getByText(CLUSTER, { exact: false }).first();
  if (await opt.count()) {
    await opt.click();
    await page.waitForTimeout(2500);
    return true;
  }
  return false;
}

async function shot(page, fileName, { fullPage = true } = {}) {
  const file = path.join(OUT, fileName);
  await page.screenshot({ path: file, fullPage });
  console.log('wrote', file);
  return file;
}

async function shotVerified(page, fileName, titles, hint) {
  try {
    await waitPanelTitles(page, titles, hint);
    await page.evaluate(() => window.scrollTo(0, 0));
    await page.waitForTimeout(500);
    await shot(page, fileName, { fullPage: true });
    return true;
  } catch (e) {
    console.error('skip', fileName, '-', e.message);
    process.exitCode = 1;
    return false;
  }
}

async function pickComponent(page, name) {
  const row = page.locator('button, a, [role="button"], [role="option"], li, tr').filter({
    hasText: new RegExp(`^${name}$`),
  });
  const n = await row.count();
  for (let i = 0; i < n; i++) {
    const el = row.nth(i);
    if (await el.isVisible()) {
      await el.click();
      await page.waitForTimeout(3000);
      return true;
    }
  }
  const fallback = page.getByText(name, { exact: true });
  const m = await fallback.count();
  for (let i = 0; i < m; i++) {
    const el = fallback.nth(i);
    if (await el.isVisible()) {
      await el.click();
      await page.waitForTimeout(3000);
      return true;
    }
  }
  return false;
}

async function main() {
  await preflight();
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  page.setDefaultTimeout(25000);

  await login(page);
  await page.goto(`${UI}/layer/dolphinscheduler/service`, { waitUntil: 'domcontentloaded' });
  await waitHorizonReady(page, 'after login');
  await pickCluster(page);
  await ensureHotStage(page);
  await shotVerified(page, 'horizon-dolphinscheduler-service.png', EXPECTED.service, 'service dashboard');

  await page.goto(`${UI}/layer/dolphinscheduler/instance`, { waitUntil: 'domcontentloaded' });
  await waitHorizonReady(page, 'instance tab');
  await pickCluster(page);
  await page.waitForSelector('text=ds-master-1', { timeout: 60_000 }).catch(() => {
    console.error('components list not visible (ds-master-1)');
    process.exitCode = 1;
  });

  for (const [inst, file] of [
    ['ds-master-1', 'horizon-dolphinscheduler-component-master.png'],
    ['ds-worker-1', 'horizon-dolphinscheduler-component-worker.png'],
  ]) {
    if (!(await pickComponent(page, inst))) {
      console.error('could not select component', inst, '(keeping existing PNG if any)');
      process.exitCode = 1;
      continue;
    }
    await ensureHotStage(page);
    await page.waitForTimeout(2000);
    await shotVerified(page, file, EXPECTED[inst], inst);
  }

  const mapFile = 'horizon-infra-3d-map-dolphinscheduler.png';
  const mapPath = path.join(OUT, mapFile);
  await page.goto(`${UI}/3d/map`, { waitUntil: 'domcontentloaded' });
  await waitHorizonReady(page, '3d map');
  await page.waitForTimeout(5000);
  const mapBody = await page.locator('body').innerText();
  if (mapBody.includes('DolphinScheduler')) {
    await page.evaluate(() => window.scrollTo(0, 0));
    await shot(page, mapFile, { fullPage: false });
  } else if (fs.existsSync(mapPath)) {
    console.warn('WARN: 3D map missing DolphinScheduler — keeping existing', mapFile);
  } else {
    console.warn('WARN: 3D map missing DolphinScheduler — capture anyway');
    await shot(page, mapFile, { fullPage: false });
  }

  await browser.close();
  console.log('DONE ->', OUT);
  if (process.exitCode) process.exit(process.exitCode);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});