import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const frontend = process.env.DEERFLOW_FRONTEND || '.runtime/frontend';
const require = createRequire(resolve(frontend, 'package.json'));
const {chromium} = require('@playwright/test');
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  await page.goto(process.argv[2]);
  const queued = await page.evaluate(() => navigator.sendBeacon('/messages', JSON.stringify({id: '1', text: 'second'})));
  await page.close();
  assert.ok(queued);
} finally {
  await browser.close();
}
