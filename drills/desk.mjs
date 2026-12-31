import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';

const frontend = process.env.DEERFLOW_FRONTEND || '.runtime/frontend';
const require = createRequire(resolve(frontend, 'package.json'));
const {chromium} = require('@playwright/test');
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  page.on('pageerror', error => console.error(error));
  const button = name => page.getByRole('button', {name, exact:true});
  const visible = text => page.getByText(text, {exact:true}).waitFor({timeout:90000});
  const suffix = Date.now();
  const first = 'heron-' + suffix, second = 'crane-' + suffix;
  await page.goto(process.argv[2]);
  for (const [name, message] of [[first, 'cedar'], [second, 'birch']]) {
    await page.getByLabel('Bot 名称').fill(name);
    await button('创建').click();
    await page.getByRole('heading', {name}).waitFor();
    await page.getByLabel('消息').fill(message);
    await button('发送').click();
    await visible(message);
  }
  await visible('Heron: birch');
  assert.equal(await page.getByText('cedar').count(), 0);
  await button(first).click();
  await visible('Heron: cedar');
  await page.reload();
  await visible('Heron: cedar');
  assert.equal(await page.getByText('birch').count(), 0);
  assert.equal(await page.getByRole('link').getAttribute('href'), 'http://localhost:2026/workspace/chats/new');
  console.log('PASS two independent Bots, switch and reload');
} finally {
  await browser.close();
}
