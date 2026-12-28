import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import {chromium} from 'playwright';

const browser = await chromium.launch({args: ['--disable-gpu']});
try {
  const origin = 'http://127.0.0.1:' + process.env.API_PORT;
  const page = await browser.newPage({
    httpCredentials: { username: 'demo', password: process.env.DEMO_AUTH_PASSWORD },
  });
  page.setDefaultTimeout(15000);
  await page.goto(origin);
  await page.locator('input[type=file]').setInputFiles('samples/invalid/partial-import.csv');
  await page.getByRole('button', {name: 'Upload', exact: true}).click();
  await page.getByText('Partially completed', {exact: true}).first().waitFor();
  await page.getByRole('link', {name: 'Open import details'}).click();
  await page.waitForURL('**/imports/*');
  await page.reload();
  const [download] = await Promise.all([
    page.waitForEvent('download'),
    page.getByRole('link', {name: 'Download error report'}).click(),
  ]);
  const hash = createHash('sha256').update(await readFile(await download.path())).digest('hex');
  const fixtures = JSON.parse(await readFile('samples/expectations.json', 'utf8'));
  assert.equal(hash, fixtures.cases.find(x => x.path.endsWith('/partial-import.csv')).report.sha256);
  console.log('PASS authenticated upload, detail reload and CSV download');
  const [response] = await Promise.all([
    page.waitForResponse(r => r.url() === origin + '/api/openapi.json' && r.status() === 200),
    page.goto(origin + '/api/docs'),
  ]);
  assert.equal((await response.json()).openapi, '3.1.0');
  await page.getByText('Bulk Data Pipeline API', {exact: true}).first().waitFor();
  console.log('PASS Scalar renders the protected contract');
} finally {
  await browser.close();
}
