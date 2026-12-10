import { test, expect } from '@grafana/plugin-e2e';

const FROM = Date.UTC(2024, 0, 1);
const TO = FROM + 10 * 60 * 1000;

// The backend sends nanos only for pages that hold a sub-millisecond timestamp.
const logsResponse = (rows: Array<[number, string, string]>, withNanos: boolean) => ({
  results: {
    A: {
      status: 200,
      frames: [
        {
          schema: {
            refId: 'A',
            meta: { type: 'log-lines', typeVersion: [0, 0], preferredVisualisationType: 'logs' },
            fields: [
              { name: 'timestamp', type: 'time', typeInfo: { frame: 'time.Time' } },
              { name: 'body', type: 'string', typeInfo: { frame: 'string' } },
              { name: 'id', type: 'string', typeInfo: { frame: 'string' } },
            ],
          },
          data: {
            values: [rows.map(([time]) => time), rows.map(([, body]) => body), rows.map(([, , id]) => id)],
            ...(withNanos && { nanos: [rows.map(() => 500000), null, null] }),
          },
        },
      ],
    },
  },
});

test('loads an older page of SQL logs in Explore from the line the first page ends at, when only the first page has nanoseconds', async ({
  createDataSource,
  page,
  request,
}) => {
  const ds = await createDataSource({ type: 'nominal-nominalds-datasource', name: `Nominal logs E2E ${Date.now()}` });
  let scrollQuery: { scrollId?: string } | undefined;
  try {
    await page.route('**/api/ds/query*', async (route) => {
      const firstPage = Number(route.request().postDataJSON().to) === TO;
      if (!firstPage) {
        scrollQuery ??= route.request().postDataJSON().queries[0];
      }
      const rows: Array<[number, string, string]> = firstPage
        ? Array.from({ length: 100 }, (_, i) => [TO - i * 1000, `newer line ${i}`, `line-${i}`])
        : [[FROM + 60000, 'oldest line', 'line-oldest']];
      await route.fulfill({ json: logsResponse(rows, firstPage) });
    });
    const query = { refId: 'A', datasource: { type: ds.type, uid: ds.uid }, queryType: 'sql', format: 'logs', rawSql: 'SELECT 1' };
    const panes = { a: { datasource: ds.uid, queries: [query], range: { from: String(FROM), to: String(TO) } } };
    await page.goto(`/explore?schemaVersion=1&panes=${encodeURIComponent(JSON.stringify(panes))}`);
    const newest = page.getByText('newer line 0', { exact: true });
    await expect(newest).toBeVisible();
    const dialog = page.getByRole('dialog', { name: /what's new in grafana/i });
    if (await dialog.isVisible().catch(() => false)) {
      await dialog.getByRole('button', { name: /^close$/i }).click();
      await expect(dialog).toBeHidden({ timeout: 10000 });
    }

    // Grafana ignores a wheel or scroll at the end of the list within 500 ms of the previous one,
    // and the load-more row it adds moves the end. Clicking the row avoids waiting out that window.
    await newest.hover();
    await page.mouse.wheel(0, 3000);
    await page.getByRole('button', { name: 'Scroll to load more' }).click();
    // Grafana 13.1 scrolls the list back to the top once the older page renders.
    await expect(async () => {
      await page.mouse.wheel(0, 3000);
      await expect(page.getByText('oldest line')).toBeVisible({ timeout: 1000 });
    }).toPass({ timeout: 10000 });
    expect(scrollQuery?.scrollId).toBe('line-99');
  } finally {
    await request.delete(`/api/datasources/uid/${ds.uid}`);
  }
});
