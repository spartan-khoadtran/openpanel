/**
 * The event summary against real rows in the isolated ClickHouse test
 * database. Postgres is a stub: the summary only asks it for the project name.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { createClient } from '@openpanel/db/src/clickhouse/client';
import { TEST_CLICKHOUSE_URL } from '../../../../../../test/databases';
import { recordingLogger } from '../../../../test/service-deps';
import type { ServiceDeps } from '../../../services';
import { getEventSummary, resolveSummaryRange } from './event-summary';
import { ExportQueryTimeoutError } from './query-limits';

const PROJECT_ID = 'test-export-summary';
const OTHER_PROJECT_ID = 'test-export-summary-other';

const client = createClient({ url: TEST_CLICKHOUSE_URL });

const deps = {
  ch: client,
  logger: recordingLogger(),
  db: { project: { findUnique: async () => ({ name: 'Summary project' }) } },
} as unknown as ServiceDeps;

const event = (createdAt: string, projectId = PROJECT_ID) => ({
  id: crypto.randomUUID(),
  project_id: projectId,
  name: 'screen_view',
  created_at: createdAt,
});

const STORED_TWICE = event('2026-03-04 12:00:00.000');

const ROWS = [
  event('2026-03-01 00:00:00.000'),
  event('2026-03-01 23:59:59.999'),
  event('2026-03-02 00:00:00.000'),
  STORED_TWICE,
  STORED_TWICE,
  event('2026-03-04 12:00:00.001'),
  event('2026-03-04 18:30:00.000'),
  event('2026-03-02 09:00:00.000', OTHER_PROJECT_ID),
];

async function deleteRows() {
  await client.command({
    query: `DELETE FROM events WHERE project_id IN ('${PROJECT_ID}', '${OTHER_PROJECT_ID}')`,
  });
}

beforeAll(async () => {
  const { bootstrapTestDatabases } = await import(
    '../../../../../../test/bootstrap-databases'
  );
  await bootstrapTestDatabases();
  await deleteRows();
  await client.insert({ table: 'events', values: ROWS, format: 'JSONEachRow' });
});

afterAll(async () => {
  await deleteRows();
  await client.close();
});

const ALL_ROWS = { startDate: '2026-03-01', endDate: '2026-03-31' };

test('it returns the totals and every day of the range that has events', async () => {
  const summary = await getEventSummary(deps, {
    projectId: PROJECT_ID,
    ...ALL_ROWS,
  });

  expect(summary).toEqual({
    project: { id: PROJECT_ID, name: 'Summary project' },
    range: ALL_ROWS,
    totalCount: 7,
    firstEventAt: '2026-03-01T00:00:00.000Z',
    lastEventAt: '2026-03-04T18:30:00.000Z',
    days: [
      { date: '2026-03-01', count: 2 },
      { date: '2026-03-02', count: 1 },
      { date: '2026-03-04', count: 3 },
    ],
  });
});

test('a range limits the days but not the totals, and both ends are inclusive', async () => {
  const summary = await getEventSummary(deps, {
    projectId: PROJECT_ID,
    startDate: '2026-03-02',
    endDate: '2026-03-04',
  });

  expect(summary.totalCount).toBe(7);
  expect(summary.days).toEqual([
    { date: '2026-03-02', count: 1 },
    { date: '2026-03-04', count: 3 },
  ]);
});

test('an event stored twice counts once in its day and twice in the total', async () => {
  const summary = await getEventSummary(deps, {
    projectId: PROJECT_ID,
    startDate: '2026-03-04',
    endDate: '2026-03-04',
  });

  expect(summary.days).toEqual([{ date: '2026-03-04', count: 3 }]);
  expect(summary.totalCount).toBe(7);
});

test('the days are the same when they are counted in small chunks', async () => {
  const inOneChunk = await getEventSummary(deps, {
    projectId: PROJECT_ID,
    ...ALL_ROWS,
  });

  for (const chunkRows of [1, 2, 3, 5]) {
    const chunked = await getEventSummary(
      deps,
      { projectId: PROJECT_ID, ...ALL_ROWS },
      chunkRows
    );

    expect(chunked.days).toEqual(inOneChunk.days);
  }
});

test('a one day range counts the whole UTC day', async () => {
  const summary = await getEventSummary(deps, {
    projectId: PROJECT_ID,
    startDate: '2026-03-01',
    endDate: '2026-03-01',
  });

  expect(summary.days).toEqual([{ date: '2026-03-01', count: 2 }]);
});

test('a project with no events has a zero total and no times', async () => {
  const summary = await getEventSummary(deps, {
    projectId: 'test-export-summary-empty',
  });

  expect(summary.totalCount).toBe(0);
  expect(summary.firstEventAt).toBeNull();
  expect(summary.lastEventAt).toBeNull();
  expect(summary.days).toEqual([]);
});

test('with no dates the days cover the last 400 days, and the totals the whole project', async () => {
  const old = event('2020-01-01 00:00:00.000');
  await client.insert({
    table: 'events',
    values: [old],
    format: 'JSONEachRow',
  });

  const summary = await getEventSummary(deps, { projectId: PROJECT_ID });
  await client.command({ query: `DELETE FROM events WHERE id = '${old.id}'` });

  const today = new Date().toISOString().slice(0, 'YYYY-MM-DD'.length);
  expect(summary.range).toEqual(resolveSummaryRange({}, Date.now()));
  expect(summary.range.endDate).toBe(today);
  expect(summary.totalCount).toBe(8);
  expect(summary.firstEventAt).toBe('2020-01-01T00:00:00.000Z');
  expect(summary.days.some((day) => day.date === '2020-01-01')).toBe(false);
});

test('a missing date is filled so the range holds 400 days', () => {
  const now = Date.parse('2026-12-09T15:00:00.000Z');

  expect(resolveSummaryRange({}, now)).toEqual({
    startDate: '2025-11-05',
    endDate: '2026-12-09',
  });
  expect(resolveSummaryRange({ startDate: '2025-01-01' }, now)).toEqual({
    startDate: '2025-01-01',
    endDate: '2026-02-04',
  });
  expect(resolveSummaryRange({ endDate: '2026-02-04' }, now)).toEqual({
    startDate: '2025-01-01',
    endDate: '2026-02-04',
  });
  expect(
    resolveSummaryRange({ startDate: '2026-03-01', endDate: '2026-03-02' }, now)
  ).toEqual({ startDate: '2026-03-01', endDate: '2026-03-02' });
});

test('every query carries a time limit and a thread cap', async () => {
  const settings: Record<string, unknown>[] = [];
  const recording = {
    ...deps,
    ch: {
      query: (args: { clickhouse_settings?: Record<string, unknown> }) => {
        settings.push(args.clickhouse_settings ?? {});
        return client.query(args as Parameters<typeof client.query>[0]);
      },
    },
  } as unknown as ServiceDeps;

  await getEventSummary(recording, { projectId: PROJECT_ID, ...ALL_ROWS });

  expect(settings.length).toBeGreaterThanOrEqual(5);
  for (const used of settings) {
    expect(Number(used.max_execution_time)).toBeGreaterThan(0);
    expect(Number(used.max_execution_time)).toBeLessThanOrEqual(20);
    expect(Number(used.max_threads)).toBeLessThanOrEqual(2);
  }
});

test('a query that ClickHouse stops for time fails as a timeout, not a hang', async () => {
  const stopped = {
    ...deps,
    ch: {
      query: () =>
        Promise.reject(
          Object.assign(new Error('Timeout exceeded'), {
            code: '159',
            type: 'TIMEOUT_EXCEEDED',
          })
        ),
    },
  } as unknown as ServiceDeps;

  const failure = await getEventSummary(stopped, {
    projectId: PROJECT_ID,
  }).catch((error: unknown) => error);

  expect(failure).toBeInstanceOf(ExportQueryTimeoutError);
  expect((failure as ExportQueryTimeoutError).status).toBe(503);
});

test('a real max_execution_time stop is reported as TIMEOUT_EXCEEDED', async () => {
  const failure = await client
    .query({
      query: 'SELECT sleepEachRow(1) FROM numbers(3)',
      clickhouse_settings: { max_execution_time: 1, max_block_size: '1' },
    })
    .then((result) => result.text())
    .catch((error: unknown) => error);

  expect((failure as { type?: string }).type).toBe('TIMEOUT_EXCEEDED');
});
