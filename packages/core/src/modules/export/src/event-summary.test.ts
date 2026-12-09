/**
 * The event summary against real rows in the isolated ClickHouse test
 * database. Postgres is a stub: the summary only asks it for the project name.
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { createClient } from '@openpanel/db/src/clickhouse/client';
import { TEST_CLICKHOUSE_URL } from '../../../../../../test/databases';
import { recordingLogger } from '../../../../test/service-deps';
import type { ServiceDeps } from '../../../services';
import { getEventSummary } from './event-summary';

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

test('with no range it returns the totals and every day that has events', async () => {
  const summary = await getEventSummary(deps, { projectId: PROJECT_ID });

  expect(summary).toEqual({
    project: { id: PROJECT_ID, name: 'Summary project' },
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
  const inOneChunk = await getEventSummary(deps, { projectId: PROJECT_ID });

  for (const chunkRows of [1, 2, 3, 5]) {
    const chunked = await getEventSummary(
      deps,
      { projectId: PROJECT_ID },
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
