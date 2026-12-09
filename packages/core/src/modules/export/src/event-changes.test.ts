/**
 * The event feed against real rows in the isolated ClickHouse test database.
 *
 * Seeded rows of the project, in (created_at, id) order:
 *
 *   03-01 10:00:00.000  3 rows, one per second
 *   03-01 12:00:00.500  23 rows in one millisecond (an import)
 *   03-02 00:00:00.000  1 row on the day edge
 *   03-02 08:00:00.000  2 rows in one millisecond
 *   03-03 09:00:00.000  4 rows, one per minute
 */

import { afterAll, beforeAll, expect, test } from 'bun:test';
import { createClient } from '@openpanel/db/src/clickhouse/client';
import { TEST_CLICKHOUSE_URL } from '../../../../../../test/databases';
import { recordingLogger } from '../../../../test/service-deps';
import type { ServiceDeps } from '../../../services';
import {
  decodeChangesCursor,
  type EventChangesInput,
  type EventChangesPage,
  encodeChangesCursor,
  getEventChanges,
} from './event-changes';
import { getEventSummary } from './event-summary';

const PROJECT_ID = 'test-export-changes';
const OTHER_PROJECT_ID = 'test-export-changes-other';
const SPARSE_PROJECT_ID = 'test-export-changes-sparse';
const REDELIVERED_PROJECT_ID = 'test-export-changes-redelivered';
const TIME_EDGE_PROJECT_ID = 'test-export-changes-time-edge';
const IMPORT_MILLISECOND = '2026-03-01 12:00:00.500';
const IMPORT_ROWS = 23;
const ISO_TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

const client = createClient({ url: TEST_CLICKHOUSE_URL });
const queries: string[] = [];
const deps = {
  ch: client,
  db: { project: { findUnique: async () => ({ name: 'Feed project' }) } },
  logger: {
    ...recordingLogger(),
    info: (line: { query?: string }) => {
      if (line.query) {
        queries.push(line.query);
      }
    },
  },
} as unknown as ServiceDeps;

interface SeedRow {
  id: string;
  project_id: string;
  name: string;
  created_at: string;
  inserted_at: string;
  properties: Record<string, string>;
}

function row(createdAt: string, projectId = PROJECT_ID): SeedRow {
  return {
    id: crypto.randomUUID(),
    project_id: projectId,
    name: 'screen_view',
    created_at: createdAt,
    // Stored long after the event time, like an event a phone sent late.
    inserted_at: '2026-03-09 00:00:00.000',
    properties: { plan: 'pro' },
  };
}

const ROWS: SeedRow[] = [
  row('2026-03-01 10:00:00.000'),
  row('2026-03-01 10:00:01.000'),
  row('2026-03-01 10:00:02.000'),
  ...Array.from({ length: IMPORT_ROWS }, () => row(IMPORT_MILLISECOND)),
  row('2026-03-02 00:00:00.000'),
  row('2026-03-02 08:00:00.000'),
  row('2026-03-02 08:00:00.000'),
  row('2026-03-03 09:00:00.000'),
  row('2026-03-03 09:01:00.000'),
  row('2026-03-03 09:02:00.000'),
  row('2026-03-03 09:03:00.000'),
];

// Far apart, so the walk has to cross empty months and years. The last row is
// in the future.
const SPARSE_ROWS: SeedRow[] = [
  row('2019-05-17 03:04:05.006', SPARSE_PROJECT_ID),
  row('2019-05-17 03:04:05.006', SPARSE_PROJECT_ID),
  row('2019-05-21 00:00:00.000', SPARSE_PROJECT_ID),
  row('2021-12-31 23:59:59.999', SPARSE_PROJECT_ID),
  row('2022-01-01 00:00:00.000', SPARSE_PROJECT_ID),
  row('2026-08-09 10:11:12.013', SPARSE_PROJECT_ID),
  row('2031-02-03 04:05:06.007', SPARSE_PROJECT_ID),
];

// Kafka delivered some messages again, so the same event is stored in two or
// three rows. The table does not merge them.
const REDELIVERED_ONCE = row('2026-04-01 08:00:00.000', REDELIVERED_PROJECT_ID);
const REDELIVERED_TWICE = row(
  '2026-04-02 09:30:00.250',
  REDELIVERED_PROJECT_ID
);
const REDELIVERED_EVENTS: SeedRow[] = [
  row('2026-04-01 07:00:00.000', REDELIVERED_PROJECT_ID),
  REDELIVERED_ONCE,
  row('2026-04-01 08:00:00.000', REDELIVERED_PROJECT_ID),
  row('2026-04-01 08:00:00.000', REDELIVERED_PROJECT_ID),
  REDELIVERED_TWICE,
  row('2026-04-02 10:00:00.000', REDELIVERED_PROJECT_ID),
];
const REDELIVERED_ROWS: SeedRow[] = [
  ...REDELIVERED_EVENTS,
  REDELIVERED_ONCE,
  REDELIVERED_TWICE,
  REDELIVERED_TWICE,
];

// toDate(created_at) wraps before 1970-01-01 and after 2149-06-06.
const TIME_EDGE_VALID_ROWS: SeedRow[] = [
  row('1970-01-01 00:00:00.000', TIME_EDGE_PROJECT_ID),
  row('2026-03-01 00:00:00.000', TIME_EDGE_PROJECT_ID),
  row('2149-06-05 12:00:00.000', TIME_EDGE_PROJECT_ID),
];
const TIME_EDGE_ROWS: SeedRow[] = [
  row('1969-12-31 23:59:59.999', TIME_EDGE_PROJECT_ID),
  ...TIME_EDGE_VALID_ROWS,
  row('2150-01-01 00:00:00.000', TIME_EDGE_PROJECT_ID),
];

const toIso = (createdAt: string) => `${createdAt.replace(' ', 'T')}Z`;
const key = (createdAt: string, id: string) => `${createdAt}|${id}`;
const EXPECTED_KEYS = ROWS.map((seeded) =>
  key(toIso(seeded.created_at), seeded.id)
).sort();

async function deleteRows() {
  await client.command({
    query: `DELETE FROM events WHERE project_id IN ('${PROJECT_ID}', '${OTHER_PROJECT_ID}', '${SPARSE_PROJECT_ID}', '${REDELIVERED_PROJECT_ID}', '${TIME_EDGE_PROJECT_ID}')`,
  });
}

async function readAll(
  limit: number,
  bounds: Pick<EventChangesInput, 'from' | 'to'> = {},
  projectId = PROJECT_ID
): Promise<EventChangesPage[]> {
  const pages: EventChangesPage[] = [];
  let after: string | undefined;
  for (;;) {
    const page = await getEventChanges(deps, {
      projectId,
      after: after ? (decodeChangesCursor(after) ?? undefined) : undefined,
      limit,
      ...bounds,
    });
    pages.push(page);
    after = page.next;
    if (!page.hasMore) {
      return pages;
    }
  }
}

const keysOf = (pages: EventChangesPage[]) =>
  pages.flatMap((page) =>
    page.data.map((event) => key(event.created_at, event.id))
  );

beforeAll(async () => {
  const { bootstrapTestDatabases } = await import(
    '../../../../../../test/bootstrap-databases'
  );
  await bootstrapTestDatabases();
  await deleteRows();
  await client.insert({
    table: 'events',
    values: [
      ...ROWS,
      ...SPARSE_ROWS,
      ...REDELIVERED_ROWS,
      ...TIME_EDGE_ROWS,
      row('2026-03-01 12:00:00.500', OTHER_PROJECT_ID),
    ],
    format: 'JSONEachRow',
  });
});

afterAll(async () => {
  await deleteRows();
  await client.close();
});

test('a walk returns every row once, in (created_at, id) order, for any page size', async () => {
  for (const limit of [1, 2, 3, 5, 7, 22, 23, 24, 33, 34, 100]) {
    const pages = await readAll(limit);

    expect(keysOf(pages)).toEqual(EXPECTED_KEYS);
    expect(pages.slice(0, -1).every((page) => page.data.length === limit)).toBe(
      true
    );
  }
});

test('rows years apart and a row in the future are all found, for any page size', async () => {
  const expected = SPARSE_ROWS.map((seeded) =>
    key(toIso(seeded.created_at), seeded.id)
  ).sort();

  for (const limit of [1, 2, 3, 6, 7, 100]) {
    const pages = await readAll(limit, {}, SPARSE_PROJECT_ID);

    expect(keysOf(pages)).toEqual(expected);
    expect(pages.slice(0, -1).every((page) => page.data.length === limit)).toBe(
      true
    );
  }
});

test('an event stored in more than one row comes once, and the day counts agree', async () => {
  const expected = REDELIVERED_EVENTS.map((seeded) =>
    key(toIso(seeded.created_at), seeded.id)
  ).sort();
  const summary = await getEventSummary(deps, {
    projectId: REDELIVERED_PROJECT_ID,
    startDate: '2026-04-01',
    endDate: '2026-04-30',
  });

  for (const limit of [1, 2, 3, 100]) {
    const pages = await readAll(limit, {}, REDELIVERED_PROJECT_ID);
    const events = pages.flatMap((page) => page.data);
    const idsPerDay = new Map<string, Set<string>>();
    for (const event of events) {
      const day = event.created_at.slice(0, 'YYYY-MM-DD'.length);
      idsPerDay.set(day, (idsPerDay.get(day) ?? new Set()).add(event.id));
    }

    expect(keysOf(pages)).toEqual(expected);
    expect(pages.slice(0, -1).every((page) => page.data.length === limit)).toBe(
      true
    );
    expect(
      [...idsPerDay].map(([date, ids]) => ({ date, count: ids.size }))
    ).toEqual(summary.days);
  }
  expect(summary.days).toEqual([
    { date: '2026-04-01', count: 4 },
    { date: '2026-04-02', count: 2 },
  ]);
  expect(summary.totalCount).toBe(REDELIVERED_ROWS.length);
});

test('rows before 1970 or after 2149-06-06 are in no page and in no count', async () => {
  const expected = TIME_EDGE_VALID_ROWS.map((seeded) =>
    key(toIso(seeded.created_at), seeded.id)
  );
  const stored = await client.query({
    query: `SELECT count() AS stored FROM events WHERE project_id = '${TIME_EDGE_PROJECT_ID}'`,
    format: 'JSONEachRow',
  });

  for (const limit of [1, 2, 100]) {
    expect(keysOf(await readAll(limit, {}, TIME_EDGE_PROJECT_ID))).toEqual(
      expected
    );
  }
  expect(await stored.json()).toEqual([{ stored: TIME_EDGE_ROWS.length }]);
  const daysOf = async (startDate: string, endDate: string) => {
    const summary = await getEventSummary(deps, {
      projectId: TIME_EDGE_PROJECT_ID,
      startDate,
      endDate,
    });
    return summary.days;
  };
  const summary = await getEventSummary(deps, {
    projectId: TIME_EDGE_PROJECT_ID,
  });
  expect(summary.totalCount).toBe(3);
  expect(summary.firstEventAt).toBe('1970-01-01T00:00:00.000Z');
  expect(summary.lastEventAt).toBe('2149-06-05T12:00:00.000Z');
  expect(await daysOf('1969-12-01', '1970-01-31')).toEqual([
    { date: '1970-01-01', count: 1 },
  ]);
  expect(await daysOf('2149-06-01', '2149-06-06')).toEqual([
    { date: '2149-06-05', count: 1 },
  ]);
  expect(await daysOf('2150-01-01', '2150-01-02')).toEqual([]);
});

test('the ordered reads take only the key columns, and the rows are read with no sort', async () => {
  queries.length = 0;

  const page = await getEventChanges(deps, { projectId: PROJECT_ID, limit: 5 });

  const ordered = queries.filter((query) => query.includes('ORDER BY'));
  const wide = queries.filter((query) => query.includes('properties'));
  expect(page.data.length).toBe(5);
  expect(ordered.length).toBeGreaterThan(0);
  expect(ordered.every((query) => !query.includes('properties'))).toBe(true);
  expect(wide.length).toBe(1);
  expect(wide[0]).not.toContain('LIMIT');
});

test('one millisecond with more rows than a page holds is walked exactly', async () => {
  const pages = await readAll(5);
  const importIds = pages
    .flatMap((page) => page.data)
    .filter((event) => event.created_at === toIso(IMPORT_MILLISECOND))
    .map((event) => event.id);

  expect(importIds.length).toBe(IMPORT_ROWS);
  expect(importIds).toEqual([...importIds].sort());
  expect(new Set(importIds).size).toBe(IMPORT_ROWS);
  // 3 rows, then 23 in one millisecond: pages 2 to 5 are all inside it.
  for (const page of pages.slice(1, 5)) {
    expect(
      page.data.every((event) => event.created_at === toIso(IMPORT_MILLISECOND))
    ).toBe(true);
  }
});

test('hasMore is false on the page that ends on the last row', async () => {
  const pages = await readAll(ROWS.length);

  expect(pages.length).toBe(1);
  expect(pages[0]!.data.length).toBe(ROWS.length);
});

test('from and to read one UTC day, to is exclusive', async () => {
  const day = {
    from: new Date('2026-03-01T00:00:00.000Z'),
    to: new Date('2026-03-02T00:00:00.000Z'),
  };

  for (const limit of [4, 100]) {
    const keys = keysOf(await readAll(limit, day));

    expect(keys).toEqual(
      EXPECTED_KEYS.filter((seeded) => seeded.startsWith('2026-03-01'))
    );
    expect(keys.length).toBe(3 + IMPORT_ROWS);
  }
});

test('from is inclusive', async () => {
  const keys = keysOf(
    await readAll(100, { from: new Date('2026-03-02T00:00:00.000Z') })
  );

  expect(keys).toEqual(
    EXPECTED_KEYS.filter((seeded) => seeded >= '2026-03-02')
  );
});

test('a day with no rows returns an empty page', async () => {
  const pages = await readAll(100, {
    from: new Date('2026-03-05T00:00:00.000Z'),
    to: new Date('2026-03-06T00:00:00.000Z'),
  });

  expect(pages.length).toBe(1);
  expect(pages[0]!.data).toEqual([]);
});

test('a page after the last row is empty and returns the same cursor', async () => {
  const last = (await readAll(100)).at(-1)!;

  const page = await getEventChanges(deps, {
    projectId: PROJECT_ID,
    after: decodeChangesCursor(last.next) ?? undefined,
    limit: 100,
  });

  expect(page).toEqual({ data: [], next: last.next, hasMore: false });
});

test('a row stored later with a newer created_at is found from the old cursor', async () => {
  const caughtUp = (await readAll(100)).at(-1)!;
  const newRow = row('2026-03-04 00:00:00.000');
  await client.insert({
    table: 'events',
    values: [newRow],
    format: 'JSONEachRow',
  });

  const page = await getEventChanges(deps, {
    projectId: PROJECT_ID,
    after: decodeChangesCursor(caughtUp.next) ?? undefined,
    limit: 100,
  });
  await client.command({
    query: `DELETE FROM events WHERE id = '${newRow.id}'`,
  });

  expect(page.data.map((event) => event.id)).toEqual([newRow.id]);
});

test('a project with no rows returns an empty page and a usable cursor', async () => {
  const page = await getEventChanges(deps, {
    projectId: 'test-export-changes-empty',
    limit: 100,
  });

  expect(page.data).toEqual([]);
  expect(page.hasMore).toBe(false);
  expect(decodeChangesCursor(page.next)).not.toBeNull();
});

test('an event carries ISO times, inserted_at and its properties', async () => {
  const [first] = (await readAll(1))[0]!.data;

  expect(first!.id).toBe(ROWS[0]!.id);
  expect(first!.created_at).toBe('2026-03-01T10:00:00.000Z');
  expect(first!.created_at).toMatch(ISO_TIME);
  expect(first!.inserted_at).toBe('2026-03-09T00:00:00.000Z');
  expect(first!.imported_at).toBeNull();
  expect(first!.properties).toEqual({ plan: 'pro' });
  expect(first!.project_id).toBe(PROJECT_ID);
  expect(first!.duration).toBe(0);
  expect(first!.country).toBe('');
});

test('the cursor survives a round trip and rejects anything else', () => {
  const cursor = {
    createdAt: '2026-03-04 05:06:07.089',
    eventId: '0b0f0c1e-6d1c-4c59-9f0a-3d2f1f6f3a11',
  };

  expect(decodeChangesCursor(encodeChangesCursor(cursor))).toEqual(cursor);
  expect(decodeChangesCursor('not-a-cursor')).toBeNull();
  expect(decodeChangesCursor('')).toBeNull();
  expect(
    decodeChangesCursor(Buffer.from('2026-03-04|x').toString('base64url'))
  ).toBeNull();
});

test('a cursor with a time that is not real or not in the valid range is rejected', () => {
  const eventId = '0b0f0c1e-6d1c-4c59-9f0a-3d2f1f6f3a11';
  const cursorAt = (createdAt: string) =>
    decodeChangesCursor(encodeChangesCursor({ createdAt, eventId }));

  expect(cursorAt('1970-01-01 00:00:00.000')).not.toBeNull();
  expect(cursorAt('2149-06-06 23:59:59.999')).not.toBeNull();
  expect(cursorAt('1969-12-31 23:59:59.999')).toBeNull();
  expect(cursorAt('2149-06-07 00:00:00.000')).toBeNull();
  expect(cursorAt('9999-01-01 00:00:00.000')).toBeNull();
  expect(cursorAt('0000-01-01 00:00:00.000')).toBeNull();
  expect(cursorAt('2026-02-30 00:00:00.000')).toBeNull();
  expect(cursorAt('2026-03-01 24:00:00.000')).toBeNull();
});
