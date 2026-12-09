// The two event feed routes through `app.handle()`. Client auth and the two
// readers are mocked, so nothing reaches a database. What is under test is the
// route: who gets in, which project it resolves, and what it accepts.

import { beforeAll, beforeEach, expect, mock, test } from 'bun:test';
import { stubAppDeps } from '../../../test/http-fixtures';
import type {
  AuthenticatedClient,
  ClientAuthOptions,
  ClientAuthResult,
} from '../../http/client-auth';
import type { ChangesCursor, EventChangesPage } from './src/event-changes';
import type { EventSummary } from './src/event-summary';

const ORGANIZATION_ID = 'org-1';
const OWN_PROJECT_ID = 'proj-own';
const OTHER_PROJECT_ID = 'proj-other';
const UNAUTHORIZED = 401;

let client: AuthenticatedClient;

const clientOfType = (
  type: AuthenticatedClient['type']
): AuthenticatedClient => ({
  id: 'client-1',
  projectId: type === 'root' ? null : OWN_PROJECT_ID,
  organizationId: ORGANIZATION_ID,
  type,
  secretVerified: true,
});

// Applies the route's own allow list, the way the real check does.
const authenticateClient = mock(
  (
    _ctx: unknown,
    _headers: Headers,
    options: ClientAuthOptions
  ): Promise<ClientAuthResult> =>
    Promise.resolve(
      options.allow && !options.allow.includes(client.type)
        ? {
            ok: false,
            ingest: false,
            message: 'Export: Client is not allowed to export',
          }
        : { ok: true, client }
    )
);

const PAGE: EventChangesPage = {
  data: [],
  next: 'next-cursor',
  hasMore: false,
};
const SUMMARY: EventSummary = {
  project: { id: OWN_PROJECT_ID, name: 'Own' },
  range: { startDate: '2026-03-01', endDate: '2026-03-31' },
  totalCount: 0,
  firstEventAt: null,
  lastEventAt: null,
  days: [],
};

const getEventChanges = mock(
  (
    _deps: unknown,
    _input: {
      projectId: string;
      after?: ChangesCursor;
      limit: number;
      from?: Date;
      to?: Date;
    }
  ) => Promise.resolve(PAGE)
);
const getEventSummary = mock(
  (
    _deps: unknown,
    _input: { projectId: string; startDate?: string; endDate?: string }
  ) => Promise.resolve(SUMMARY)
);

mock.module('../../http/client-auth', () => ({ authenticateClient }));

const actualChanges = await import('./src/event-changes');
mock.module('./src/event-changes', () => ({
  ...actualChanges,
  getEventChanges,
}));
const actualSummary = await import('./src/event-summary');
mock.module('./src/event-summary', () => ({
  ...actualSummary,
  getEventSummary,
}));
const { ExportQueryTimeoutError } = await import('./src/query-limits');

let exportRoutes: typeof import('./export.routes').exportRoutes;

beforeAll(async () => {
  ({ exportRoutes } = await import('./export.routes'));
});

beforeEach(() => {
  client = clientOfType('read');
  authenticateClient.mockClear();
  getEventChanges.mockClear();
  getEventSummary.mockClear();
});

function get(path: string) {
  const { deps } = stubAppDeps();
  const projects = new Set([OWN_PROJECT_ID, OTHER_PROJECT_ID]);
  deps.db = {
    project: {
      findUnique: ({ where }: { where: { id: string } }) =>
        Promise.resolve(projects.has(where.id) ? { id: where.id } : null),
    },
  } as unknown as typeof deps.db;
  return exportRoutes(deps).handle(new Request(`http://localhost${path}`));
}

const ROUTES = ['/export/events/changes', '/export/events/summary'] as const;
const reader = {
  '/export/events/changes': getEventChanges,
  '/export/events/summary': getEventSummary,
};

for (const route of ROUTES) {
  test(`${route}: a write client is refused`, async () => {
    client = clientOfType('write');

    const response = await get(route);

    expect(authenticateClient).toHaveBeenCalledTimes(1);
    expect(authenticateClient.mock.calls[0]![2].allow).toEqual([
      'read',
      'root',
    ]);
    expect(response.status).toBe(UNAUTHORIZED);
    expect(reader[route]).not.toHaveBeenCalled();
  });

  test(`${route}: a read client of another project is refused`, async () => {
    const response = await get(`${route}?projectId=${OTHER_PROJECT_ID}`);

    expect(response.status).toBe(403);
    expect(reader[route]).not.toHaveBeenCalled();
  });

  test(`${route}: a read client with no projectId reads its own project`, async () => {
    const response = await get(route);

    expect(response.status).toBe(200);
    expect(reader[route]).toHaveBeenCalledTimes(1);
    expect(reader[route].mock.calls[0]![1].projectId).toBe(OWN_PROJECT_ID);
  });

  test(`${route}: a root client may name any project of its organization`, async () => {
    client = clientOfType('root');

    const response = await get(`${route}?projectId=${OTHER_PROJECT_ID}`);

    expect(response.status).toBe(200);
    expect(reader[route].mock.calls[0]![1].projectId).toBe(OTHER_PROJECT_ID);
  });

  test(`${route}: a root client with an unknown project gets 404`, async () => {
    client = clientOfType('root');

    const response = await get(`${route}?projectId=proj-missing`);

    expect(response.status).toBe(404);
    expect(reader[route]).not.toHaveBeenCalled();
  });
}

test('changes: the default limit is 1000 and the page is returned as is', async () => {
  const response = await get('/export/events/changes');

  expect(await response.json()).toEqual(PAGE);
  expect(getEventChanges.mock.calls[0]![1]).toEqual({
    projectId: OWN_PROJECT_ID,
    after: undefined,
    limit: 1000,
    from: undefined,
    to: undefined,
  });
});

test('changes: the limit may be 5000 but not more', async () => {
  const atMax = await get('/export/events/changes?limit=5000');
  const overMax = await get('/export/events/changes?limit=5001');

  expect(atMax.status).toBe(200);
  expect(getEventChanges.mock.calls[0]![1].limit).toBe(5000);
  expect(overMax.status).toBe(422);
  expect(getEventChanges).toHaveBeenCalledTimes(1);
});

test('changes: a limit below 1 is refused', async () => {
  const response = await get('/export/events/changes?limit=0');

  expect(response.status).toBe(422);
  expect(getEventChanges).not.toHaveBeenCalled();
});

test('changes: the cursor is decoded before the reader sees it', async () => {
  const cursor: ChangesCursor = {
    createdAt: '2026-03-04 05:06:07.089',
    eventId: '0b0f0c1e-6d1c-4c59-9f0a-3d2f1f6f3a11',
  };

  const response = await get(
    `/export/events/changes?after=${actualChanges.encodeChangesCursor(cursor)}`
  );

  expect(response.status).toBe(200);
  expect(getEventChanges.mock.calls[0]![1].after).toEqual(cursor);
});

test('changes: a cursor this endpoint did not make gets 400', async () => {
  const response = await get('/export/events/changes?after=not-a-cursor');

  expect(response.status).toBe(400);
  expect(getEventChanges).not.toHaveBeenCalled();
});

test('changes: from and to reach the reader as times', async () => {
  const response = await get(
    '/export/events/changes?from=2026-03-01T00:00:00.000Z&to=2026-03-02T00:00:00.000Z'
  );

  expect(response.status).toBe(200);
  const input = getEventChanges.mock.calls[0]![1];
  expect(input.from).toEqual(new Date('2026-03-01T00:00:00.000Z'));
  expect(input.to).toEqual(new Date('2026-03-02T00:00:00.000Z'));
});

test('changes: a from that is not a time is refused', async () => {
  const response = await get('/export/events/changes?from=yesterday');

  expect(response.status).toBe(422);
  expect(getEventChanges).not.toHaveBeenCalled();
});

test('summary: the day range reaches the reader', async () => {
  const response = await get(
    '/export/events/summary?startDate=2026-03-01&endDate=2026-03-31'
  );

  expect(await response.json()).toEqual(SUMMARY);
  expect(getEventSummary.mock.calls[0]![1]).toEqual({
    projectId: OWN_PROJECT_ID,
    startDate: '2026-03-01',
    endDate: '2026-03-31',
  });
});

test('summary: a date that is not YYYY-MM-DD is refused', async () => {
  const response = await get('/export/events/summary?startDate=03/01/2026');

  expect(response.status).toBe(422);
  expect(getEventSummary).not.toHaveBeenCalled();
});

test('summary: a range of 400 days is read, a longer one is refused', async () => {
  const atMax = await get(
    '/export/events/summary?startDate=2025-01-01&endDate=2026-02-04'
  );
  const overMax = await get(
    '/export/events/summary?startDate=2025-01-01&endDate=2026-02-05'
  );

  expect(atMax.status).toBe(200);
  expect(overMax.status).toBe(422);
  expect(getEventSummary).toHaveBeenCalledTimes(1);
});

test('summary: an end before the start is refused', async () => {
  const response = await get(
    '/export/events/summary?startDate=2026-03-02&endDate=2026-03-01'
  );

  expect(response.status).toBe(422);
  expect(getEventSummary).not.toHaveBeenCalled();
});

const stopOnce = {
  '/export/events/changes': () =>
    getEventChanges.mockImplementationOnce(() =>
      Promise.reject(new ExportQueryTimeoutError())
    ),
  '/export/events/summary': () =>
    getEventSummary.mockImplementationOnce(() =>
      Promise.reject(new ExportQueryTimeoutError())
    ),
};

for (const route of ROUTES) {
  test(`${route}: a query that ClickHouse stopped for time answers 503`, async () => {
    stopOnce[route]();

    const response = await get(route);

    expect(reader[route]).toHaveBeenCalledTimes(1);
    expect(response.status).toBe(503);
  });
}

test('changes: a from or to outside 1970-01-01 to 2149-06-06 is refused', async () => {
  const outside = [
    'from=1969-12-31T23:59:59.999Z',
    'from=2149-06-07T00:00:00.000Z',
    'from=%2B275760-09-13T00:00:00.000Z',
    'to=9999-01-01T00:00:00.000Z',
    'to=1969-01-01T00:00:00.000Z',
  ];

  for (const query of outside) {
    const response = await get(`/export/events/changes?${query}`);

    expect(response.status).toBe(422);
  }
  expect(getEventChanges).not.toHaveBeenCalled();
});

test('changes: a from and to on the edges of the valid range are read', async () => {
  const response = await get(
    '/export/events/changes?from=1970-01-01T00:00:00.000Z&to=2149-06-06T23:59:59.999Z'
  );

  expect(response.status).toBe(200);
  expect(getEventChanges).toHaveBeenCalledTimes(1);
});

test('changes: a cursor with a time outside the valid range gets 400', async () => {
  const outside = ['2150-01-01 00:00:00.000', '1969-12-31 23:59:59.999'];

  for (const createdAt of outside) {
    const cursor = Buffer.from(`${createdAt}|`).toString('base64url');
    const response = await get(`/export/events/changes?after=${cursor}`);

    expect(response.status).toBe(400);
  }
  expect(getEventChanges).not.toHaveBeenCalled();
});

test('summary: a day outside 1970-01-01 to 2149-06-06 is refused', async () => {
  const outside = [
    'startDate=1969-12-31',
    'endDate=2149-06-07',
    'startDate=9999-01-01',
    'endDate=0001-01-01',
  ];

  for (const query of outside) {
    const response = await get(`/export/events/summary?${query}`);

    expect(response.status).toBe(422);
  }
  expect(getEventSummary).not.toHaveBeenCalled();
});
