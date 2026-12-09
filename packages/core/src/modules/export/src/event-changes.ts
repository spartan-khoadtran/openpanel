import { type SqlFragment, sql } from '@openpanel/db/src/clickhouse/sql';
import { chQuery } from '../../../ch-query';
import type { ServiceDeps } from '../../../services';
import { stripFixedStringPadding } from '../../../shared/ch-fixed-string';
import {
  convertClickhouseDateToJs,
  formatClickhouseDateTime64,
} from '../../event/src/dates';

export const CHANGES_DEFAULT_LIMIT = 1000;
export const CHANGES_MAX_LIMIT = 5000;

const EPOCH = '1970-01-01 00:00:00.000';
const CURSOR_SEPARATOR = '|';
const CURSOR_TIMESTAMP = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// With more threads ClickHouse reads ahead in every stream and a page scans
// most of the project. One stream stops after the first blocks.
const IN_ORDER_READ = { max_threads: 1 } as const;

export interface ChangesCursor {
  /** `YYYY-MM-DD HH:mm:ss.SSS` in UTC. */
  createdAt: string;
  /** Lower case UUID, or an empty string before the first row of that millisecond. */
  eventId: string;
}

export interface ExportedEvent {
  id: string;
  name: string;
  project_id: string;
  device_id: string;
  profile_id: string;
  session_id: string;
  created_at: string;
  inserted_at: string;
  imported_at: string | null;
  properties: Record<string, string>;
  groups: string[];
  revenue: number;
  sdk_name: string;
  sdk_version: string;
  path: string;
  origin: string;
  referrer: string;
  referrer_name: string;
  referrer_type: string;
  duration: number;
  country: string;
  city: string;
  region: string;
  longitude: number | null;
  latitude: number | null;
  os: string;
  os_version: string;
  browser: string;
  browser_version: string;
  device: string;
  brand: string;
  model: string;
}

export interface EventChangesPage {
  data: ExportedEvent[];
  next: string;
  hasMore: boolean;
}

export interface EventChangesInput {
  projectId: string;
  after?: ChangesCursor;
  limit: number;
  /** Lower bound on `created_at`, inclusive. */
  from?: Date;
  /** Upper bound on `created_at`, exclusive. */
  to?: Date;
}

const START_CURSOR: ChangesCursor = { createdAt: EPOCH, eventId: '' };

export function encodeChangesCursor(cursor: ChangesCursor): string {
  return Buffer.from(
    `${cursor.createdAt}${CURSOR_SEPARATOR}${cursor.eventId}`
  ).toString('base64url');
}

/** `null` when the string is not a cursor this endpoint made. */
export function decodeChangesCursor(value: string): ChangesCursor | null {
  const [createdAt, eventId, ...rest] = Buffer.from(value, 'base64url')
    .toString('utf8')
    .split(CURSOR_SEPARATOR);
  const isCursor =
    rest.length === 0 &&
    createdAt !== undefined &&
    eventId !== undefined &&
    CURSOR_TIMESTAMP.test(createdAt) &&
    (eventId === '' || UUID.test(eventId)) &&
    !Number.isNaN(convertClickhouseDateToJs(createdAt).getTime());
  return isCursor ? { createdAt, eventId } : null;
}

const toIso = (clickhouseDate: string): string =>
  convertClickhouseDateToJs(clickhouseDate).toISOString();

function toExportedEvent(row: ExportedEvent): ExportedEvent {
  return {
    ...row,
    created_at: toIso(row.created_at),
    inserted_at: toIso(row.inserted_at),
    imported_at: row.imported_at ? toIso(row.imported_at) : null,
    country: stripFixedStringPadding(row.country),
  };
}

const COLUMNS = sql`
  id, name, project_id, device_id, profile_id, session_id,
  created_at, inserted_at, imported_at, properties, groups, revenue,
  sdk_name, sdk_version, path, origin, referrer, referrer_name,
  referrer_type, duration, country, city, region, longitude, latitude,
  os, os_version, browser, browser_version, device, brand, model
`;

function inBounds(input: EventChangesInput): SqlFragment {
  const from = input.from
    ? sql`AND created_at >= ${sql.dateTime64(formatClickhouseDateTime64(input.from))}`
    : sql.empty;
  const to = input.to
    ? sql`AND created_at < ${sql.dateTime64(formatClickhouseDateTime64(input.to))}`
    : sql.empty;
  return sql`project_id = ${sql.string(input.projectId)} ${from} ${to}`;
}

/**
 * Rows of one millisecond after `afterId`, in id order. A point read on the
 * sort key.
 *
 * The id is compared as text so the order is the same here, in the cursor and
 * in JavaScript. ClickHouse orders a UUID value in a different way.
 *
 * O(k) time, k = rows of the project in that millisecond.
 */
function queryMillisecond(
  deps: ServiceDeps,
  input: EventChangesInput,
  createdAt: string,
  afterId: string,
  take: number
): Promise<ExportedEvent[]> {
  return chQuery<ExportedEvent>(
    deps,
    sql`
      SELECT ${COLUMNS}
      FROM events
      WHERE ${inBounds(input)}
        AND created_at = ${sql.dateTime64(createdAt)}
        AND toString(id) > ${sql.string(afterId)}
      ORDER BY toString(id)
      LIMIT ${sql.uint64(take)}
    `
  );
}

/**
 * Rows after one millisecond, in `created_at` order. Rows of the same
 * millisecond come in any order.
 *
 * The ORDER BY is a prefix of the table sort key, so ClickHouse reads in
 * order and stops after `take` rows. Adding the id to the ORDER BY makes it
 * read every row after the cursor (measured on 26.1), so ties are handled by
 * `queryMillisecond`.
 *
 * O(take) time and space, plus one read block.
 */
function queryAfterMillisecond(
  deps: ServiceDeps,
  input: EventChangesInput,
  createdAt: string,
  take: number
): Promise<ExportedEvent[]> {
  return chQuery<ExportedEvent>(
    deps,
    sql`
      SELECT ${COLUMNS}
      FROM events
      WHERE ${inBounds(input)}
        AND created_at > ${sql.dateTime64(createdAt)}
      ORDER BY toDate(created_at), created_at
      LIMIT ${sql.uint64(take)}
    `,
    IN_ORDER_READ
  );
}

function toPage(
  rows: ExportedEvent[],
  cursor: ChangesCursor,
  hasMore: boolean
): EventChangesPage {
  const last = rows.at(-1);
  return {
    data: rows.map(toExportedEvent),
    next: encodeChangesCursor(
      last ? { createdAt: last.created_at, eventId: last.id } : cursor
    ),
    hasMore,
  };
}

/**
 * One page of the events of a project, in (created_at, id) order, strictly
 * after the cursor.
 *
 * Three reads at most: the rest of the cursor's millisecond, the rows after
 * it, and the whole last millisecond of the page when the limit cuts it.
 *
 * O(limit + k) time and space, k = rows that share the first or the last
 * millisecond of the page.
 */
export async function getEventChanges(
  deps: ServiceDeps,
  input: EventChangesInput
): Promise<EventChangesPage> {
  const cursor = input.after ?? START_CURSOR;
  const { limit } = input;

  const [sameMillisecond, later] = await Promise.all([
    queryMillisecond(deps, input, cursor.createdAt, cursor.eventId, limit + 1),
    queryAfterMillisecond(deps, input, cursor.createdAt, limit + 1),
  ]);

  if (sameMillisecond.length >= limit) {
    const hasMore = sameMillisecond.length > limit || later.length > 0;
    return toPage(sameMillisecond.slice(0, limit), cursor, hasMore);
  }

  const room = limit - sameMillisecond.length;
  if (later.length <= room) {
    const complete = later.sort(byCreatedAtThenId);
    return toPage([...sameMillisecond, ...complete], cursor, false);
  }

  // The limit may cut the last millisecond anywhere, and its rows came in no
  // fixed order. Read that millisecond again, in id order.
  const cutAt = later[room - 1]!.created_at;
  const before = later
    .filter((row) => row.created_at < cutAt)
    .sort(byCreatedAtThenId);
  const lastMillisecond = await queryMillisecond(
    deps,
    input,
    cutAt,
    '',
    room - before.length
  );
  return toPage(
    [...sameMillisecond, ...before, ...lastMillisecond],
    cursor,
    true
  );
}

function byCreatedAtThenId(a: ExportedEvent, b: ExportedEvent): number {
  if (a.created_at !== b.created_at) {
    return a.created_at < b.created_at ? -1 : 1;
  }
  if (a.id === b.id) {
    return 0;
  }
  return a.id < b.id ? -1 : 1;
}
