import { type SqlFragment, sql } from '@openpanel/db/src/clickhouse/sql';
import { chQuery } from '../../../ch-query';
import type { ServiceDeps } from '../../../services';
import { stripFixedStringPadding } from '../../../shared/ch-fixed-string';
import {
  convertClickhouseDateToJs,
  formatClickhouseDateTime64,
} from '../../event/src/dates';
import {
  isValidCreatedAt,
  MIN_CREATED_AT,
  validCreatedAt,
} from './event-time-range';
import { FEED_QUERY_SECONDS, withQueryTimeout } from './query-limits';

export const CHANGES_DEFAULT_LIMIT = 1000;
export const CHANGES_MAX_LIMIT = 5000;

const CURSOR_SEPARATOR = '|';
const CURSOR_TIMESTAMP = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

const DAY_MS = 24 * 60 * 60 * 1000;
const WINDOW_GROWTH = 4;
// One stream stops after the first blocks. More streams read ahead in every
// part. One granule per block keeps the read per part small.
const IN_ORDER_KEY_READ = {
  max_threads: 1,
  max_block_size: '8192',
  max_execution_time: FEED_QUERY_SECONDS,
} as const;
const ROW_READ = {
  max_threads: 2,
  max_execution_time: FEED_QUERY_SECONDS,
} as const;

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

const START_CURSOR: ChangesCursor = {
  createdAt: MIN_CREATED_AT,
  eventId: '',
};

export function encodeChangesCursor(cursor: ChangesCursor): string {
  return Buffer.from(
    `${cursor.createdAt}${CURSOR_SEPARATOR}${cursor.eventId}`
  ).toString('base64url');
}

/** A real time inside the valid range, written the way ClickHouse returns it. */
function isCursorTime(createdAt: string): boolean {
  if (!CURSOR_TIMESTAMP.test(createdAt)) {
    return false;
  }
  const time = convertClickhouseDateToJs(createdAt);
  return (
    isValidCreatedAt(time) && formatClickhouseDateTime64(time) === createdAt
  );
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
    isCursorTime(createdAt) &&
    (eventId === '' || UUID.test(eventId));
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
  return sql`project_id = ${sql.string(input.projectId)} AND ${validCreatedAt} ${from} ${to}`;
}

interface EventKey {
  /** `YYYY-MM-DD HH:mm:ss.SSS` in UTC. */
  created_at: string;
  /** Lower case UUID text. */
  id: string;
}

interface EventKeyRow {
  created_at: string;
  event_id: string;
}

const toEventKeys = (rows: EventKeyRow[]): EventKey[] =>
  rows.map((row) => ({ created_at: row.created_at, id: row.event_id }));

const millisecondBefore = (time: Date | number): string =>
  formatClickhouseDateTime64(new Date(new Date(time).getTime() - 1));

/**
 * Distinct keys of one millisecond after `afterId`, in id order. A point read
 * on the sort key.
 *
 * The id is compared as text so the order is the same here, in the cursor and
 * in JavaScript. ClickHouse orders a UUID value in a different way.
 *
 * O(k) time, k = rows of the project in that millisecond.
 */
async function queryMillisecondKeys(
  deps: ServiceDeps,
  input: EventChangesInput,
  createdAt: string,
  afterId: string,
  take: number
): Promise<EventKey[]> {
  const rows = await chQuery<EventKeyRow>(
    deps,
    sql`
      SELECT DISTINCT created_at, toString(id) AS event_id
      FROM events
      WHERE ${inBounds(input)}
        AND created_at = ${sql.dateTime64(createdAt)}
        AND toString(id) > ${sql.string(afterId)}
      ORDER BY event_id
      LIMIT ${sql.uint64(take)}
    `,
    ROW_READ
  );
  return toEventKeys(rows);
}

/**
 * Keys after one millisecond and before `windowEnd`, in `created_at` order.
 * Keys of the same millisecond come in any order, and a key comes once per
 * stored row.
 *
 * The ORDER BY is a prefix of the table sort key, so ClickHouse reads in
 * order and stops after `take` rows. Adding the id to the ORDER BY makes it
 * read every row after the cursor, so ties are handled by
 * `queryMillisecondKeys`. Only the key columns are read, so the cost does not
 * depend on lazy materialization.
 *
 * O(take + g * p) rows, g = 8192 (one granule), p = parts that hold rows of
 * the project inside the window.
 */
async function queryKeysInWindow(
  deps: ServiceDeps,
  input: EventChangesInput,
  after: string,
  windowEnd: Date | null,
  take: number
): Promise<EventKey[]> {
  const beforeWindowEnd = windowEnd
    ? sql`AND created_at < ${sql.dateTime64(formatClickhouseDateTime64(windowEnd))}`
    : sql.empty;
  const rows = await chQuery<EventKeyRow>(
    deps,
    sql`
      SELECT created_at, toString(id) AS event_id
      FROM events
      WHERE ${inBounds(input)}
        AND created_at > ${sql.dateTime64(after)} ${beforeWindowEnd}
      ORDER BY toDate(created_at), created_at
      LIMIT ${sql.uint64(take)}
    `,
    IN_ORDER_KEY_READ
  );
  return toEventKeys(rows);
}

/** One granule of `created_at` per part of the project: O(g * p) rows. */
async function queryFirstCreatedAt(
  deps: ServiceDeps,
  input: EventChangesInput
): Promise<string | null> {
  const rows = await chQuery<{ created_at: string }>(
    deps,
    sql`
      SELECT created_at
      FROM events
      WHERE ${inBounds(input)}
      ORDER BY toDate(created_at), created_at
      LIMIT 1
    `,
    IN_ORDER_KEY_READ
  );
  return rows[0]?.created_at ?? null;
}

/**
 * Full rows between two keys, both inclusive, in no fixed order. A range read
 * on the sort key with no sort and no limit.
 *
 * O(n + g * p) rows, n = rows between the keys, g = 8192, p = parts that hold
 * rows of the project between the two times.
 */
function queryRowsBetween(
  deps: ServiceDeps,
  input: EventChangesInput,
  first: EventKey,
  last: EventKey
): Promise<ExportedEvent[]> {
  const firstAt = sql.dateTime64(first.created_at);
  const lastAt = sql.dateTime64(last.created_at);
  return chQuery<ExportedEvent>(
    deps,
    sql`
      SELECT ${COLUMNS}
      FROM events
      WHERE ${inBounds(input)}
        AND created_at >= ${firstAt}
        AND created_at <= ${lastAt}
        AND (created_at, toString(id)) >= (${firstAt}, ${sql.string(first.id)})
        AND (created_at, toString(id)) <= (${lastAt}, ${sql.string(last.id)})
    `,
    ROW_READ
  );
}

/**
 * End of the next time window: the start of a UTC day, `spanDays` after the
 * day of `after`. `null` when the window would pass `to` or the present, so
 * the last window has no end of its own.
 */
function windowEndAfter(
  after: string,
  spanDays: number,
  to: Date | undefined
): Date | null {
  const dayStart =
    Math.floor(convertClickhouseDateToJs(after).getTime() / DAY_MS) * DAY_MS;
  const end = dayStart + spanDays * DAY_MS;
  const lastUsefulEnd = Math.min(to?.getTime() ?? Date.now(), Date.now());
  return end < lastUsefulEnd ? new Date(end) : null;
}

/**
 * The next `take` distinct keys after the cursor, in (created_at, id) order.
 * An event stored in two rows gives one key, so a page never ends between the
 * two rows.
 *
 * Time windows keep the ordered read on the parts near the cursor. With no
 * window ClickHouse opens every part after the cursor. A window starts at one
 * day and grows by 4 while it finds too few rows, so a dense project needs
 * one window and a sparse one needs O(log d) cheap ones, d = days to the next
 * rows.
 *
 * O(take + k + g * p) rows, k = rows that share the first or the last
 * millisecond, g = 8192, p = parts that hold rows of the project in the
 * windows read.
 */
async function queryNextKeys(
  deps: ServiceDeps,
  input: EventChangesInput,
  take: number
): Promise<EventKey[]> {
  const cursor = input.after;
  const keys = cursor
    ? await queryMillisecondKeys(
        deps,
        input,
        cursor.createdAt,
        cursor.eventId,
        take
      )
    : [];

  const startAt = cursor?.createdAt ?? (await queryFirstCreatedAt(deps, input));
  if (!startAt) {
    return keys;
  }
  let after = cursor
    ? startAt
    : millisecondBefore(convertClickhouseDateToJs(startAt));
  if (input.from && millisecondBefore(input.from) > after) {
    after = millisecondBefore(input.from);
  }

  let spanDays = 1;
  while (keys.length < take) {
    const want = take - keys.length;
    const windowEnd = windowEndAfter(after, spanDays, input.to);
    const rows = await queryKeysInWindow(deps, input, after, windowEnd, want);
    const isWindowRead = rows.length < want;
    if (isWindowRead) {
      keys.push(...distinctInOrder(rows));
      if (!windowEnd) {
        break;
      }
      after = millisecondBefore(windowEnd);
      spanDays *= WINDOW_GROWTH;
      continue;
    }
    // The limit may cut the last millisecond anywhere, and its keys came in no
    // fixed order. Read that millisecond again, in id order.
    const cutAt = rows.at(-1)!.created_at;
    keys.push(...distinctInOrder(rows.filter((row) => row.created_at < cutAt)));
    keys.push(
      ...(await queryMillisecondKeys(
        deps,
        input,
        cutAt,
        '',
        take - keys.length
      ))
    );
    after = cutAt;
  }
  return keys;
}

const keyOf = (createdAt: string, id: string): string => `${createdAt}|${id}`;

/**
 * One page of the events of a project, in (created_at, id) order, strictly
 * after the cursor. An event stored in more than one row is returned once.
 *
 * Two phases. The first reads only the keys `(created_at, id)` of the page, in
 * order. The second reads the full rows between the first and the last key.
 * So the wide columns are read for the rows of the page only, on any
 * ClickHouse version.
 *
 * O(limit + k + g * p) rows and O(limit) full rows, k = rows that share the
 * first or the last millisecond of the page, g = 8192, p = parts that hold
 * rows of the project in the time windows read.
 */
export function getEventChanges(
  deps: ServiceDeps,
  input: EventChangesInput
): Promise<EventChangesPage> {
  return withQueryTimeout(() => readPage(deps, input));
}

async function readPage(
  deps: ServiceDeps,
  input: EventChangesInput
): Promise<EventChangesPage> {
  const { limit } = input;
  const found = await queryNextKeys(deps, input, limit + 1);
  const keys = found.slice(0, limit);
  const first = keys[0];
  const last = keys.at(-1);
  if (!(first && last)) {
    return {
      data: [],
      next: encodeChangesCursor(input.after ?? START_CURSOR),
      hasMore: false,
    };
  }

  const inPage = new Set(keys.map((key) => keyOf(key.created_at, key.id)));
  const rows = await queryRowsBetween(deps, input, first, last);
  return {
    data: distinctInOrder(
      rows.filter((row) => inPage.has(keyOf(row.created_at, row.id)))
    ).map(toExportedEvent),
    next: encodeChangesCursor({
      createdAt: last.created_at,
      eventId: last.id,
    }),
    hasMore: found.length > limit,
  };
}

/** One item per (created_at, id), sorted. O(n log n) time, n = items. */
function distinctInOrder<T extends EventKey>(items: T[]): T[] {
  return items.sort(byCreatedAtThenId).filter((item, index, sorted) => {
    const previous = sorted[index - 1];
    return !(
      previous &&
      previous.created_at === item.created_at &&
      previous.id === item.id
    );
  });
}

function byCreatedAtThenId(a: EventKey, b: EventKey): number {
  if (a.created_at !== b.created_at) {
    return a.created_at < b.created_at ? -1 : 1;
  }
  if (a.id === b.id) {
    return 0;
  }
  return a.id < b.id ? -1 : 1;
}
