import { type SqlFragment, sql } from '@openpanel/db/src/clickhouse/sql';
import { chQuery } from '../../../ch-query';
import type { ServiceDeps } from '../../../services';
import { convertClickhouseDateToJs } from '../../event/src/dates';
import { validCreatedAt } from './event-time-range';
import {
  ExportQueryTimeoutError,
  SUMMARY_DAYS_BUDGET_MS,
  SUMMARY_QUERY_SECONDS,
  withQueryTimeout,
} from './query-limits';

const DAY_MS = 24 * 60 * 60 * 1000;
// One stream, so the first and last row are read in sort key order and the
// read stops after one block.
const IN_ORDER_READ = {
  max_threads: 1,
  max_block_size: '8192',
  max_execution_time: SUMMARY_QUERY_SECONDS,
} as const;
const TOTAL_READ = {
  max_threads: 2,
  max_execution_time: SUMMARY_QUERY_SECONDS,
} as const;
const DAY_COUNT_THREADS = 2;
const MS_PER_SECOND = 1000;
export const SUMMARY_MAX_DAYS = 400;
// uniqExact holds every id of one query in memory, about 90 bytes per row
// (measured). A chunk of days keeps that near 90 MiB.
const DISTINCT_CHUNK_ROWS = 1_000_000;

export interface EventSummary {
  project: { id: string; name: string };
  /** The UTC days that `days` covers, both inclusive. */
  range: { startDate: string; endDate: string };
  totalCount: number;
  firstEventAt: string | null;
  lastEventAt: string | null;
  /** Only days that have events, oldest first. `count` is distinct event ids. */
  days: { date: string; count: number }[];
}

export interface EventSummaryInput {
  projectId: string;
  /** `YYYY-MM-DD`, inclusive. */
  startDate?: string;
  /** `YYYY-MM-DD`, inclusive. */
  endDate?: string;
}

const toUtcDay = (time: number): string =>
  new Date(time).toISOString().slice(0, 'YYYY-MM-DD'.length);

const utcDayStart = (day: string): number => Date.parse(`${day}T00:00:00.000Z`);

/** Days from `startDate` to `endDate`, both counted. */
export function daysInRange(startDate: string, endDate: string): number {
  return (utcDayStart(endDate) - utcDayStart(startDate)) / DAY_MS + 1;
}

/**
 * A missing end is today in UTC, or `SUMMARY_MAX_DAYS` from a given start. A
 * missing start is `SUMMARY_MAX_DAYS` before the end. So a call with no dates
 * reads the last 400 days and not the whole project.
 */
export function resolveSummaryRange(
  input: Pick<EventSummaryInput, 'startDate' | 'endDate'>,
  now: number
): { startDate: string; endDate: string } {
  const span = (SUMMARY_MAX_DAYS - 1) * DAY_MS;
  if (input.startDate && input.endDate) {
    return { startDate: input.startDate, endDate: input.endDate };
  }
  if (input.startDate) {
    return {
      startDate: input.startDate,
      endDate: toUtcDay(utcDayStart(input.startDate) + span),
    };
  }
  const endDate = input.endDate ?? toUtcDay(now);
  return { startDate: toUtcDay(utcDayStart(endDate) - span), endDate };
}

interface TimeRange {
  /** Inclusive DateTime64(3) literal, `null` for no bound. */
  from: string | null;
  /** Exclusive DateTime64(3) literal, `null` for no bound. */
  before: string | null;
}

function inRange(projectId: string, range: TimeRange): SqlFragment {
  const from = range.from
    ? sql`AND created_at >= ${sql.dateTime64(range.from)}`
    : sql.empty;
  const before = range.before
    ? sql`AND created_at < ${sql.dateTime64(range.before)}`
    : sql.empty;
  return sql`project_id = ${sql.string(projectId)} AND ${validCreatedAt} ${from} ${before}`;
}

/**
 * Cuts the range at day starts, so each part holds about `chunkRows` stored
 * rows. The parts cover the whole range with no gap. O(d), d = days.
 */
function chunkByRows(
  rowsPerDay: { date: string; rows: number }[],
  range: TimeRange,
  chunkRows: number
): TimeRange[] {
  const chunks: TimeRange[] = [];
  let from = range.from;
  let rows = 0;
  for (const day of rowsPerDay) {
    const isChunkFull = rows > 0 && rows + day.rows > chunkRows;
    if (isChunkFull) {
      const dayStart = startOfUtcDay(day.date);
      chunks.push({ from, before: dayStart });
      from = dayStart;
      rows = 0;
    }
    rows += day.rows;
  }
  chunks.push({ from, before: range.before });
  return chunks;
}

/**
 * Distinct event ids per UTC day. A row count per day comes first and only
 * reads `created_at`. It sizes the chunks for the exact count, which run one
 * after the other so memory stays near one chunk.
 *
 * All of it shares one time budget, so the call ends with a timeout and
 * never runs on.
 *
 * O(r) time, r = stored rows in the range. O(min(r, c)) memory in ClickHouse,
 * c = `chunkRows`, or the rows of one day when a day holds more.
 */
async function queryDistinctPerDay(
  deps: ServiceDeps,
  projectId: string,
  range: TimeRange,
  chunkRows: number
): Promise<{ date: string; count: number }[]> {
  const deadline = Date.now() + SUMMARY_DAYS_BUDGET_MS;
  const withinBudget = () => {
    const secondsLeft = Math.ceil((deadline - Date.now()) / MS_PER_SECOND);
    if (secondsLeft <= 0) {
      throw new ExportQueryTimeoutError();
    }
    return { max_threads: DAY_COUNT_THREADS, max_execution_time: secondsLeft };
  };
  const rowsPerDay = await chQuery<{ date: string; rows: number }>(
    deps,
    sql`
      SELECT toDate(created_at, 'UTC') AS date, count() AS rows
      FROM events
      WHERE ${inRange(projectId, range)}
      GROUP BY date
      ORDER BY date
    `,
    withinBudget()
  );
  const days: { date: string; count: number }[] = [];
  for (const chunk of chunkByRows(rowsPerDay, range, chunkRows)) {
    const counted = await chQuery<{ date: string; count: number }>(
      deps,
      sql`
        SELECT toDate(created_at, 'UTC') AS date, uniqExact(id) AS count
        FROM events
        WHERE ${inRange(projectId, chunk)}
        GROUP BY date
        ORDER BY date
      `,
      withinBudget()
    );
    days.push(
      ...counted.map((day) => ({ date: day.date, count: Number(day.count) }))
    );
  }
  return days;
}

/** Start of a `YYYY-MM-DD` UTC day, moved by whole days, as a ClickHouse DateTime64(3) literal. */
function startOfUtcDay(day: string, addDays = 0): string {
  return new Date(Date.parse(`${day}T00:00:00.000Z`) + addDays * DAY_MS)
    .toISOString()
    .replace('T', ' ')
    .replace('Z', '');
}

/**
 * Event counts of one project: the stored row total, the first and last
 * `created_at`, and the distinct event ids per UTC day of `created_at` between
 * `startDate` and `endDate` (both inclusive). See `resolveSummaryRange` for a
 * missing date.
 *
 * Rows with a `created_at` outside the valid range are left out of all of it.
 *
 * The total is a row count from the primary index, so an event stored twice
 * counts twice there. The first and last time are one in-order read each, one
 * block per part. The days cost O(r) time, r = stored rows in the range.
 */
export function getEventSummary(
  deps: ServiceDeps,
  input: EventSummaryInput,
  distinctChunkRows = DISTINCT_CHUNK_ROWS
): Promise<EventSummary> {
  return withQueryTimeout(() => readSummary(deps, input, distinctChunkRows));
}

async function readSummary(
  deps: ServiceDeps,
  input: EventSummaryInput,
  distinctChunkRows: number
): Promise<EventSummary> {
  const inProject = inRange(input.projectId, { from: null, before: null });
  const range = resolveSummaryRange(input, Date.now());
  const dayRange: TimeRange = {
    from: startOfUtcDay(range.startDate),
    before: startOfUtcDay(range.endDate, 1),
  };

  const [project, totals, first, last, days] = await Promise.all([
    deps.db.project.findUnique({
      where: { id: input.projectId },
      select: { name: true },
    }),
    chQuery<{ total: number }>(
      deps,
      sql`SELECT count() AS total FROM events WHERE ${inProject}`,
      TOTAL_READ
    ),
    chQuery<{ created_at: string }>(
      deps,
      sql`
        SELECT created_at FROM events WHERE ${inProject}
        ORDER BY toDate(created_at), created_at LIMIT 1
      `,
      IN_ORDER_READ
    ),
    chQuery<{ created_at: string }>(
      deps,
      sql`
        SELECT created_at FROM events WHERE ${inProject}
        ORDER BY toDate(created_at) DESC, created_at DESC LIMIT 1
      `,
      IN_ORDER_READ
    ),
    queryDistinctPerDay(deps, input.projectId, dayRange, distinctChunkRows),
  ]);

  const firstAt = first[0]?.created_at;
  const lastAt = last[0]?.created_at;
  return {
    project: { id: input.projectId, name: project?.name ?? '' },
    range,
    totalCount: Number(totals[0]?.total ?? 0),
    firstEventAt: firstAt
      ? convertClickhouseDateToJs(firstAt).toISOString()
      : null,
    lastEventAt: lastAt
      ? convertClickhouseDateToJs(lastAt).toISOString()
      : null,
    days,
  };
}
