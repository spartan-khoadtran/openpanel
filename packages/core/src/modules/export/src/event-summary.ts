import { sql } from '@openpanel/db/src/clickhouse/sql';
import { chQuery } from '../../../ch-query';
import type { ServiceDeps } from '../../../services';
import { convertClickhouseDateToJs } from '../../event/src/dates';

const DAY_MS = 24 * 60 * 60 * 1000;
// One stream, so the first and last row are read in sort key order and the
// read stops after one block.
const IN_ORDER_READ = { max_threads: 1 } as const;

export interface EventSummary {
  project: { id: string; name: string };
  totalCount: number;
  firstEventAt: string | null;
  lastEventAt: string | null;
  /** Only days that have events, oldest first. */
  days: { date: string; count: number }[];
}

/** Start of a `YYYY-MM-DD` UTC day, moved by whole days, as a ClickHouse DateTime64(3) literal. */
function startOfUtcDay(day: string, addDays = 0): string {
  return new Date(Date.parse(`${day}T00:00:00.000Z`) + addDays * DAY_MS)
    .toISOString()
    .replace('T', ' ')
    .replace('Z', '');
}

/**
 * Event counts of one project: the total, the first and last `created_at`,
 * and the count per UTC day of `created_at` between `startDate` and `endDate`
 * (both inclusive, both optional).
 *
 * The total is counted from the primary index, and the first and last time are
 * one in-order read each: O(1) blocks. The days cost O(r) time and O(d) space,
 * r = events in the range (only `created_at` is read), d = days in the range.
 */
export async function getEventSummary(
  deps: ServiceDeps,
  input: { projectId: string; startDate?: string; endDate?: string }
): Promise<EventSummary> {
  const projectId = sql.string(input.projectId);
  const fromStart = input.startDate
    ? sql`AND created_at >= ${sql.dateTime64(startOfUtcDay(input.startDate))}`
    : sql.empty;
  const beforeEnd = input.endDate
    ? sql`AND created_at < ${sql.dateTime64(startOfUtcDay(input.endDate, 1))}`
    : sql.empty;

  const [project, totals, first, last, days] = await Promise.all([
    deps.db.project.findUnique({
      where: { id: input.projectId },
      select: { name: true },
    }),
    chQuery<{ total: number }>(
      deps,
      sql`SELECT count() AS total FROM events WHERE project_id = ${projectId}`
    ),
    chQuery<{ created_at: string }>(
      deps,
      sql`
        SELECT created_at FROM events WHERE project_id = ${projectId}
        ORDER BY toDate(created_at), created_at LIMIT 1
      `,
      IN_ORDER_READ
    ),
    chQuery<{ created_at: string }>(
      deps,
      sql`
        SELECT created_at FROM events WHERE project_id = ${projectId}
        ORDER BY toDate(created_at) DESC, created_at DESC LIMIT 1
      `,
      IN_ORDER_READ
    ),
    chQuery<{ date: string; count: number }>(
      deps,
      sql`
        SELECT toDate(created_at, 'UTC') AS date, count() AS count
        FROM events
        WHERE project_id = ${projectId} ${fromStart} ${beforeEnd}
        GROUP BY date
        ORDER BY date
      `
    ),
  ]);

  const firstAt = first[0]?.created_at;
  const lastAt = last[0]?.created_at;
  return {
    project: { id: input.projectId, name: project?.name ?? '' },
    totalCount: Number(totals[0]?.total ?? 0),
    firstEventAt: firstAt
      ? convertClickhouseDateToJs(firstAt).toISOString()
      : null,
    lastEventAt: lastAt
      ? convertClickhouseDateToJs(lastAt).toISOString()
      : null,
    days: days.map((day) => ({ date: day.date, count: Number(day.count) })),
  };
}
