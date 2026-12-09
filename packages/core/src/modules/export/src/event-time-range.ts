import { type SqlFragment, sql } from '@openpanel/db/src/clickhouse/sql';

// The sort key of `events` has toDate(created_at), and a Date only holds
// 1970-01-01 to 2149-06-06. Outside it toDate wraps and the rows sort wrong.
export const MIN_CREATED_AT = '1970-01-01 00:00:00.000';
export const MAX_CREATED_AT_EXCLUSIVE = '2149-06-07 00:00:00.000';

const MIN_CREATED_AT_MS = Date.parse('1970-01-01T00:00:00.000Z');
const MAX_CREATED_AT_EXCLUSIVE_MS = Date.parse('2149-06-07T00:00:00.000Z');

/** Rows outside this range are served by no export route. */
export const validCreatedAt: SqlFragment = sql`
  created_at >= ${sql.dateTime64(MIN_CREATED_AT)}
  AND created_at < ${sql.dateTime64(MAX_CREATED_AT_EXCLUSIVE)}
`;

export function isValidCreatedAt(time: Date): boolean {
  const ms = time.getTime();
  return ms >= MIN_CREATED_AT_MS && ms < MAX_CREATED_AT_EXCLUSIVE_MS;
}
