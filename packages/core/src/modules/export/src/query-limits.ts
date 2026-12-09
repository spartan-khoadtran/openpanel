const SERVICE_UNAVAILABLE_STATUS = 503;
const CLICKHOUSE_TIMEOUT = 'TIMEOUT_EXCEEDED';

// The ClickHouse client gives up after 30 s and leaves the query running. A
// lower limit on the server stops the query and gives a clear error.
export const FEED_QUERY_SECONDS = 15;
export const SUMMARY_QUERY_SECONDS = 10;
export const SUMMARY_DAYS_BUDGET_MS = 20_000;

/** Answers 503: the read was stopped because it ran too long. */
export class ExportQueryTimeoutError extends Error {
  readonly status = SERVICE_UNAVAILABLE_STATUS;

  constructor() {
    super('The export query took too long. Try again, or ask for less.');
    this.name = 'ExportQueryTimeoutError';
  }
}

/** Turns a ClickHouse `max_execution_time` stop into `ExportQueryTimeoutError`. */
export async function withQueryTimeout<T>(read: () => Promise<T>): Promise<T> {
  try {
    return await read();
  } catch (error) {
    const isTimeout =
      typeof error === 'object' &&
      error !== null &&
      (error as { type?: unknown }).type === CLICKHOUSE_TIMEOUT;
    if (isTimeout) {
      throw new ExportQueryTimeoutError();
    }
    throw error;
  }
}
