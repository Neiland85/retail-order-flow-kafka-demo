import pg, { type Pool } from 'pg';

export const DATABASE_LIMITS = Object.freeze({
  connectionTimeoutMillis: 2000,
  idleTimeoutMillis: 30000,
  queryTimeoutMillis: 6000,
  lockTimeoutMillis: 1000,
  statementTimeoutMillis: 3000,
  transactionTimeoutMillis: 5000,
  idleInTransactionTimeoutMillis: 2000,
});

export function createDatabasePool(connectionString: string): Pool {
  if (!connectionString.trim()) {
    throw new Error('DATABASE_URL must not be empty');
  }

  const url = new URL(connectionString);

  if (url.searchParams.has('options') || url.searchParams.has('query_timeout')) {
    throw new Error('DATABASE_URL must not override runtime session options');
  }

  const options = [
    `-c lock_timeout=${DATABASE_LIMITS.lockTimeoutMillis}`,
    `-c statement_timeout=${DATABASE_LIMITS.statementTimeoutMillis}`,
    `-c transaction_timeout=${DATABASE_LIMITS.transactionTimeoutMillis}`,
    `-c idle_in_transaction_session_timeout=${DATABASE_LIMITS.idleInTransactionTimeoutMillis}`,
  ].join(' ');

  return new pg.Pool({
    connectionString,
    options,
    max: 10,
    query_timeout: DATABASE_LIMITS.queryTimeoutMillis,
    connectionTimeoutMillis: DATABASE_LIMITS.connectionTimeoutMillis,
    idleTimeoutMillis: DATABASE_LIMITS.idleTimeoutMillis,
  });
}
