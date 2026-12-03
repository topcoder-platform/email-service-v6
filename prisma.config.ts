import { config } from 'dotenv';
import { defineConfig } from 'prisma/config';

config({ override: false, quiet: true });

/**
 * Adds the configured PostgreSQL schema to the datasource URL used by Prisma
 * CLI commands without exposing the URL in logs.
 *
 * @param databaseUrl - Valid PostgreSQL connection URL.
 * @param schema - Validated PostgreSQL schema name.
 * @returns The datasource URL with its schema query parameter set.
 * @throws {TypeError} When the database URL is invalid.
 */
function withPostgresSchema(databaseUrl: string, schema: string): string {
  const url = new URL(databaseUrl);
  url.searchParams.set('schema', schema);
  return url.toString();
}

const databaseUrl = prismaCliUrl(process.env['DATABASE_URL']);
const postgresSchema = process.env['POSTGRES_SCHEMA'];

// The native Prisma migration engine uses different TLS parameters than pg.
function prismaCliUrl(value: string | undefined) {
  if (!value || !URL.canParse(value)) return value;
  const url = new URL(value);
  const ca = url.searchParams.get('sslrootcert');
  if (url.searchParams.get('sslmode') !== 'verify-full' || !ca) return value;

  url.searchParams.set('sslmode', 'require');
  url.searchParams.set('sslaccept', 'strict');
  url.searchParams.set('sslcert', ca);
  url.searchParams.delete('sslrootcert');
  return url.toString();
}

export default defineConfig({
  schema: 'prisma/schema.prisma',
  migrations: {
    path: 'prisma/migrations',
  },
  datasource: {
    url:
      databaseUrl && postgresSchema
        ? withPostgresSchema(databaseUrl, postgresSchema)
        : databaseUrl,
  },
});
