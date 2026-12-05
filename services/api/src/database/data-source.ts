import 'reflect-metadata';
import '../load-env';
import { DataSource } from 'typeorm';
import { join } from 'path';

/**
 * AppDataSource is used exclusively by the TypeORM CLI for generating,
 * running, and reverting migrations.  The NestJS application uses its own
 * TypeOrmModule.forRootAsync() configuration in app.module.ts.
 */
const databaseUrl =
  process.env.DATABASE_URL ||
  'postgresql://postgres:postgres@localhost:5432/boardupscale';

/**
 * Managed Postgres (Neon, Render, RDS, …) requires TLS. Enable it when the URL
 * asks for it (`sslmode=require`, which Neon emits by default) or when DB_SSL
 * is set explicitly. Plain local Docker connections have neither and stay
 * unencrypted, so existing dev setup is unchanged.
 */
const requiresSsl =
  process.env.DB_SSL === 'true' ||
  /[?&]sslmode=(require|verify-ca|verify-full|no-verify)\b/.test(databaseUrl);

export const AppDataSource = new DataSource({
  type: 'postgres',
  url: databaseUrl,
  ssl: requiresSsl ? { rejectUnauthorized: false } : false,
  entities: [join(__dirname, '/../**/*.entity{.ts,.js}')],
  migrations: [join(__dirname, '/migrations/*{.ts,.js}')],
  synchronize: false,
  logging: process.env.NODE_ENV === 'development',
});
