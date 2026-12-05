import type { RedisOptions } from 'ioredis';

/**
 * Translate a Redis connection URL into ioredis options.
 *
 * Managed Redis providers (e.g. Upstash) require TLS and authenticate with an
 * ACL user: `rediss://default:<password>@<host>:6379`. Parsing the URL by hand
 * and keeping only host/port/password silently drops the TLS flag and the
 * username, so the client keeps retrying against an endpoint that only speaks
 * TLS. Local Docker Redis (`redis://…`) resolves to the same plain options as
 * before.
 */
export function redisOptionsFromUrl(rawUrl: string): RedisOptions {
  const url = new URL(rawUrl);
  const options: RedisOptions = {
    host: url.hostname,
    port: parseInt(url.port, 10) || 6379,
  };
  if (url.username) {
    options.username = decodeURIComponent(url.username);
  }
  if (url.password) {
    options.password = decodeURIComponent(url.password);
  }
  if (url.protocol === 'rediss:') {
    options.tls = {};
  }
  return options;
}
