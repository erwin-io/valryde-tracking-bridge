export function validateRedisUrl(value) {
  const url=new URL(value);
  if (url.protocol === 'rediss:') return url.href;
  if (url.protocol === 'redis:' && ['127.0.0.1','localhost','[::1]'].includes(url.hostname)) return url.href;
  throw new Error('BRIDGE_REDIS_URL must use verified TLS or loopback for isolated development');
}
