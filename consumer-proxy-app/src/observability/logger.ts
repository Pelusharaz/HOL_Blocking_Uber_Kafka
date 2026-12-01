import pino from 'pino';
import type { Logger } from '../core/types.js';

export function createLogger(level = 'info'): Logger {
  const base = pino({ level, base: { svc: 'consumer-proxy' }, timestamp: pino.stdTimeFunctions.isoTime });
  // pino's signature is (obj, msg) / (msg); adapt to our minimal Logger port.
  return {
    debug: (o, m) => (typeof o === 'string' ? base.debug(o) : base.debug(o, m)),
    info: (o, m) => (typeof o === 'string' ? base.info(o) : base.info(o, m)),
    warn: (o, m) => (typeof o === 'string' ? base.warn(o) : base.warn(o, m)),
    error: (o, m) => (typeof o === 'string' ? base.error(o) : base.error(o, m)),
  };
}
