export interface PersistenceAdapter {
  loadSnapshot(roomId: string): Promise<Uint8Array | null>;
  saveSnapshot(roomId: string, snapshot: Uint8Array): Promise<void>;
  appendDelta(roomId: string, delta: Uint8Array): Promise<number>;
  getDeltasSince(roomId: string, seq?: number): Promise<Uint8Array[]>;
  /** Delete deltas with seq < beforeSeq in this room and return the number removed. */
  pruneDeltas(roomId: string, beforeSeq: number): Promise<number>;
}

export { SqlitePersistenceAdapter, type SqliteDatabaseLike, type SqliteStatementLike } from './sqlite.js';
export { RedisPersistenceAdapter, type RedisClientLike } from './redis.js';
export {
  PostgresPersistenceAdapter,
  type PostgresClientLike,
  type PostgresQueryResultLike,
} from './postgres.js';
