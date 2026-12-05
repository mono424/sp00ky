import { describe, expect, it } from 'vitest';
import { AbstractDatabaseService } from './database';
import { createDatabaseEventSystem, DatabaseEventTypes } from './events/index';

class ConcurrentFake extends AbstractDatabaseService {
  protected eventType = DatabaseEventTypes.RemoteQuery;
  constructor(client: any, maxConcurrent = 6, maxLow = 2) {
    const noop = () => {};
    const logger: any = { debug: noop, trace: noop, error: noop, info: noop, warn: noop, child: () => logger };
    super(client, logger, createDatabaseEventSystem());
    this.maxConcurrentQueries = maxConcurrent;
    this.maxLowPriorityQueries = maxLow;
  }
  async connect() {}
}

describe('AbstractDatabaseService priority queue', () => {
  it('caps low-priority concurrency so foreground queries run immediately', async () => {
    const tick = async () => {
      for (let i = 0; i < 4; i++) await Promise.resolve();
    };
    const started: string[] = [];
    const resolvers = new Map<string, () => void>();
    const client = {
      query: (sql: string) => ({
        responses: () =>
          new Promise<any[]>((resolve) => {
            started.push(sql);
            resolvers.set(sql, () => resolve([{ success: true, result: sql }]));
          }),
      }),
    };
    const db = new ConcurrentFake(client, 4, 2);

    // Queue 4 low-priority queries: only 2 may enter immediately.
    const l1 = db.queryResponses('low-1', undefined, { priority: 'low' });
    const l2 = db.queryResponses('low-2', undefined, { priority: 'low' });
    const l3 = db.queryResponses('low-3', undefined, { priority: 'low' });
    const l4 = db.queryResponses('low-4', undefined, { priority: 'low' });
    await tick();
    expect(started).toEqual(['low-1', 'low-2']);

    // High-priority queries bypass queued low-priority queries immediately.
    const h1 = db.queryResponses('high-1', undefined, { priority: 'high' });
    const h2 = db.queryResponses('high-2', undefined, { priority: 'high' });
    await tick();
    expect(started).toEqual(['low-1', 'low-2', 'high-1', 'high-2']);

    // Release one slot with both normal and high queued: high wins.
    const n1 = db.queryResponses('normal-1', undefined, { priority: 'normal' });
    const h3 = db.queryResponses('high-3', undefined, { priority: 'high' });
    resolvers.get('high-1')!();
    await h1;
    await tick();
    expect(started).toEqual(['low-1', 'low-2', 'high-1', 'high-2', 'high-3']);

    // Release remaining high slots: normal runs before low-3/low-4.
    resolvers.get('high-2')!();
    resolvers.get('high-3')!();
    await Promise.all([h2, h3]);
    await tick();
    expect(started).toEqual(['low-1', 'low-2', 'high-1', 'high-2', 'high-3', 'normal-1']);

    // Finish everything cleanly.
    resolvers.get('normal-1')!();
    resolvers.get('low-1')!();
    resolvers.get('low-2')!();
    await Promise.all([n1, l1, l2]);
    await tick();
    expect(started).toEqual(['low-1', 'low-2', 'high-1', 'high-2', 'high-3', 'normal-1', 'low-3', 'low-4']);
    resolvers.get('low-3')!();
    resolvers.get('low-4')!();
    await Promise.all([l3, l4]);
  });
});
