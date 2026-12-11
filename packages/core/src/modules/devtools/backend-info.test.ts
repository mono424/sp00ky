import { afterEach, describe, expect, it, vi } from 'vitest';
import { DevToolsService } from './index';

vi.mock('pino', async () => ({ default: (await import('pino/browser.js' as string)).default }));

/**
 * `fn::spooky::info()` is an HTTP call from SurrealDB to the SSP. Fired at
 * construction it ran on every page load of every user, in the middle of boot,
 * for a panel almost nobody had open. It now waits for a consumer.
 */
function harness() {
  const listeners: ((e: any) => void)[] = [];
  const fakeWindow: any = { postMessage: () => {}, addEventListener: (_t: string, cb: (e: any) => void) => listeners.push(cb), dispatchEvent: () => true };
  fakeWindow.self = fakeWindow;
  vi.stubGlobal('window', fakeWindow);
  vi.stubGlobal('CustomEvent', class {
    constructor(public type: string) {}
  });
  const noop = () => {};
  const logger: any = { debug: noop, info: noop, warn: noop, error: noop, trace: noop };
  logger.child = () => logger;
  const local: any = { query: async () => [], getConfig: () => ({ store: 'memory' }), currentBucketId: 'anon', storageHealth: { status: 'memory', fallback: false } };
  const remote = { query: vi.fn(async () => [[]]) };
  let onAuth: () => void = noop;
  const auth: any = {
    isAuthenticated: false,
    currentUser: undefined,
    eventSystem: { subscribe: (_type: unknown, cb: () => void) => (onAuth = cb) },
  };
  const dataManager: any = { getActiveQueries: () => [], getQueryById: () => undefined, phaseTimings: () => ({}) };
  new DevToolsService(local, remote as any, logger, { tables: [] } as any, auth, dataManager);
  const connect = () => listeners.forEach((cb) => cb({ source: fakeWindow, data: { type: 'SP00KY_DEVTOOLS_CONNECT' } }));
  return { remote, auth, fakeWindow, connect, signIn: () => ((auth.isAuthenticated = true), onAuth()) };
}

describe('DevTools backend info', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it('is not fetched by a page nobody inspects, not even on sign-in', () => {
    const { remote, signIn } = harness();
    signIn();
    expect(remote.query).not.toHaveBeenCalled();
  });

  it('is fetched when a panel connects, and again once auth resolves', async () => {
    vi.useFakeTimers();
    const { remote, connect, signIn } = harness();
    connect();
    expect(remote.query).toHaveBeenCalledTimes(1);
    expect(remote.query).toHaveBeenCalledWith('RETURN fn::spooky::info()');
    // While that fetch is out, sign-in does not start a second one.
    signIn();
    expect(remote.query).toHaveBeenCalledTimes(1);
    // Answered and still unavailable (the fake answers nothing usable): sign-in tries again at once.
    await vi.advanceTimersByTimeAsync(0);
    signIn();
    expect(remote.query).toHaveBeenCalledTimes(2);
  });

  it('is fetched on an explicit state pull, at most once per retry window', async () => {
    vi.useFakeTimers();
    const { remote, fakeWindow } = harness();
    fakeWindow.__00__.getState();
    await vi.advanceTimersByTimeAsync(0);
    fakeWindow.__00__.getState();
    expect(remote.query).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(30_001);
    fakeWindow.__00__.getState();
    expect(remote.query).toHaveBeenCalledTimes(2);
  });
});
