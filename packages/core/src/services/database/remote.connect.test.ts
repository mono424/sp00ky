import { describe, expect, it, vi } from 'vitest';
import { RemoteDatabaseService } from './remote';

const silentLogger = (): any => ({
  trace: vi.fn(),
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
  child: () => silentLogger(),
});

/** A service whose SDK client is stubbed: no socket, scripted answers. */
function stubbed(use: () => Promise<unknown> = async () => undefined, authenticate: () => Promise<unknown> = async () => undefined) {
  const svc = new RemoteDatabaseService({ endpoint: 'ws://db.test/rpc', namespace: 'main', database: 'app' } as any, silentLogger());
  const client = svc.getClient() as any;
  let status = 'disconnected';
  const sent: string[] = [];
  Object.defineProperty(client, 'status', { get: () => status, configurable: true });
  client.connect = vi.fn(async () => {
    status = 'connected';
  });
  client.use = vi.fn(() => {
    sent.push('use');
    return use();
  });
  client.authenticate = vi.fn(() => {
    sent.push('authenticate');
    return authenticate();
  });
  return { svc, client, sent };
}

describe('RemoteDatabaseService.connect', () => {
  it('sends use and authenticate together, before either answers', async () => {
    let answerUse!: () => void;
    const { svc, sent } = stubbed(() => new Promise<void>((r) => (answerUse = r)));
    svc.setAuthToken('tok');
    const connecting = svc.connect();
    await vi.waitFor(() => expect(sent).toEqual(['use', 'authenticate']));
    expect(svc.isAuthenticatedWith('tok')).toBe(false);
    answerUse();
    await connecting;
    expect(svc.isAuthenticatedWith('tok')).toBe(true);
  });

  it('keeps a socket already up under the same token, and rebuilds for a new one', async () => {
    const { svc, client } = stubbed();
    svc.setAuthToken('tok');
    await svc.connect();
    await svc.connect();
    expect(client.connect).toHaveBeenCalledTimes(1);
    svc.setAuthToken('other');
    await svc.connect();
    expect(client.connect).toHaveBeenCalledTimes(2);
  });

  it('fails the connect when either step fails, after both have settled', async () => {
    const refused = new Error('token expired');
    let answerUse!: () => void;
    const { svc } = stubbed(
      () => new Promise<void>((r) => (answerUse = r)),
      async () => {
        throw refused;
      }
    );
    svc.setAuthToken('tok');
    const connecting = svc.connect();
    let settled = false;
    connecting.catch(() => undefined).finally(() => (settled = true));
    await new Promise((r) => setTimeout(r, 0));
    expect(settled).toBe(false);
    answerUse();
    await expect(connecting).rejects.toBe(refused);
    expect(svc.isAuthenticatedWith('tok')).toBe(false);
  });

  it('connects anonymously with use alone', async () => {
    const { svc, sent } = stubbed();
    await svc.connect();
    expect(sent).toEqual(['use']);
  });
});
