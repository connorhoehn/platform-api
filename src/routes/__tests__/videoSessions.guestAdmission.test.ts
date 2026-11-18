// O-090: an interview guest creates (finds), joins and binds its call only
// once the BFF's waiting room has admitted it, and never for another
// interview. The guest gate (middleware/auth.ts, __tests__/guest-scope.test.ts)
// lets these three routes through for the guest's own lobby; this file shows
// that each of them then asks the BFF's /lobby-access with the guest's own
// bearer BEFORE it reads a session or calls LVS, and stops at a refusal. The
// lobby check is the real one (lib/lobbyAccess.ts over lib/lobbyAuthority.ts);
// only the BFF (fetch) and the repositories are stand-ins.
import express, { type NextFunction, type Request, type Response } from 'express';

const mockFindActiveByLobbyName = jest.fn();
const mockGetSession = jest.fn();
const mockCreateSession = jest.fn();

jest.mock('../../lib/lobbyAccess', () => {
  const actual = jest.requireActual('../../lib/lobbyAccess');
  const { askLobbyAuthority } = jest.requireActual('../../lib/lobbyAuthority');
  const access = actual.makeLobbyAccess({
    roomBySlug: async () => null,
    isRoomMember: async () => false,
    isChannelMember: async () => false,
    documentExists: async () => false,
    assertCanReadDocument: async () => { throw new Error('no documents here'); },
    orgiqLobbyAuthority: (req: Request, lobbyName: string) => {
      const h = req.headers.authorization;
      return askLobbyAuthority(h?.startsWith('Bearer ') ? h.slice(7) : '', lobbyName);
    },
    governedTenant: (tenant: string) => tenant === 'interviews',
  });
  return { ...actual, lobbyAccess: () => access };
});
jest.mock('../../middleware/auth', () => ({
  requireAuth: (_req: Request, _res: Response, next: NextFunction) => next(),
  optionalAuth: (_req: Request, _res: Response, next: NextFunction) => next(),
}));
jest.mock('../../lib/video-auth', () => ({ VIDEO_API_URL: 'https://video.test' }));
jest.mock('../../repositories', () => ({
  hangoutRoomRepo: { getRoomBySlug: async () => null },
  videoSessionRepo: {
    createSession: (...a: unknown[]) => mockCreateSession(...a),
    findActiveByLobbyName: (...a: unknown[]) => mockFindActiveByLobbyName(...a),
    getSession: (...a: unknown[]) => mockGetSession(...a),
    getSessionsByDocument: async () => [],
    findByChannelArn: async () => null,
    endSession: async () => undefined,
  },
  profileRepo: { getProfile: async () => null },
  workSourceAccountRepo: { ensureVerifiedPrincipal: async () => undefined },
}));
jest.mock('../../recordings/liveCaptions', () => ({ startLiveCaptions: jest.fn(), stopLiveCaptions: jest.fn() }));
jest.mock('../../lib/redis-client.js', () => ({ getRedisClient: async () => null }));

const mockFetch = jest.fn();
(globalThis as unknown as { fetch: typeof mockFetch }).fetch = mockFetch;

import { videoSessionsRouter, __resetSfuBreakerForTests } from '../videoSessions';
import { errorHandler } from '../../middleware/error-handler';

const BFF = 'https://bff.test/api/realtime';
const OWN = 'interviews:interview:iv-1';
const OTHER = 'interviews:interview:iv-2';
const guest = { sub: 'guest:inv-1', orgId: 'interviews', tenants: [], role: 'interview-guest', authKind: 'orgiq-hs256', guest: { interviewId: 'iv-1' } };
const panelRow = { documentId: OWN, sessionId: 's-1', channelArn: 'arn:iv', status: 'active', startedBy: 'lead-1', orgId: 'interviews', participants: [],
  recording: { enabled: true, transcribe: true, reason: 'interview-consented' } };

type Res = { statusCode: number; body: any; ended: boolean };
async function call(url: string, body: Record<string, unknown>): Promise<Res> {
  const app = express();
  app.use(express.json());
  app.use('/api/video', videoSessionsRouter);
  app.use(errorHandler);
  const res: Res & Record<string, unknown> = { statusCode: 200, body: undefined, ended: false } as Res & Record<string, unknown>;
  let done!: () => void;
  const finished = new Promise<void>((r) => { done = r; });
  Object.assign(res, {
    status(c: number) { res.statusCode = c; return res; },
    json(b: unknown) { res.body = b; res.ended = true; done(); return res; },
    send(b: unknown) { res.body = b; res.ended = true; done(); return res; },
    end() { res.ended = true; done(); return res; },
    setHeader() { return res; }, getHeader() { return undefined; },
  });
  const req = { method: 'POST', url, originalUrl: url, path: url, headers: { 'content-type': 'application/json', authorization: 'Bearer guest-token' },
    query: {}, body, user: guest, params: {}, ip: '127.0.0.1' } as unknown as Request;
  await new Promise<void>((resolve, reject) => {
    (app as unknown as (q: Request, s: Response, n: NextFunction) => void)(req, res as unknown as Response, (err?: unknown) => {
      if (err) { reject(err); return; }
      if (!res.ended) res.statusCode = 404;
      resolve();
    });
    finished.then(resolve, reject);
  });
  return res;
}

/** The BFF's waiting room: `admitted` decides /lobby-access; anything else at the BFF is unexpected. */
let admitted = false;
beforeEach(() => {
  admitted = false;
  process.env.VIDEO_SERVICE_TOKEN = 'svc-test';
  process.env.LOBBY_AUTHORITY_URL = `${BFF}/lobby-access`;
  for (const m of [mockFindActiveByLobbyName, mockGetSession, mockCreateSession, mockFetch]) m.mockReset();
  mockFindActiveByLobbyName.mockResolvedValue(panelRow);
  mockGetSession.mockResolvedValue(null);
  mockFetch.mockImplementation(async (url: string) => {
    if (url === `${BFF}/lobby-access`) return new Response(JSON.stringify({ allowed: admitted }), { status: admitted ? 200 : 403 });
    if (String(url).startsWith(BFF)) throw new Error(`BFF asked unexpectedly: ${url}`);
    return new Response(JSON.stringify({ sessionId: 'arn:iv', channelArn: 'arn:iv', sessionFound: true }), { status: 200 });
  });
  __resetSfuBreakerForTests();
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => jest.restoreAllMocks());
const saved = process.env.LOBBY_AUTHORITY_URL;
afterAll(() => { if (saved === undefined) delete process.env.LOBBY_AUTHORITY_URL; else process.env.LOBBY_AUTHORITY_URL = saved; });

const bffAsks = () => mockFetch.mock.calls.filter(([u]) => String(u).startsWith(BFF));
const lvsCalls = () => mockFetch.mock.calls.filter(([u]) => String(u).startsWith('https://video.test'));
const binding = (lobbyName: string) => ({ lobbyName, callId: 'call-1', participantId: 'p-guest', clientId: 'tab-1' });

const ROUTES: Array<[string, string, (lobby: string) => Record<string, unknown>]> = [
  ['create (find)', '/api/video/sessions', (lobbyName) => ({ lobbyName })],
  ['join', '/api/video/sessions/s-1/join', (lobbyName) => ({ lobbyName })],
  ['call-binding', '/api/video/sessions/s-1/call-binding', binding],
];

describe('before the waiting room admits the guest', () => {
  it.each(ROUTES)('%s answers 404 after asking the BFF with the guest\'s bearer, and reads and calls nothing else', async (_label, url, body) => {
    const res = await call(url, body(OWN));
    expect(res.statusCode).toBe(404);
    expect(bffAsks()).toHaveLength(1);
    const [, init] = bffAsks()[0];
    expect(init.headers.authorization).toBe('Bearer guest-token');
    expect(JSON.parse(init.body)).toEqual({ lobbyName: OWN });
    expect(mockFindActiveByLobbyName).not.toHaveBeenCalled();
    expect(mockGetSession).not.toHaveBeenCalled();
    expect(lvsCalls()).toHaveLength(0);
    expect(mockCreateSession).not.toHaveBeenCalled();
  });
});

describe('another interview\'s lobby, even with the guest admitted to its own', () => {
  it.each(ROUTES)('%s answers 404 without asking the BFF', async (_label, url, body) => {
    admitted = true;
    const res = await call(url, body(OTHER));
    expect(res.statusCode).toBe(404);
    expect(bffAsks()).toHaveLength(0);
    expect(mockFindActiveByLobbyName).not.toHaveBeenCalled();
    expect(mockGetSession).not.toHaveBeenCalled();
    expect(lvsCalls()).toHaveLength(0);
  });
});

describe('once admitted', () => {
  it('create finds the panel\'s call (findOrCreate forced) and writes no session row; a call that records is re-asked its decision (recordings/interviewRecordingLive.ts)', async () => {
    admitted = true;
    const res = await call('/api/video/sessions', { lobbyName: OWN });
    expect(res.statusCode).toBe(200);
    expect(res.body).toMatchObject({ sessionId: 's-1', reused: true });
    expect(bffAsks().map(([u]) => u)).toEqual([`${BFF}/lobby-access`, `${BFF}/recording-decision`]);
    expect(JSON.parse(lvsCalls()[0][1].body)).toMatchObject({ lobbyName: OWN, findOrCreate: true });
    expect(mockCreateSession).not.toHaveBeenCalled();
  });

  it('the call hook\'s own create and join bodies (documentId as the lobby\'s alias) find and join the panel\'s call', async () => {
    admitted = true;
    const res = await call('/api/video/sessions', { lobbyName: OWN, documentId: OWN, displayName: 'Candidate', findOrCreate: true });
    expect(res.statusCode).toBe(200);
    expect(res.body).toMatchObject({ sessionId: 's-1', reused: true });
    expect(mockCreateSession).not.toHaveBeenCalled();
    await call('/api/video/sessions/s-1/join', { lobbyName: OWN, documentId: OWN, displayName: 'Candidate' });
    expect(mockGetSession).toHaveBeenCalledWith(OWN, 's-1');
  });

  it.each(ROUTES.slice(1))('%s goes past the lobby check to the session itself', async (_label, url, body) => {
    admitted = true;
    await call(url, body(OWN));
    expect(bffAsks().length).toBeGreaterThanOrEqual(1);
    expect(mockGetSession).toHaveBeenCalledWith(OWN, 's-1');
  });

  it('is asked again every time: admitted, then refused (the lead removed the guest), stops at the lobby check', async () => {
    admitted = true;
    await call('/api/video/sessions/s-1/join', { lobbyName: OWN });
    expect(mockGetSession).toHaveBeenCalledTimes(1);
    admitted = false;
    const res = await call('/api/video/sessions/s-1/join', { lobbyName: OWN });
    expect(res.statusCode).toBe(404);
    expect(mockGetSession).toHaveBeenCalledTimes(1);
    expect(bffAsks()).toHaveLength(2);
  });
});
