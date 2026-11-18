// Interviews tenant row I2.6, the session side: an interview's call records
// only when the BFF says the consents are in (contract D2), the client's
// recordingConfiguration is ignored for the family, captions follow the
// transcript answer, and a guest who reaches the call first starts nothing.
// Every other family's decision is unchanged and never asks the BFF.
import express, { type NextFunction, type Request, type Response } from 'express';

const mockCreateSession = jest.fn();
const mockFindActiveByLobbyName = jest.fn();
const mockGetSessionsByDocument = jest.fn();
const mockFindByChannelArn = jest.fn();
const mockGetProfile = jest.fn();
const mockStartLiveCaptions = jest.fn();
const mockStopLiveCaptions = jest.fn();
const mockSetRecordingDecision = jest.fn();

jest.mock('../../lib/lobbyAccess', () => ({
  tenantLobby: jest.requireActual('../../lib/lobbyAccess').tenantLobby,
  lobbyAccess: () => ({ canUseLobby: async () => true, assertLobbyAccess: async () => undefined }),
}));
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
    getSessionsByDocument: (...a: unknown[]) => mockGetSessionsByDocument(...a),
    findByChannelArn: (...a: unknown[]) => mockFindByChannelArn(...a),
    endSession: async () => undefined,
    setRecordingDecision: (...a: unknown[]) => mockSetRecordingDecision(...a),
  },
  profileRepo: { getProfile: (...a: unknown[]) => mockGetProfile(...a) },
  workSourceAccountRepo: { ensureVerifiedPrincipal: async () => undefined },
}));
jest.mock('../../recordings/liveCaptions', () => ({
  startLiveCaptions: (...a: unknown[]) => mockStartLiveCaptions(...a),
  stopLiveCaptions: (...a: unknown[]) => mockStopLiveCaptions(...a),
}));
jest.mock('../../lib/redis-client.js', () => ({ getRedisClient: async () => null }));

const mockFetch = jest.fn();
(globalThis as unknown as { fetch: typeof mockFetch }).fetch = mockFetch;

import { videoSessionsRouter, __resetSfuBreakerForTests } from '../videoSessions';
import { errorHandler } from '../../middleware/error-handler';

const BFF = 'https://bff.test/api/realtime';
const DECISION_URL = `${BFF}/recording-decision`;
const LOBBY = 'interviews:interview:iv-1';
const lead = { sub: 'lead-1', orgId: 'interviews' };
const guest = { sub: 'guest:inv-1', role: 'interview-guest', guest: { interviewId: 'iv-1' } };

type Res = { statusCode: number; body: any; ended: boolean };
async function call(method: string, url: string, body: unknown, user: Record<string, unknown> = lead): Promise<Res> {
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
  const req = { method, url, originalUrl: url, path: url, headers: { 'content-type': 'application/json', authorization: 'Bearer caller-token' },
    query: {}, body, user, params: {}, ip: '127.0.0.1' } as unknown as Request;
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

type FetchResponse = globalThis.Response;
const lvsCreated = (arn = 'arn:iv', found = false) => new Response(JSON.stringify({ sessionId: arn, channelArn: arn, sessionFound: found }), { status: 200 });
const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });

/** Route the global fetch: the BFF's decision answer, else LVS. */
function world(decision: (() => Promise<FetchResponse>) | null, lvs: () => FetchResponse = () => lvsCreated()) {
  mockFetch.mockImplementation(async (url: string) => {
    if (String(url).startsWith(BFF)) {
      if (!decision) throw new Error(`BFF asked unexpectedly: ${url}`);
      return decision();
    }
    return lvs();
  });
}
const bffCalls = () => mockFetch.mock.calls.filter(([u]) => String(u).startsWith(BFF));
const lvsCalls = () => mockFetch.mock.calls.filter(([u]) => String(u).startsWith('https://video.test'));
const lvsBody = () => JSON.parse(lvsCalls()[0][1].body as string);

const savedUrl = process.env.LOBBY_AUTHORITY_URL;
beforeEach(() => {
  process.env.VIDEO_SERVICE_TOKEN = 'svc-test';
  process.env.LOBBY_AUTHORITY_URL = `${BFF}/lobby-access`;
  for (const m of [mockCreateSession, mockFindActiveByLobbyName, mockGetSessionsByDocument, mockFindByChannelArn, mockGetProfile, mockStartLiveCaptions, mockStopLiveCaptions, mockFetch, mockSetRecordingDecision]) m.mockReset();
  mockSetRecordingDecision.mockImplementation(async (_l: string, _s: string, recording: unknown) => ({ recording }));
  mockCreateSession.mockResolvedValue(undefined);
  mockFindActiveByLobbyName.mockResolvedValue(null);
  mockGetSessionsByDocument.mockResolvedValue([]);
  mockGetProfile.mockResolvedValue(null);
  __resetSfuBreakerForTests();
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => jest.restoreAllMocks());
afterAll(() => { if (savedUrl === undefined) delete process.env.LOBBY_AUTHORITY_URL; else process.env.LOBBY_AUTHORITY_URL = savedUrl; });

describe('an interview\'s call: the decision waits for the BFF', () => {
  it('records, with the transcript, when the BFF says both are consented', async () => {
    world(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true });
    expect(res.statusCode).toBe(201);
    expect(res.body.recording).toEqual({ enabled: true, transcribe: true, reason: 'interview-consented' });
    expect(lvsBody().recordingConfiguration).toEqual({ enabled: true, destination: 'local', recordingProfile: 'hangout', transcribe: true });
    expect(mockCreateSession.mock.calls[0][0]).toMatchObject({ startedBy: 'lead-1', recording: { enabled: true, transcribe: true, reason: 'interview-consented' } });
    const [url, init] = bffCalls()[0];
    expect(url).toBe(DECISION_URL);
    expect(init.headers.authorization).toBe('Bearer caller-token');
    expect(JSON.parse(init.body)).toEqual({ lobbyName: LOBBY });
  });

  it('records without the transcript when only the recording is consented', async () => {
    world(async () => json(200, { record: true, transcribe: false, reason: 'interview-consented' }));
    await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true });
    expect(lvsBody().recordingConfiguration).toEqual({ enabled: true, destination: 'local', recordingProfile: 'dm', transcribe: false });
  });

  it('does not record on a no, and the BFF\'s reason is stamped', async () => {
    world(async () => json(200, { record: false, transcribe: false, reason: 'interview-recording-declined' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true });
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined' });
    expect(lvsBody().recordingConfiguration).toEqual({ enabled: false, destination: 'local', recordingProfile: 'none', transcribe: false });
  });

  it.each([
    ['403', async () => json(403, { record: false, transcribe: false }), 'interview-refused', {}],
    ['500', async () => json(500, { record: true, transcribe: true }), 'interview-authority-unavailable', { pending: true }],
    ['timeout', async () => { const e = new Error('aborted'); e.name = 'TimeoutError'; throw e; }, 'interview-authority-unavailable', { pending: true }],
  ])('fails closed on a %s from the BFF; the call still opens, unrecorded', async (_label, answer, reason, pending) => {
    world(answer as () => Promise<FetchResponse>);
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true });
    expect(res.statusCode).toBe(201);
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason, ...pending });
    expect(lvsBody().recordingConfiguration.enabled).toBe(false);
  });

  it('fails closed when the lobby authority is not configured, without asking anyone', async () => {
    delete process.env.LOBBY_AUTHORITY_URL;
    world(null);
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true });
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-authority-unavailable', pending: true });
    expect(bffCalls()).toHaveLength(0);
    expect(lvsBody().recordingConfiguration.enabled).toBe(false);
  });

  it('ignores a client that asks for recording, or for another profile', async () => {
    world(async () => json(200, { record: false, transcribe: false, reason: 'interview-consent-missing' }));
    const res = await call('POST', '/api/video/sessions', {
      lobbyName: LOBBY, findOrCreate: true,
      recordingConfiguration: { enabled: true, recordingProfile: 'broadcast', transcribe: true, reason: 'room-setting-on' },
    });
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-consent-missing', pending: true });
    // Armed but off: the BFF's later yes switches it on mid-call; nothing records before.
    expect(lvsBody().recordingConfiguration).toEqual({ enabled: false, destination: 'local', recordingProfile: 'dm', transcribe: false });
    expect(mockCreateSession.mock.calls[0][0].recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-consent-missing', canStartLater: true });
  });

  it('ignores a client that asks for no transcript as well: the BFF\'s yes is the profile', async () => {
    world(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }));
    await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true, recordingConfiguration: { enabled: false, recordingProfile: 'not-a-profile' } });
    expect(lvsBody().recordingConfiguration).toEqual({ enabled: true, destination: 'local', recordingProfile: 'hangout', transcribe: true });
  });

  it('a call made before this release (no canStartLater stamp) keeps its no: LVS was not armed for it', async () => {
    mockFindActiveByLobbyName.mockResolvedValue({ documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv', status: 'active', startedBy: 'lead-1',
      recording: { enabled: false, transcribe: false, reason: 'interview-consent-missing' } });
    world(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }), () => lvsCreated('arn:iv', true));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, { sub: 'panel-2' });
    expect(res.statusCode).toBe(200);
    expect(res.body).toMatchObject({ sessionId: 's-1', reused: true, recording: { enabled: false, reason: 'interview-consent-missing' } });
    expect(mockCreateSession).not.toHaveBeenCalled();
  });
});

describe('a call started before the candidate answered is re-decided when someone joins', () => {
  const waiting = { documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv', status: 'active', startedBy: 'lead-1',
    recording: { enabled: false, transcribe: false, reason: 'interview-consent-missing', canStartLater: true } };
  const switches = () => mockFetch.mock.calls.filter(([u]) => String(u) === 'https://video.test/api/channels/arn%3Aiv/recording-config');
  /** BFF answers `decision`; LVS reuses the call and answers the switch with `switchStatus`. */
  function joined(decision: () => Promise<FetchResponse>, switchStatus = 200) {
    mockFindActiveByLobbyName.mockResolvedValue({ ...waiting, recording: { ...waiting.recording } });
    mockFetch.mockImplementation(async (url: string) => {
      if (String(url).startsWith(BFF)) return decision();
      if (String(url).endsWith('/recording-config')) return json(switchStatus, {});
      return lvsCreated('arn:iv', true);
    });
  }

  it('the candidate joining after answering yes switches recording on, asked with the candidate\'s own bearer', async () => {
    joined(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, documentId: LOBBY, findOrCreate: true }, guest);
    expect(res.statusCode).toBe(200);
    expect(bffCalls()).toHaveLength(1);
    expect(bffCalls()[0][0]).toBe(DECISION_URL);
    expect((bffCalls()[0][1] as RequestInit).headers).toMatchObject({ authorization: 'Bearer caller-token' });
    expect(switches()).toHaveLength(1);
    expect(JSON.parse(switches()[0][1].body as string)).toEqual({ enabled: true });
    // LVS cannot change a running call's profile: no transcript, so no captions.
    const started = { enabled: true, transcribe: false, reason: 'interview-consented', canStartLater: true };
    expect(mockSetRecordingDecision).toHaveBeenCalledWith(LOBBY, 's-1', started);
    expect(res.body.recording).toEqual({ enabled: true, transcribe: false, reason: 'interview-consented' });
    expect(mockCreateSession).not.toHaveBeenCalled();
  });

  it('a panel member joining after the candidate said yes switches it on too', async () => {
    joined(async () => json(200, { record: true, transcribe: false, reason: 'interview-consented' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, { sub: 'panel-2' });
    expect(switches()).toHaveLength(1);
    expect(res.body.recording).toMatchObject({ enabled: true, reason: 'interview-consented' });
  });

  it('still unanswered: nothing switches, and the answer stays pending', async () => {
    joined(async () => json(200, { record: false, transcribe: false, reason: 'interview-consent-missing' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(switches()).toHaveLength(0);
    expect(mockSetRecordingDecision).not.toHaveBeenCalled();
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-consent-missing', pending: true });
  });

  it('a decline is final for the call: nothing switches, the reason is stamped, and it is no longer pending', async () => {
    joined(async () => json(200, { record: false, transcribe: false, reason: 'interview-recording-declined' }));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(switches()).toHaveLength(0);
    expect(mockSetRecordingDecision).toHaveBeenCalledWith(LOBBY, 's-1', { enabled: false, transcribe: false, reason: 'interview-recording-declined' });
    expect(res.body.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined' });
  });

  it.each([
    ['refuses the bearer (403)', async () => json(403, {})],
    ['is unreachable (500)', async () => json(500, { record: true })],
  ])('the BFF %s: nothing changes', async (_label, answer) => {
    joined(answer);
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(switches()).toHaveLength(0);
    expect(mockSetRecordingDecision).not.toHaveBeenCalled();
    expect(res.body.recording).toMatchObject({ enabled: false, reason: 'interview-consent-missing', pending: true });
  });

  it('LVS refuses the switch: the row is not marked recording, and the next joiner tries again', async () => {
    joined(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }), 403);
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(switches()).toHaveLength(1);
    expect(mockSetRecordingDecision).not.toHaveBeenCalled();
    expect(res.body.recording).toMatchObject({ enabled: false, pending: true });
  });
});

describe('LVS reused a call that has no session row (O-087)', () => {
  // LVS keeps the configuration the call was made with; it reports no
  // configuration on a reuse, so this service cannot know it. A fresh BFF
  // answer stamped on the new row would claim a decision LVS is not running
  // (and turn captions on for a call that never decided the transcript).
  it.each([
    ['the BFF now says yes', () => json(200, { record: true, transcribe: true, reason: 'interview-consented' })],
    ['the BFF now says no', () => json(200, { record: false, transcribe: false, reason: 'interview-recording-declined' })],
    ['the BFF refuses the asker', () => json(403, { record: false, transcribe: false })],
  ])('writes no fresh decision when %s: the row says the decision is unknown here, captions stay off', async (_label, answer) => {
    mockFindActiveByLobbyName.mockResolvedValue(null);
    world(async () => answer(), () => lvsCreated('arn:running', true));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, { sub: 'panel-2', orgId: 'interviews' });
    expect(res.statusCode).toBe(200);
    const unknown = { enabled: false, transcribe: false, reason: 'interview-decision-unknown' };
    expect(res.body.recording).toEqual(unknown);
    expect(mockCreateSession).toHaveBeenCalledTimes(1);
    expect(mockCreateSession.mock.calls[0][0]).toMatchObject({ channelArn: 'arn:running', recording: unknown });
  });

  it('a fresh call (LVS made it now) still takes the BFF\'s decision', async () => {
    mockFindActiveByLobbyName.mockResolvedValue(null);
    world(async () => json(200, { record: true, transcribe: true, reason: 'interview-consented' }), () => lvsCreated('arn:new', false));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, { sub: 'lead-1', orgId: 'interviews' });
    expect(res.body.recording).toEqual({ enabled: true, transcribe: true, reason: 'interview-consented' });
  });
});

describe('a guest starts nothing', () => {
  it('cannot make the call: no live session means not found, and nothing is asked or written', async () => {
    world(null);
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(res.statusCode).toBe(404);
    expect(mockFetch).not.toHaveBeenCalled();
    expect(mockCreateSession).not.toHaveBeenCalled();
  });

  it('finds the panel\'s call: findOrCreate is forced, the BFF is not asked, the row still names the lead', async () => {
    const row = { documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv', status: 'active', startedBy: 'lead-1',
      recording: { enabled: true, transcribe: true, reason: 'interview-consented' } };
    mockFindActiveByLobbyName.mockResolvedValue(row);
    world(null, () => lvsCreated('arn:iv', true));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: false, recordingConfiguration: { enabled: true } }, guest);
    expect(res.statusCode).toBe(200);
    expect(res.body).toMatchObject({ sessionId: 's-1', reused: true, recording: row.recording });
    expect(lvsBody()).toMatchObject({ findOrCreate: true, recordingConfiguration: { enabled: false, recordingProfile: 'none' } });
    expect(bffCalls()).toHaveLength(0);
    expect(mockCreateSession).not.toHaveBeenCalled();
  });

  it('writes no row naming itself when LVS reports a fresh call behind a stale row', async () => {
    mockFindActiveByLobbyName.mockResolvedValueOnce({ documentId: LOBBY, sessionId: 's-old', channelArn: 'arn:old', status: 'active', startedBy: 'lead-1' })
      .mockResolvedValue({ documentId: LOBBY, sessionId: 's-old', channelArn: 'arn:old', status: 'active', startedBy: 'lead-1' });
    world(null, () => lvsCreated('arn:new', false));
    const res = await call('POST', '/api/video/sessions', { lobbyName: LOBBY, findOrCreate: true }, guest);
    expect(res.statusCode).toBe(404);
    expect(mockCreateSession).not.toHaveBeenCalled();
  });
});

describe('captions follow the transcript answer', () => {
  const ivSession = (transcribe?: boolean) => [{ documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv',
    recording: { enabled: true, reason: 'interview-consented', ...(transcribe === undefined ? {} : { transcribe }) } }];

  it('refuses to turn captions on when the transcript was not consented (or never decided)', async () => {
    for (const t of [false, undefined]) {
      mockFindByChannelArn.mockResolvedValue(ivSession(t));
      const res = await call('POST', '/api/video/captions', { channelArn: 'arn:iv', enabled: true });
      expect(res.statusCode).toBe(403);
    }
    expect(mockStartLiveCaptions).not.toHaveBeenCalled();
  });

  it('turns them on when it was, and off always', async () => {
    mockFindByChannelArn.mockResolvedValue(ivSession(true));
    mockStartLiveCaptions.mockResolvedValue({ runId: 'r1', pipelineId: 'live-captions', reused: false });
    expect((await call('POST', '/api/video/captions', { channelArn: 'arn:iv', enabled: true })).statusCode).toBe(200);
    mockFindByChannelArn.mockResolvedValue(ivSession(false));
    mockStopLiveCaptions.mockResolvedValue({ runId: 'r1', stopped: true });
    expect((await call('POST', '/api/video/captions', { channelArn: 'arn:iv', enabled: false })).statusCode).toBe(200);
  });

  it('leaves other families\' captions alone', async () => {
    mockFindByChannelArn.mockResolvedValue([{ documentId: 'room:standup', sessionId: 's', channelArn: 'arn:r' }]);
    mockStartLiveCaptions.mockResolvedValue({ runId: 'r2', pipelineId: 'live-captions', reused: false });
    expect((await call('POST', '/api/video/captions', { channelArn: 'arn:r', enabled: true })).statusCode).toBe(200);
  });
});

describe('every other family is decided as before, and never asks the BFF', () => {
  it('a DM records only with both opted in', async () => {
    mockGetProfile.mockImplementation(async (id: string) => ({ userId: id, recordCalls: true }));
    world(null);
    const res = await call('POST', '/api/video/sessions', { lobbyName: 'dm:alice:bob', findOrCreate: true }, { sub: 'alice' });
    expect(res.body.recording).toEqual({ enabled: true, reason: 'dm-both-opted-in' });
    expect(lvsBody().recordingConfiguration).toMatchObject({ enabled: true, startWhenParticipants: 2 });
    expect(bffCalls()).toHaveLength(0);
  });

  it('a room takes its setting', async () => {
    world(null);
    const res = await call('POST', '/api/video/sessions', { lobbyName: 'room:standup', findOrCreate: true, recordingConfiguration: { enabled: false } }, { sub: 'alice' });
    expect(res.body.recording).toEqual({ enabled: false, reason: 'room-setting-off' });
    expect(bffCalls()).toHaveLength(0);
  });

  it('an orgiq: lobby keeps the default, and the client\'s profile', async () => {
    world(null);
    const res = await call('POST', '/api/video/sessions', { lobbyName: 'orgiq:initiative:p1', findOrCreate: true, recordingConfiguration: { enabled: true, recordingProfile: 'broadcast' } }, { sub: 'alice' });
    expect(res.body.recording).toEqual({ enabled: true, reason: 'default-on' });
    expect(lvsBody().recordingConfiguration).toMatchObject({ enabled: true, recordingProfile: 'broadcast' });
    expect(bffCalls()).toHaveLength(0);
  });
});
