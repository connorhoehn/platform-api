// Interviews tenant row I2.6, the read side: an interview's recording is
// listed, played, tokenised, captioned or transcribed only when the BFF answers
// POST …/recording-access { allowed: true } for that caller, asked every time
// (contract D3). Being a participant of the call is not enough; a guest never
// is; share links are refused both ways; other families are unchanged.
import express, { type NextFunction, type Request, type Response } from 'express';
import type { Server } from 'node:http';

const mockFindByRecordingId = jest.fn();
const mockHasParticipantRow = jest.fn();
const mockListByLobbyName = jest.fn();
const mockListByUser = jest.fn();
const mockGetRecording = jest.fn();
const mockDeleteRecording = jest.fn();
const mockUpdateExpiry = jest.fn();
const mockDocClientSend = jest.fn();
const mockStartRecordingTranscription = jest.fn();

// The test's caller: x-test-user picks it; `guest` is an interview guest that
// somehow got past the auth layer (round 3 refuses it there first).
jest.mock('../../middleware/auth', () => ({
  requireAuth: (req: Request, _res: Response, next: NextFunction) => {
    const who = String(req.headers['x-test-user'] ?? 'lead-1');
    req.user = who === 'guest'
      ? { sub: 'guest:inv-1', role: 'interview-guest', guest: { interviewId: 'iv-1' } } as unknown as Request['user']
      : { sub: who };
    next();
  },
}));
jest.mock('../../repositories', () => {
  const { describeMedia } = jest.requireActual('../../repositories/CallRecordingRepository');
  return {
    describeMedia,
    callRecordingRepo: {
      async resolveForUser(userId: string, recordingId: string) {
        const detail = await mockFindByRecordingId(recordingId);
        if (!detail) return null;
        return { detail, isParticipant: await mockHasParticipantRow(userId, detail.startedAt, recordingId) };
      },
      listByLobbyName: (...a: unknown[]) => mockListByLobbyName(...a),
      listByUser: (...a: unknown[]) => mockListByUser(...a),
      getRecording: (...a: unknown[]) => mockGetRecording(...a),
      deleteRecording: (...a: unknown[]) => mockDeleteRecording(...a),
      updateExpiry: (...a: unknown[]) => mockUpdateExpiry(...a),
      updateComposeState: async () => undefined,
    },
    videoSessionRepo: { getSessionsByDocument: async () => [] },
    callReactionRepo: { listByCall: async () => [] }, hangoutRoomRepo: { getRoomBySlug: async () => null }, hangoutRoomMemberRepo: { listMembers: async () => [] },
  };
});
jest.mock('../../recordings/recordingPipelines', () => ({
  ...jest.requireActual('../../recordings/recordingPipelines'),
  startRecordingTranscription: (...a: unknown[]) => mockStartRecordingTranscription(...a),
}));
jest.mock('../../lib/aws-clients', () => ({ docClient: { send: (...a: unknown[]) => mockDocClientSend(...a) } }));
jest.mock('../../lib/ddb-table-name', () => ({ tableName: (n: string) => `test-${n}` }));
jest.mock('../../lib/video-auth', () => ({ VIDEO_API_URL: 'https://video.test', VIDEO_PUBLIC_URL: 'https://public.video.test' }));
jest.mock('../../lib/sfu-breaker', () => ({
  callSfu: async () => ({ ok: false, status: 503, json: async () => ({}), text: async () => '' }),
  mapSfuError: (e: unknown) => e,
}));
jest.mock('../../lib/lvsPlaybackToken', () => ({
  ...jest.requireActual('../../lib/lvsPlaybackToken'),
  mintLvsPlaybackToken: async () => ({ token: 'tok', expiresAt: '2099-01-01T00:00:00Z' }),
  mintRecordingTokens: async () => new Map(),
}));

import { recordingsRouter } from '../recordings';
import { errorHandler } from '../../middleware/error-handler';

const LOBBY = 'interviews:interview:iv-1';
const rec = (over: Record<string, unknown> = {}) => ({
  callId: 'call-1', recordingId: 'rec-1', lobbyName: LOBBY, channelArn: 'arn:iv', startedAt: '2026-11-16T10:00:00Z', startedBy: 'lead-1',
  composeStatus: 'ok', playbackFilename: 'composed.mp4', transcriptStatus: 'ready', transcriptKey: 'inline', transcriptJson: '{"segments":[]}', ...over,
});

// The stub BFF: /recording-access answers per bearer.
const verdict = new Map<string, number>();
const asked: Array<{ bearer: string; lobbyName: string }> = [];
const bff = express().use(express.json()).post('/api/realtime/recording-access', (req, res) => {
  const bearer = String(req.headers.authorization ?? '').slice(7);
  asked.push({ bearer, lobbyName: req.body.lobbyName });
  const status = verdict.get(bearer) ?? 403;
  res.status(status).json(status === 200 ? { allowed: true } : { allowed: false });
});

const servers: Server[] = [];
let base = '';
const listen = (a: express.Express) => new Promise<string>((resolve) => {
  const s = a.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${(s.address() as { port: number }).port}`)); servers.push(s);
});
const savedUrl = process.env.LOBBY_AUTHORITY_URL;
beforeAll(async () => {
  const bffBase = await listen(bff);
  process.env.LOBBY_AUTHORITY_URL = `${bffBase}/api/realtime/lobby-access`;
  base = await listen(express().use(express.json()).use('/api', recordingsRouter).use(errorHandler));
});
afterAll(async () => {
  if (savedUrl === undefined) delete process.env.LOBBY_AUTHORITY_URL; else process.env.LOBBY_AUTHORITY_URL = savedUrl;
  for (const s of servers) { s.closeAllConnections(); await new Promise<void>((r) => s.close(() => r())); }
});
beforeEach(() => {
  verdict.clear(); asked.length = 0;
  for (const m of [mockFindByRecordingId, mockHasParticipantRow, mockListByLobbyName, mockListByUser, mockGetRecording, mockDeleteRecording, mockUpdateExpiry, mockDocClientSend, mockStartRecordingTranscription]) m.mockReset();
  mockFindByRecordingId.mockResolvedValue(rec());
  mockHasParticipantRow.mockResolvedValue(true);
  mockListByLobbyName.mockResolvedValue({ items: [rec()] });
  mockDeleteRecording.mockResolvedValue(undefined);
  mockDocClientSend.mockResolvedValue({});
});

async function req(method: string, path: string, opts: { user?: string; bearer?: string; body?: unknown } = {}) {
  const headers: Record<string, string> = { 'content-type': 'application/json', 'x-test-user': opts.user ?? 'lead-1' };
  if (opts.bearer !== '') headers.authorization = `Bearer ${opts.bearer ?? 'panel-token'}`;
  const res = await fetch(`${base}${path}`, { method, headers, ...(opts.body !== undefined ? { body: JSON.stringify(opts.body) } : {}) });
  const text = await res.text();
  let body: any = null;
  try { body = text ? JSON.parse(text) : null; } catch { body = text; }
  return { status: res.status, body };
}

const READS: Array<[string, string]> = [
  ['GET', '/api/recordings/rec-1'],
  ['POST', '/api/recordings/rec-1/playback-token'],
  ['GET', '/api/recordings/rec-1/transcript'],
  ['GET', '/api/recordings/rec-1/summary'],
  ['GET', '/api/recordings/rec-1/card'],
];

describe('the panel side reads an interview\'s recording on the BFF\'s yes', () => {
  it.each(READS)('%s %s answers for the panel, and asks with the caller\'s bearer and the stored lobby', async (method, path) => {
    verdict.set('panel-token', 200);
    const res = await req(method, path);
    expect(res.status).toBeLessThan(400);
    expect(asked).toEqual(expect.arrayContaining([{ bearer: 'panel-token', lobbyName: LOBBY }]));
  });

  it('asks every time: a yes that turns into a no stops playback at once', async () => {
    verdict.set('panel-token', 200);
    expect((await req('POST', '/api/recordings/rec-1/playback-token')).status).toBe(200);
    verdict.set('panel-token', 403);
    expect((await req('POST', '/api/recordings/rec-1/playback-token')).status).toBe(404);
    expect(asked.length).toBe(2);
  });

  it('a hiring manager who was not in the call may read it on the BFF\'s yes', async () => {
    mockHasParticipantRow.mockResolvedValue(false);
    verdict.set('hm-token', 200);
    expect((await req('GET', '/api/recordings/rec-1', { user: 'hm-1', bearer: 'hm-token' })).status).toBe(200);
  });

  it('lists an interview lobby\'s recordings for the panel only', async () => {
    verdict.set('panel-token', 200);
    const yes = await req('GET', `/api/recordings?lobbyName=${encodeURIComponent(LOBBY)}`);
    expect(yes.status).toBe(200);
    expect(yes.body.items).toHaveLength(1);
    const no = await req('GET', `/api/recordings?lobbyName=${encodeURIComponent(LOBBY)}`, { user: 'p-2', bearer: 'participant-token' });
    expect(no.status).toBe(404);
  });

  it('drops an interview\'s recording from "my recordings" unless the BFF says yes', async () => {
    mockListByUser.mockResolvedValue({ items: [rec(), rec({ recordingId: 'rec-dm', lobbyName: 'dm:a:b', callId: 'c-dm' })] });
    const res = await req('GET', '/api/recordings', { user: 'p-2', bearer: 'participant-token' });
    expect(res.status).toBe(200);
    expect(res.body.items.map((r: { recordingId: string }) => r.recordingId)).toEqual(['rec-dm']);
  });
});

describe('everyone else is refused', () => {
  it.each(READS)('a participant the BFF refuses (staff token) gets not-found on %s %s', async (method, path) => {
    verdict.set('participant-token', 403);
    expect((await req(method, path, { user: 'p-2', bearer: 'participant-token' })).status).toBe(404);
  });

  it.each(READS)('a guest gets not-found on %s %s even if the BFF were to say yes, and the BFF is not asked', async (method, path) => {
    verdict.set('guest-token', 200);
    expect((await req(method, path, { user: 'guest', bearer: 'guest-token' })).status).toBe(404);
    expect(asked).toHaveLength(0);
  });

  it('a guest cannot list the interview\'s recordings', async () => {
    verdict.set('guest-token', 200);
    expect((await req('GET', `/api/recordings?lobbyName=${encodeURIComponent(LOBBY)}`, { user: 'guest', bearer: 'guest-token' })).status).toBe(404);
    mockListByUser.mockResolvedValue({ items: [rec()] });
    expect((await req('GET', '/api/recordings', { user: 'guest', bearer: 'guest-token' })).body.items).toEqual([]);
  });

  it.each([[500], [401]])('a %s from the BFF refuses', async (status) => {
    verdict.set('panel-token', status);
    expect((await req('GET', '/api/recordings/rec-1')).status).toBe(404);
  });

  it('no bearer refuses without asking', async () => {
    expect((await req('GET', '/api/recordings/rec-1', { bearer: '' })).status).toBe(404);
    expect(asked).toHaveLength(0);
  });

  it('an unconfigured lobby authority refuses', async () => {
    const saved = process.env.LOBBY_AUTHORITY_URL;
    delete process.env.LOBBY_AUTHORITY_URL;
    try {
      verdict.set('panel-token', 200);
      expect((await req('GET', '/api/recordings/rec-1')).status).toBe(404);
    } finally { process.env.LOBBY_AUTHORITY_URL = saved; }
  });
});

describe('no share links for an interview', () => {
  it('refuses to mint one, even for the panel', async () => {
    verdict.set('panel-token', 200);
    expect((await req('POST', '/api/recordings/rec-1/share', { body: {} })).status).toBe(403);
    expect(mockDocClientSend).not.toHaveBeenCalled();
  });

  it('an existing link to one does not play', async () => {
    mockDocClientSend.mockResolvedValue({ Item: { shareToken: 'old', recordingId: 'rec-1', callId: 'call-1', channelArn: 'arn:iv', expiresAt: '2099-01-01T00:00:00Z' } });
    mockGetRecording.mockResolvedValue(rec());
    const res = await req('GET', '/api/recordings/share/old/playback', { bearer: '' });
    expect(res.status).toBe(404);
    expect(mockDocClientSend).toHaveBeenCalledTimes(1); // the lookup; no view-count write
  });

  it('a DM\'s link still plays', async () => {
    mockDocClientSend.mockResolvedValue({ Item: { shareToken: 'dm', recordingId: 'rec-dm', callId: 'c-dm', channelArn: 'arn:dm', expiresAt: '2099-01-01T00:00:00Z' } });
    mockGetRecording.mockResolvedValue(rec({ recordingId: 'rec-dm', lobbyName: 'dm:a:b', callId: 'c-dm' }));
    expect((await req('GET', '/api/recordings/share/dm/playback', { bearer: '' })).status).toBe(200);
  });
});

describe('changes to an interview\'s recording', () => {
  it('delete follows the BFF\'s answer and still needs the owner', async () => {
    verdict.set('panel-token', 200);
    expect((await req('DELETE', '/api/recordings/rec-1', { user: 'panel-2' })).status).toBe(403);
    expect((await req('DELETE', '/api/recordings/rec-1')).status).toBe(204);
    verdict.set('panel-token', 403);
    expect((await req('DELETE', '/api/recordings/rec-1')).status).toBe(404);
    expect(mockDeleteRecording).toHaveBeenCalledTimes(1);
  });

  it('nobody moves its expiry or adds a transcript afterwards', async () => {
    verdict.set('panel-token', 200);
    expect((await req('PATCH', '/api/recordings/rec-1/expiry', { body: { expiresAt: null } })).status).toBe(403);
    expect((await req('POST', '/api/recordings/rec-1/transcribe')).status).toBe(403);
    expect(mockUpdateExpiry).not.toHaveBeenCalled();
    expect(mockStartRecordingTranscription).not.toHaveBeenCalled();
  });
});

describe('other families are unchanged and never ask the BFF', () => {
  it.each([['dm:a:b'], ['room:standup'], ['orgiq:initiative:p1']])('a participant reads a %s recording as before', async (lobbyName) => {
    mockFindByRecordingId.mockResolvedValue(rec({ lobbyName }));
    expect((await req('GET', '/api/recordings/rec-1', { user: 'p-2', bearer: 'participant-token' })).status).toBe(200);
    expect(asked).toHaveLength(0);
  });

  it('a non-participant is still refused a DM recording', async () => {
    mockFindByRecordingId.mockResolvedValue(rec({ lobbyName: 'dm:a:b' }));
    mockHasParticipantRow.mockResolvedValue(false);
    expect((await req('GET', '/api/recordings/rec-1', { user: 'x' })).status).toBe(404);
  });

  it('a DM recording can still be shared', async () => {
    mockFindByRecordingId.mockResolvedValue(rec({ lobbyName: 'dm:a:b' }));
    expect((await req('POST', '/api/recordings/rec-1/share', { body: {} })).status).toBe(200);
  });
});
