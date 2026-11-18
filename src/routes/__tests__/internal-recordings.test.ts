/**
 * D5: the BFF erases an interview's recordings (retention, a candidate's
 * deletion request). Service-signed, interviews:interview:<id> only,
 * idempotent; share links go with the recording.
 */
jest.mock('../../repositories', () => ({ callRecordingRepo: {} }));
jest.mock('../../lib/aws-clients', () => ({ docClient: {} }));

import express from 'express';
import { SERVICE_AUTH_HEADER, signEnvelope } from '@connorhoehn/service-runtime';
import { createInternalRecordingsRouter, recordingEraseServices, type InterviewDecisionDeps, type RecordingEraseStore } from '../internal-recordings';
import { MemoryVideoSessionStore } from '../../repositories/MemoryVideoSessionStore';
import type { VideoSessionRecord, VideoSessionRecordingDecision } from '../../repositories/VideoSessionStore';
import type { LvsRecordingSwitch } from '../../recordings/interviewRecordingLive';

const SECRET = 'erase-test-secret';
const LOBBY = 'interviews:interview:iv-1';

/** An in-memory stand-in for the recordings table and the share-link table. */
function memoryStore(): RecordingEraseStore & { recordings: Array<{ callId: string; recordingId: string; lobbyName: string }>; links: Array<{ shareToken: string; recordingId: string }> } {
  const s = {
    recordings: [
      { callId: 'c1', recordingId: 'r1', lobbyName: LOBBY },
      { callId: 'c2', recordingId: 'r2', lobbyName: LOBBY },
      { callId: 'c3', recordingId: 'r3', lobbyName: 'interviews:interview:iv-2' },
      { callId: 'c4', recordingId: 'r4', lobbyName: 'orgiq:initiative:p1' },
    ],
    links: [{ shareToken: 's1', recordingId: 'r1' }, { shareToken: 's2', recordingId: 'r1' }, { shareToken: 's4', recordingId: 'r4' }],
    async listByLobby(lobbyName: string) { return s.recordings.filter((r) => r.lobbyName === lobbyName).map(({ callId, recordingId }) => ({ callId, recordingId })); },
    async deleteShareLinks(recordingId: string) { const before = s.links.length; s.links = s.links.filter((l) => l.recordingId !== recordingId); return before - s.links.length; },
    async deleteRecording(callId: string, recordingId: string) { s.recordings = s.recordings.filter((r) => !(r.callId === callId && r.recordingId === recordingId)); },
  };
  return s;
}

describe('POST /internal/recordings/erase', () => {
  const prev = { secret: process.env.SERVICE_AUTH_SECRET, ids: process.env.RECORDING_ERASE_SERVICE_IDS };
  beforeAll(() => { process.env.SERVICE_AUTH_SECRET = SECRET; delete process.env.RECORDING_ERASE_SERVICE_IDS; });
  afterAll(() => {
    if (prev.secret === undefined) delete process.env.SERVICE_AUTH_SECRET; else process.env.SERVICE_AUTH_SECRET = prev.secret;
    if (prev.ids !== undefined) process.env.RECORDING_ERASE_SERVICE_IDS = prev.ids;
  });

  async function post(store: RecordingEraseStore, body: Record<string, unknown>, sign: 'aws-agentcore' | 'realtime-examples' | 'bad-secret' | 'none' | 'bearer' = 'aws-agentcore') {
    const app = express();
    app.use(express.json());
    app.use('/internal/recordings', createInternalRecordingsRouter(store));
    const server = app.listen(0);
    try {
      const port = (server.address() as { port: number }).port;
      const headers: Record<string, string> = { 'content-type': 'application/json' };
      if (sign === 'aws-agentcore' || sign === 'realtime-examples') headers[SERVICE_AUTH_HEADER] = signEnvelope(body, { secret: SECRET, serviceId: sign });
      if (sign === 'bad-secret') headers[SERVICE_AUTH_HEADER] = signEnvelope(body, { secret: 'not-the-secret', serviceId: 'aws-agentcore' });
      if (sign === 'bearer') headers.authorization = 'Bearer some-realtime-token';
      const res = await fetch(`http://127.0.0.1:${port}/internal/recordings/erase`, { method: 'POST', headers, body: JSON.stringify(body) });
      return { status: res.status, json: await res.json() as Record<string, unknown> };
    } finally {
      server.close();
    }
  }

  it('erases every recording of the interview and every share link of them, and nothing else', async () => {
    const store = memoryStore();
    expect(await post(store, { lobbyName: LOBBY })).toEqual({ status: 200, json: { erased: 2 } });
    expect(store.recordings.map((r) => r.recordingId)).toEqual(['r3', 'r4']);
    expect(store.links.map((l) => l.shareToken)).toEqual(['s4']);
  });

  it('is idempotent: twice answers { erased: 0 } the second time', async () => {
    const store = memoryStore();
    await post(store, { lobbyName: LOBBY });
    expect(await post(store, { lobbyName: LOBBY })).toEqual({ status: 200, json: { erased: 0 } });
  });

  it('refuses an unsigned call, a bearer token, a wrong secret and another service, touching nothing', async () => {
    for (const sign of ['none', 'bearer', 'bad-secret', 'realtime-examples'] as const) {
      const store = memoryStore();
      const res = await post(store, { lobbyName: LOBBY }, sign);
      expect([sign, res.status]).toEqual([sign, 401]);
      expect(store.recordings).toHaveLength(4);
      expect(store.links).toHaveLength(3);
    }
  });

  it('refuses when no service secret is configured', async () => {
    const saved = process.env.SERVICE_AUTH_SECRET;
    delete process.env.SERVICE_AUTH_SECRET;
    try {
      expect((await post(memoryStore(), { lobbyName: LOBBY })).status).toBe(401);
    } finally { process.env.SERVICE_AUTH_SECRET = saved; }
  });

  it('accepts only interviews:interview:<id> lobbies (400 otherwise), touching nothing', async () => {
    for (const lobbyName of ['orgiq:initiative:p1', 'dm:a:b', 'room:standup', 'interviews:opening:o1', 'interviews:interview:', 'interviews:interview:a/b', 7, undefined]) {
      const store = memoryStore();
      const res = await post(store, { lobbyName } as Record<string, unknown>);
      expect([lobbyName, res.status]).toEqual([lobbyName, 400]);
      expect(store.recordings).toHaveLength(4);
    }
  });

  it('answers 500 when the store fails, and a retry finishes the job', async () => {
    const store = memoryStore();
    const real = store.deleteRecording.bind(store);
    let fail = true;
    store.deleteRecording = async (c, r) => { if (r === 'r2' && fail) { fail = false; throw new Error('ddb down'); } return real(c, r); };
    expect((await post(store, { lobbyName: LOBBY })).status).toBe(500);
    expect(await post(store, { lobbyName: LOBBY })).toEqual({ status: 200, json: { erased: 1 } });
    expect(store.recordings.map((r) => r.recordingId)).toEqual(['r3', 'r4']);
  });

  it('signs as the BFF by default; the list can be overridden', () => {
    expect(recordingEraseServices({})).toEqual(['aws-agentcore']);
    expect(recordingEraseServices({ RECORDING_ERASE_SERVICE_IDS: ' a , b ' })).toEqual(['a', 'b']);
  });
});

describe('POST /internal/recordings/interview-decision', () => {
  const prev = process.env.SERVICE_AUTH_SECRET;
  beforeAll(() => { process.env.SERVICE_AUTH_SECRET = SECRET; delete process.env.RECORDING_ERASE_SERVICE_IDS; });
  afterAll(() => { if (prev === undefined) delete process.env.SERVICE_AUTH_SECRET; else process.env.SERVICE_AUTH_SECRET = prev; });

  async function live(recording: VideoSessionRecordingDecision | null, lvsMode: 'ok' | 'stop-hangs' = 'ok') {
    const sessions = new MemoryVideoSessionStore();
    if (recording) {
      await sessions.createSession({ documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv', streamKey: '', status: 'active',
        startedAt: '2026-11-18T00:00:00Z', startedBy: 'lead-1', participants: [], recording } as VideoSessionRecord);
    }
    const lvsState = { recording: false, puts: [] as boolean[] };
    const lvs: LvsRecordingSwitch = {
      async set(_arn, enabled) { lvsState.puts.push(enabled); if (enabled || lvsMode === 'ok') lvsState.recording = enabled; return true; },
      async isRecording() { return lvsState.recording; },
    };
    return { lvsState, sessions, deps: { sessions, lvs, sleep: async () => undefined } };
  }

  async function push(deps: InterviewDecisionDeps, body: Record<string, unknown>, sign: 'aws-agentcore' | 'realtime-examples' | 'none' = 'aws-agentcore', path = 'interview-decision') {
    const app = express();
    app.use(express.json());
    app.use('/internal/recordings', createInternalRecordingsRouter(memoryStore(), deps));
    const server = app.listen(0);
    try {
      const port = (server.address() as { port: number }).port;
      const headers: Record<string, string> = { 'content-type': 'application/json' };
      if (sign !== 'none') headers[SERVICE_AUTH_HEADER] = signEnvelope(body, { secret: SECRET, serviceId: sign });
      const res = await fetch(`http://127.0.0.1:${port}/internal/recordings/${path}`, { method: 'POST', headers, body: JSON.stringify(body) });
      return { status: res.status, json: await res.json() as Record<string, unknown> };
    } finally {
      server.close();
    }
  }

  const waiting: VideoSessionRecordingDecision = { enabled: false, transcribe: false, reason: 'interview-consent-missing', switchable: true, lvsProfile: 'dm', decisionVersion: 0, rev: 1 };
  const yes = { purpose: 'interview-decision', lobbyName: LOBBY, record: true, transcribe: true, reason: 'interview-consented', decisionVersion: 1 };
  const no = { ...yes, record: false, transcribe: false, reason: 'interview-recording-declined', decisionVersion: 2 };

  it('the candidate answered yes from inside the call: recording switches on', async () => {
    const w = await live(waiting);
    const res = await push(w.deps, yes);
    expect(res).toEqual({ status: 200, json: { applied: true, sessionId: 's-1', recording: { enabled: true, transcribe: false, reason: 'interview-consented' } } });
    expect(w.lvsState.recording).toBe(true);
  });

  it('yes then no: the no switches it off, confirmed', async () => {
    const w = await live(waiting);
    await push(w.deps, yes);
    const res = await push(w.deps, no);
    expect(res.status).toBe(200);
    expect(res.json.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined' });
    expect(w.lvsState).toMatchObject({ recording: false, puts: [true, false, false] });
  });

  it('a stop LVS does not finish answers 503, and the BFF\'s retry stops it', async () => {
    const w = await live({ ...waiting, enabled: true, reason: 'interview-consented' }, 'stop-hangs');
    w.lvsState.recording = true;
    expect((await push(w.deps, no)).status).toBe(503);
    const fixed = await live({ ...waiting, enabled: true, reason: 'interview-consented' });
    fixed.lvsState.recording = true;
    expect((await push(fixed.deps, no)).status).toBe(200);
    expect(fixed.lvsState.recording).toBe(false);
  });

  it('a retried or replayed yes arriving after the no (an older decisionVersion) does not restart recording', async () => {
    const w = await live(waiting);
    await push(w.deps, yes);
    await push(w.deps, no);
    const res = await push(w.deps, yes);
    expect(res.status).toBe(200);
    expect(res.json.recording).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined' });
    expect(w.lvsState.recording).toBe(false);
    expect(w.lvsState.puts.filter(Boolean)).toEqual([true]);
  });

  it('no live call: nothing to apply', async () => {
    expect(await push((await live(null)).deps, yes)).toEqual({ status: 200, json: { applied: false } });
  });

  it('refuses an unsigned call, another service, a missing or wrong purpose, a non-interview lobby and a missing answer, switching nothing', async () => {
    const { purpose: _p, ...noPurpose } = yes;
    for (const [body, sign, status] of [
      [yes, 'none', 401], [yes, 'realtime-examples', 401],
      [noPurpose, 'aws-agentcore', 400], [{ ...yes, purpose: 'recording-erase' }, 'aws-agentcore', 400],
      [{ ...yes, lobbyName: 'orgiq:initiative:p1' }, 'aws-agentcore', 400], [{ purpose: 'interview-decision', lobbyName: LOBBY }, 'aws-agentcore', 400],
    ] as const) {
      const w = await live(waiting);
      expect((await push(w.deps, body, sign)).status).toBe(status);
      expect(w.lvsState.puts).toEqual([]);
    }
  });

  it('a signed decision body does not replay against /erase, and an erase body does not replay here', async () => {
    const store = memoryStore();
    const app = express();
    app.use(express.json());
    app.use('/internal/recordings', createInternalRecordingsRouter(store, (await live(waiting)).deps));
    const server = app.listen(0);
    try {
      const port = (server.address() as { port: number }).port;
      const send = (path: string, body: Record<string, unknown>) => fetch(`http://127.0.0.1:${port}/internal/recordings/${path}`, {
        method: 'POST', headers: { 'content-type': 'application/json', [SERVICE_AUTH_HEADER]: signEnvelope(body, { secret: SECRET, serviceId: 'aws-agentcore' }) },
        body: JSON.stringify(body) });
      expect((await send('erase', yes)).status).toBe(400);
      expect(store.recordings.filter((r) => r.lobbyName === LOBBY)).toHaveLength(2);
      expect((await send('interview-decision', { lobbyName: LOBBY })).status).toBe(400);
      // Erase keeps working for the BFF already deployed (no purpose) and with its own purpose.
      expect((await send('erase', { lobbyName: LOBBY })).status).toBe(200);
      expect((await send('erase', { purpose: 'recording-erase', lobbyName: LOBBY })).status).toBe(200);
    } finally {
      server.close();
    }
  });
});
