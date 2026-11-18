// Contract test (O-086): the OrgIQ BFF's answers to platform-api's two
// interview recording asks, exactly as the BFF sends them, through
// platform-api's own parsers; and the BFF's retention erase as platform-api
// receives it.
//
// The BFF's side lives in the agent-portal repository:
//   middleware/src/lib/interviews/recording-rules.ts   D2 `recordingDecision`, D3 `recordingAccessAllowed`
//   middleware/src/routes/realtime-lobby-access.ts     the routes, and their 400/401/503 bodies
//   middleware/src/lib/interviews/retention/erasers.ts the D5 erase call
// The bodies below are copied from there; when one changes, this file is the
// one to change with it.
jest.mock('../../repositories', () => ({ callRecordingRepo: {} }));
jest.mock('../../lib/aws-clients', () => ({ docClient: {} }));

import express from 'express';
import { SERVICE_AUTH_HEADER, signEnvelope } from '@connorhoehn/service-runtime';
import {
  askInterviewRecordingAccess,
  askInterviewRecordingDecision,
  interviewRecordingConfiguration,
  isInterviewRecordingReason,
} from '../interviewRecording';
import { createInternalRecordingsRouter, type RecordingEraseStore } from '../../routes/internal-recordings';

const LOBBY = 'interviews:interview:iv-1';
const DECISION = 'https://bff.test/api/realtime/recording-decision';
const ACCESS = 'https://bff.test/api/realtime/recording-access';

/** One BFF reply, recording what platform-api sent. */
function bff(status: number, body: unknown) {
  const sent: Array<{ url: string; init: RequestInit }> = [];
  const f = jest.fn(async (url: string, init: RequestInit) => {
    sent.push({ url, init });
    return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', 'cache-control': 'no-store' } });
  }) as unknown as typeof fetch;
  return { f, sent };
}

// ── D2: POST …/recording-decision ────────────────────────────────────────────

// Every 200 the BFF's `recordingDecision` can produce (interviewRunsWith:
// recording and transcript are separate answers), and what platform-api makes
// of it: the decision stamped on the session row, and LVS's configuration.
const D2_OK: Array<[string, Record<string, unknown>, { enabled: boolean; transcribe: boolean; reason: string }, string]> = [
  ['recording and transcript consented', { record: true, transcribe: true, reason: 'interview-consented' }, { enabled: true, transcribe: true, reason: 'interview-consented' }, 'hangout'],
  ['recording consented, transcript declined', { record: true, transcribe: false, reason: 'interview-consented' }, { enabled: true, transcribe: false, reason: 'interview-consented' }, 'dm'],
  ['recording declined, transcript consented', { record: false, transcribe: true, reason: 'interview-recording-declined' }, { enabled: false, transcribe: true, reason: 'interview-recording-declined' }, 'none'],
  ['both declined', { record: false, transcribe: false, reason: 'interview-recording-declined' }, { enabled: false, transcribe: false, reason: 'interview-recording-declined' }, 'none'],
  ['no usable answers', { record: false, transcribe: false, reason: 'interview-consent-missing' }, { enabled: false, transcribe: false, reason: 'interview-consent-missing' }, 'dm'], // armed but off: a later yes may switch it on mid-call
  ['interview not in a call state', { record: false, transcribe: false, reason: 'interview-not-open' }, { enabled: false, transcribe: false, reason: 'interview-not-open' }, 'none'],
];

// Every non-200 the BFF's routes send, with its body.
const D2_REFUSED: Array<[number, Record<string, unknown>, string]> = [
  [403, { record: false, transcribe: false }, 'interview-refused'], // RECORDING_REFUSED: no seat, another lobby, tenant off, store failure
  [401, { error: 'realtime token required' }, 'interview-authority-unavailable'],
  [401, { error: 'invalid or expired realtime token' }, 'interview-authority-unavailable'],
  [400, { error: 'lobbyName is required' }, 'interview-authority-unavailable'],
  [503, { error: 'realtime token verification unavailable' }, 'interview-authority-unavailable'],
];

describe('D2 recording-decision: the BFF\'s answers as platform-api reads them', () => {
  it.each(D2_OK)('200 %s', async (_label, body, decision, profile) => {
    const { f, sent } = bff(200, body);
    const parsed = await askInterviewRecordingDecision('staff-token', LOBBY, { url: DECISION, fetchImpl: f });
    expect(parsed).toEqual(decision);
    expect(interviewRecordingConfiguration(parsed)).toMatchObject({ enabled: decision.enabled, recordingProfile: profile, transcribe: profile === 'hangout' });
    // What the BFF reads: the bearer, and `lobbyName` in a JSON body (nothing else is required).
    expect(sent).toHaveLength(1);
    expect(sent[0].url).toBe(DECISION);
    expect(sent[0].init.method).toBe('POST');
    expect((sent[0].init.headers as Record<string, string>).authorization).toBe('Bearer staff-token');
    expect(JSON.parse(sent[0].init.body as string)).toEqual({ lobbyName: LOBBY });
  });

  it.each(D2_REFUSED)('%s %j records nothing', async (status, body, reason) => {
    const { f } = bff(status, body);
    await expect(askInterviewRecordingDecision('t', LOBBY, { url: DECISION, fetchImpl: f })).resolves.toEqual({ enabled: false, transcribe: false, reason });
  });

  it('every reason the BFF sends is in platform-api\'s closed vocabulary, and kept as sent', () => {
    for (const [, body, decision] of D2_OK) {
      expect(isInterviewRecordingReason(body.reason)).toBe(true);
      expect(decision.reason).toBe(body.reason);
    }
  });
});

// ── D3: POST …/recording-access ──────────────────────────────────────────────

describe('D3 recording-access: the BFF\'s answers as platform-api reads them', () => {
  it('200 { allowed: true } (the panel side) is the only yes, asked with the bearer and the lobby', async () => {
    const { f, sent } = bff(200, { allowed: true });
    await expect(askInterviewRecordingAccess('panel-token', LOBBY, { url: ACCESS, fetchImpl: f })).resolves.toBe(true);
    expect((sent[0].init.headers as Record<string, string>).authorization).toBe('Bearer panel-token');
    expect(JSON.parse(sent[0].init.body as string)).toEqual({ lobbyName: LOBBY });
  });

  it.each([
    [403, { allowed: false }], // a guest (always), the admin, another round's interviewer, another opening's hiring manager, tenant off
    [401, { error: 'realtime token required' }],
    [401, { error: 'invalid or expired realtime token' }],
    [400, { error: 'lobbyName is required' }],
    [503, { error: 'realtime token verification unavailable' }],
  ])('%s %j is no', async (status, body) => {
    const { f } = bff(status, body);
    await expect(askInterviewRecordingAccess('t', LOBBY, { url: ACCESS, fetchImpl: f })).resolves.toBe(false);
  });
});

// ── D5: POST /internal/recordings/erase (the BFF's retention eraser) ─────────

describe('D5 erase: the BFF\'s signed request as platform-api receives it', () => {
  const SECRET = 'contract-test-secret';
  const saved = { secret: process.env.SERVICE_AUTH_SECRET, ids: process.env.RECORDING_ERASE_SERVICE_IDS };
  beforeAll(() => { process.env.SERVICE_AUTH_SECRET = SECRET; delete process.env.RECORDING_ERASE_SERVICE_IDS; });
  afterAll(() => {
    if (saved.secret === undefined) delete process.env.SERVICE_AUTH_SECRET; else process.env.SERVICE_AUTH_SECRET = saved.secret;
    if (saved.ids !== undefined) process.env.RECORDING_ERASE_SERVICE_IDS = saved.ids;
  });

  const store = (): RecordingEraseStore => ({
    listByLobby: async (lobby) => (lobby === LOBBY ? [{ callId: 'c1', recordingId: 'r1' }] : []),
    deleteShareLinks: async () => 0,
    deleteRecording: async () => undefined,
  });

  async function erase(serviceId: string): Promise<{ status: number; json: Record<string, unknown> }> {
    const app = express();
    app.use(express.json());
    app.use('/internal/recordings', createInternalRecordingsRouter(store()));
    const server = app.listen(0, '127.0.0.1');
    try {
      await new Promise<void>((r) => server.once('listening', () => r()));
      const port = (server.address() as { port: number }).port;
      // The BFF's request: body `{ lobbyName: interviews:interview:<id> }`, the
      // body-only envelope in SERVICE_AUTH_HEADER with SERVICE_AUTH_SECRET.
      const body = { lobbyName: LOBBY };
      const res = await fetch(`http://127.0.0.1:${port}/internal/recordings/erase`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', [SERVICE_AUTH_HEADER]: signEnvelope(body, { secret: SECRET, serviceId }) },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10_000),
      });
      return { status: res.status, json: await res.json() as Record<string, unknown> };
    } finally {
      server.close();
    }
  }

  it('signed as aws-agentcore it is accepted and answers { erased: <number> }, which the BFF counts', async () => {
    const res = await erase('aws-agentcore');
    expect(res).toEqual({ status: 200, json: { erased: 1 } });
    expect(typeof res.json.erased === 'number' && res.json.erased >= 0).toBe(true);
  });

  it('signed as the gateway (realtime-examples) it is refused: the gateway must never erase', async () => {
    // The BFF's eraser currently signs as WORK_GRAPH_GATEWAY_SERVICE_ID, else
    // `realtime-examples` (erasers.ts); unless it is set to aws-agentcore or
    // RECORDING_ERASE_SERVICE_IDS here names it, every erase is refused.
    expect((await erase('realtime-examples')).status).toBe(401);
  });
});
