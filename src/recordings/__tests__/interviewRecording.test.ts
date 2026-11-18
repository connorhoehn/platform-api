// The interview family's recording rules (interviews tenant row I2.6):
// the decision and the read both wait for the OrgIQ BFF and fail closed.
import {
  askInterviewRecordingAccess,
  askInterviewRecordingDecision,
  interviewIdOfLobby,
  interviewRecordingConfiguration,
  isInterviewRecordingLobby,
  isInterviewRecordingReason,
  lobbyAuthoritySiblingUrl,
} from '../interviewRecording';
import { decideRecording, isRecordingReason } from '../recordingDecision';

const LOBBY = 'interviews:interview:iv-1';
const URL_ = 'https://bff.test/api/realtime/recording-decision';

function reply(status: number, body: unknown): typeof fetch {
  return jest.fn(async () => new Response(typeof body === 'string' ? body : JSON.stringify(body), { status })) as unknown as typeof fetch;
}
const throwing = (name: string): typeof fetch => jest.fn(async () => { const e = new Error('aborted'); e.name = name; throw e; }) as unknown as typeof fetch;

describe('which recordings are an interview\'s', () => {
  it('is the whole interviews: prefix, from the stored lobby name', () => {
    expect(isInterviewRecordingLobby(LOBBY)).toBe(true);
    expect(isInterviewRecordingLobby('interviews:anything')).toBe(true);
    for (const other of ['orgiq:initiative:p1', 'dm:a:b', 'room:standup', 'assessment:doc:x', 'xinterviews:interview:1', '', undefined, null, 7]) {
      expect(isInterviewRecordingLobby(other)).toBe(false);
    }
  });

  it('names the interview only for a well-formed lobby', () => {
    expect(interviewIdOfLobby(LOBBY)).toBe('iv-1');
    for (const bad of ['interviews:interview:', 'interviews:interview:a/b', 'interviews:opening:x', 'orgiq:interview:x', `interviews:interview:${'a'.repeat(129)}`, 3]) {
      expect(interviewIdOfLobby(bad)).toBe('');
    }
  });
});

describe('the BFF routes beside /lobby-access', () => {
  it('derives both from the lobby authority URL, and nothing from a URL it cannot trust', () => {
    expect(lobbyAuthoritySiblingUrl('recording-decision', 'http://bff:3001/api/realtime/lobby-access')).toBe('http://bff:3001/api/realtime/recording-decision');
    expect(lobbyAuthoritySiblingUrl('recording-access', 'https://bff.test/api/realtime/lobby-access')).toBe('https://bff.test/api/realtime/recording-access');
    for (const bad of ['', 'not a url', 'ftp://bff/api/realtime/lobby-access', 'https://u:p@bff/api/realtime/lobby-access', 'https://bff/api/realtime/lobby-access?x=1', 'https://bff/api/realtime/other']) {
      expect(lobbyAuthoritySiblingUrl('recording-decision', bad)).toBe('');
    }
  });
});

describe('askInterviewRecordingDecision', () => {
  it('records only on a 200 with record === true, and forwards the bearer and the lobby', async () => {
    const f = reply(200, { record: true, transcribe: true, reason: 'interview-consented' });
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: f })).resolves.toEqual({ enabled: true, transcribe: true, reason: 'interview-consented' });
    const [url, init] = (f as jest.Mock).mock.calls[0];
    expect(url).toBe(URL_);
    expect(init.headers.authorization).toBe('Bearer tok');
    expect(JSON.parse(init.body)).toEqual({ lobbyName: LOBBY });
  });

  it('keeps the transcript separate from the recording', async () => {
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, { record: true, transcribe: false, reason: 'interview-consented' }) }))
      .resolves.toEqual({ enabled: true, transcribe: false, reason: 'interview-consented' });
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, { record: false, transcribe: true, reason: 'interview-recording-declined' }) }))
      .resolves.toEqual({ enabled: false, transcribe: true, reason: 'interview-recording-declined' });
  });

  it('a no from the BFF keeps its reason, an unknown one becomes interview-not-consented', async () => {
    for (const reason of ['interview-recording-declined', 'interview-consent-missing', 'interview-not-open']) {
      await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, { record: false, transcribe: false, reason }) }))
        .resolves.toEqual({ enabled: false, transcribe: false, reason });
    }
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, { record: 'yes', transcribe: 1, reason: 'interview-consented' }) }))
      .resolves.toEqual({ enabled: false, transcribe: false, reason: 'interview-not-consented' });
  });

  it('fails closed: 403, 401, 404, 500, timeout, network error, malformed, oversized, unconfigured, no bearer', async () => {
    const no = (reason: string) => ({ enabled: false, transcribe: false, reason });
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(403, { record: false, transcribe: false }) })).resolves.toEqual(no('interview-refused'));
    for (const status of [401, 404, 500, 503]) {
      await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(status, { record: true, transcribe: true }) })).resolves.toEqual(no('interview-authority-unavailable'));
    }
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: throwing('TimeoutError') })).resolves.toEqual(no('interview-authority-unavailable'));
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: throwing('TypeError') })).resolves.toEqual(no('interview-authority-unavailable'));
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, 'not json') })).resolves.toEqual(no('interview-authority-unavailable'));
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, [true]) })).resolves.toEqual(no('interview-authority-unavailable'));
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: URL_, fetchImpl: reply(200, { record: true, pad: 'x'.repeat(9000) }) })).resolves.toEqual(no('interview-authority-unavailable'));
    const never = jest.fn();
    await expect(askInterviewRecordingDecision('tok', LOBBY, { url: '', fetchImpl: never as unknown as typeof fetch })).resolves.toEqual(no('interview-authority-unavailable'));
    await expect(askInterviewRecordingDecision('', LOBBY, { url: URL_, fetchImpl: never as unknown as typeof fetch })).resolves.toEqual(no('interview-authority-unavailable'));
    expect(never).not.toHaveBeenCalled();
  });

  it('unconfigured by default: no LOBBY_AUTHORITY_URL means no recording', async () => {
    const saved = process.env.LOBBY_AUTHORITY_URL;
    delete process.env.LOBBY_AUTHORITY_URL;
    try {
      await expect(askInterviewRecordingDecision('tok', LOBBY)).resolves.toEqual({ enabled: false, transcribe: false, reason: 'interview-authority-unavailable' });
    } finally { if (saved !== undefined) process.env.LOBBY_AUTHORITY_URL = saved; }
  });
});

describe('askInterviewRecordingAccess', () => {
  const URL_A = 'https://bff.test/api/realtime/recording-access';
  it('allows only a 200 { allowed: true }', async () => {
    await expect(askInterviewRecordingAccess('tok', LOBBY, { url: URL_A, fetchImpl: reply(200, { allowed: true }) })).resolves.toBe(true);
    for (const f of [reply(200, { allowed: 'true' }), reply(200, {}), reply(403, { allowed: false }), reply(403, { allowed: true }), reply(500, { allowed: true }),
      reply(401, {}), throwing('TimeoutError'), reply(200, 'nope')]) {
      await expect(askInterviewRecordingAccess('tok', LOBBY, { url: URL_A, fetchImpl: f })).resolves.toBe(false);
    }
    await expect(askInterviewRecordingAccess('tok', LOBBY, { url: '' })).resolves.toBe(false);
  });
});

describe('the configuration LVS gets', () => {
  it('is the BFF\'s decision alone', () => {
    expect(interviewRecordingConfiguration({ enabled: true, transcribe: true, reason: 'interview-consented' }))
      .toEqual({ enabled: true, destination: 'local', recordingProfile: 'hangout', transcribe: true });
    expect(interviewRecordingConfiguration({ enabled: true, transcribe: false, reason: 'interview-consented' }))
      .toEqual({ enabled: true, destination: 'local', recordingProfile: 'dm', transcribe: false });
    expect(interviewRecordingConfiguration({ enabled: false, transcribe: true, reason: 'interview-recording-declined' }))
      .toEqual({ enabled: false, destination: 'local', recordingProfile: 'none', transcribe: false });
  });
});

describe('the closed vocabulary', () => {
  it('interview reasons are known, and never accepted from a caller', () => {
    expect(isInterviewRecordingReason('interview-consented')).toBe(true);
    expect(isInterviewRecordingReason('interview-made-up')).toBe(false);
    expect(isRecordingReason('interview-consented')).toBe(false);
  });

  it('decideRecording never records an interview, whatever was requested', async () => {
    const getProfile = jest.fn();
    await expect(decideRecording({ lobbyName: LOBBY, requested: { enabled: true, reason: 'room-setting-on' }, callerId: 'a', getProfile }))
      .resolves.toEqual({ enabled: false, reason: 'interview-authority-unavailable' });
    await expect(decideRecording({ lobbyName: LOBBY, requested: null, callerId: 'a', getProfile }))
      .resolves.toEqual({ enabled: false, reason: 'interview-authority-unavailable' });
  });
});

describe('decisionFromBffAnswer: the BFF\'s decisionVersion', () => {
  // Imported here so the suite above keeps its own import list.
  const { decisionFromBffAnswer } = jest.requireActual('../interviewRecording') as typeof import('../interviewRecording');
  it('carries a non-negative number as the version; anything else is version 0; absent stays absent (read as 0)', () => {
    expect(decisionFromBffAnswer({ record: true, transcribe: true, decisionVersion: 1763500000000 })).toEqual({ enabled: true, transcribe: true, reason: 'interview-consented', version: 1763500000000 });
    expect(decisionFromBffAnswer({ record: false, reason: 'interview-recording-declined', decisionVersion: 7 })).toMatchObject({ enabled: false, version: 7 });
    for (const bad of [-1, '9', null, Number.NaN]) expect(decisionFromBffAnswer({ record: true, decisionVersion: bad }).version).toBe(0);
    expect(decisionFromBffAnswer({ record: true })).not.toHaveProperty('version');
  });
});
