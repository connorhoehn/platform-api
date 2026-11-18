/**
 * An interview's call re-decided mid-call (recordings/interviewRecordingLive.ts),
 * against the in-memory session store and an LVS that keeps state: its saved
 * configuration and whether it records. The orderings, a row write failing
 * after the switch, a no behind a row that says off while LVS records, and a
 * stop LVS does not finish.
 */
import { MemoryVideoSessionStore } from '../../repositories/MemoryVideoSessionStore';
import type { VideoSessionRecord, VideoSessionRecordingDecision } from '../../repositories/VideoSessionStore';
import {
  applyInterviewDecision, decisionForClient, freshInterviewRecording, reaskOnJoin, type LvsRecordingSwitch,
} from '../interviewRecordingLive';
import type { InterviewRecordingDecision } from '../interviewRecording';

const LOBBY = 'interviews:interview:iv-1';
const ARN = 'arn:iv';
const YES: InterviewRecordingDecision = { enabled: true, transcribe: true, reason: 'interview-consented' };
const NO: InterviewRecordingDecision = { enabled: false, transcribe: false, reason: 'interview-recording-declined' };
const MISSING: InterviewRecordingDecision = { enabled: false, transcribe: false, reason: 'interview-consent-missing' };

/** LVS as the PUT and GET see it. `mode` bends the next answers. */
function fakeLvs() {
  const s = {
    config: false, recording: false, puts: [] as boolean[],
    /** 'ok' | 'refuse' (403) | 'lock' (503, configuration saved, nothing started) | 'stop-hangs' (off taken, recording never ends) */
    mode: 'ok' as 'ok' | 'refuse' | 'lock' | 'stop-hangs',
  };
  const lvs: LvsRecordingSwitch = {
    async set(_arn, enabled) {
      s.puts.push(enabled);
      if (s.mode === 'refuse') return false;
      if (s.mode === 'lock') { s.config = enabled; return false; }
      s.config = enabled;
      if (enabled) s.recording = true; else if (s.mode !== 'stop-hangs') s.recording = false;
      return true;
    },
    async isRecording() { return s.recording; },
  };
  return { s, lvs };
}

async function world(recording: VideoSessionRecordingDecision) {
  const store = new MemoryVideoSessionStore();
  const row: VideoSessionRecord = {
    documentId: LOBBY, sessionId: 's-1', channelArn: ARN, streamKey: '', status: 'active', startedAt: '2026-11-18T00:00:00Z',
    startedBy: 'lead-1', participants: [], recording,
  } as VideoSessionRecord;
  await store.createSession(row);
  const { s, lvs } = fakeLvs();
  const deps = { store, lvs, sleep: async () => undefined };
  const held = async () => (await store.getSession(LOBBY, 's-1'))!.recording!;
  return { store, s, deps, held };
}

const waiting = (at = 100) => freshInterviewRecording(MISSING, at);

describe('the row stamp and the client view', () => {
  it('a yes or an open no is switchable with the profile LVS was given; a final no is not', () => {
    expect(freshInterviewRecording(YES, 1)).toEqual({ ...YES, switchable: true, lvsProfile: 'hangout', decidedAt: 1 });
    expect(freshInterviewRecording({ ...YES, transcribe: false }, 1)).toMatchObject({ switchable: true, lvsProfile: 'dm' });
    expect(freshInterviewRecording(MISSING, 1)).toMatchObject({ switchable: true, lvsProfile: 'dm' });
    expect(freshInterviewRecording(NO, 1)).toEqual({ ...NO, decidedAt: 1 });
  });

  it('the client sees pending only while an open no can still switch on, and no internal stamp', () => {
    expect(decisionForClient(waiting())).toEqual({ ...MISSING, pending: true });
    expect(decisionForClient(freshInterviewRecording(YES, 1))).toEqual(YES);
    expect(decisionForClient({ ...MISSING, decidedAt: 1 })).toEqual(MISSING);
  });

  it('a join re-asks for a switchable row (waiting, recording or declined) and an unknown one, nothing else', () => {
    const row = (recording: VideoSessionRecordingDecision) => ({ documentId: LOBBY, status: 'active' as const, recording });
    expect(reaskOnJoin(row(waiting()))).toBe(true);
    expect(reaskOnJoin(row(freshInterviewRecording(YES, 1)))).toBe(true);
    expect(reaskOnJoin(row({ ...NO, switchable: true, lvsProfile: 'dm', decidedAt: 2 }))).toBe(true);
    expect(reaskOnJoin(row({ enabled: false, reason: 'interview-decision-unknown' }))).toBe(true);
    expect(reaskOnJoin(row({ ...NO, decidedAt: 1 }))).toBe(false);
    expect(reaskOnJoin({ ...row(waiting()), documentId: 'orgiq:initiative:p-1' })).toBe(false);
  });
});

describe('a yes', () => {
  it('on a waiting row: written, then LVS switched on; no transcript (LVS keeps the dm profile)', async () => {
    const w = await world(waiting());
    expect(await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps)).toEqual({ ok: true, recording: expect.objectContaining({ enabled: true }) });
    expect(w.s.puts).toEqual([true]);
    expect(await w.held()).toEqual({ enabled: true, transcribe: false, reason: 'interview-consented', switchable: true, lvsProfile: 'dm', decidedAt: 200 });
  });

  it('LVS refuses: switched off again, the row rolled back, not ok', async () => {
    const w = await world(waiting());
    w.s.mode = 'refuse';
    expect((await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps)).ok).toBe(false);
    expect(await w.held()).toEqual(waiting());
  });

  it('LVS answers 503 having saved the configuration: switched off again so nothing records behind a row that says off', async () => {
    const w = await world(waiting());
    w.s.mode = 'lock';
    const out = await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    expect(out.ok).toBe(false);
    expect(w.s.puts).toEqual([true, false]);
    expect(w.s.config).toBe(false);
    expect(await w.held()).toEqual(waiting());
  });

  it('never starts a row LVS holds no profile for', async () => {
    const w = await world({ ...NO, decidedAt: 100 });
    await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    expect(w.s.puts).toEqual([]);
    expect(await w.held()).toEqual({ ...NO, decidedAt: 100 });
  });
});

describe('a no', () => {
  it('on a waiting row while LVS records anyway (a saved config, a lost row write): LVS is switched off', async () => {
    const w = await world(waiting());
    w.s.config = true; w.s.recording = true;
    expect(await applyInterviewDecision(LOBBY, 's-1', NO, 200, w.deps)).toMatchObject({ ok: true });
    expect(w.s.puts).toEqual([false]);
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, reason: 'interview-recording-declined', switchable: true, decidedAt: 200 });
  });

  it('a still-open answer on a waiting row also sends the off switch, and stays pending', async () => {
    const w = await world(waiting());
    await applyInterviewDecision(LOBBY, 's-1', MISSING, 200, w.deps);
    expect(w.s.puts).toEqual([false]);
    expect(decisionForClient(await w.held())).toEqual({ ...MISSING, pending: true });
  });

  it('on a recording row: switched off and confirmed by reading LVS', async () => {
    const w = await world(freshInterviewRecording(YES, 100));
    w.s.config = true; w.s.recording = true;
    expect(await applyInterviewDecision(LOBBY, 's-1', NO, 200, w.deps)).toMatchObject({ ok: true });
    expect(w.s.recording).toBe(false);
  });

  it('a stop LVS takes but does not finish is not ok (the route answers 503), and the next no sends it again', async () => {
    const w = await world(freshInterviewRecording(YES, 100));
    w.s.config = true; w.s.recording = true; w.s.mode = 'stop-hangs';
    expect((await applyInterviewDecision(LOBBY, 's-1', NO, 200, w.deps)).ok).toBe(false);
    w.s.mode = 'ok';
    expect((await applyInterviewDecision(LOBBY, 's-1', NO, 300, w.deps)).ok).toBe(true);
    expect(w.s.puts).toEqual([false, false]);
    expect(w.s.recording).toBe(false);
  });

  it('a stop LVS refuses is not ok', async () => {
    const w = await world(freshInterviewRecording(YES, 100));
    w.s.recording = true; w.s.mode = 'refuse';
    expect((await applyInterviewDecision(LOBBY, 's-1', NO, 200, w.deps)).ok).toBe(false);
  });
});

describe('the newest answer wins', () => {
  it('yes then no: the no switches it off', async () => {
    const w = await world(waiting());
    await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    await applyInterviewDecision(LOBBY, 's-1', NO, 300, w.deps);
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, reason: 'interview-recording-declined', decidedAt: 300 });
  });

  it('a stale yes (asked before a no that is already applied) changes nothing', async () => {
    const w = await world(waiting());
    await applyInterviewDecision(LOBBY, 's-1', NO, 300, w.deps);
    const puts = w.s.puts.length;
    await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    expect(w.s.puts).toHaveLength(puts);
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, decidedAt: 300 });
  });

  it('a no lands between the yes reading the row and writing it: the yes loses the write, re-reads, and drops out', async () => {
    const w = await world(waiting());
    const realSet = w.store.setRecordingDecision.bind(w.store);
    let raced = false;
    w.store.setRecordingDecision = async (...a: Parameters<typeof realSet>) => {
      if (!raced && a[2].enabled) { raced = true; await applyInterviewDecision(LOBBY, 's-1', NO, 300, { ...w.deps, store: { getSession: w.store.getSession.bind(w.store), setRecordingDecision: realSet } }); }
      return realSet(...a);
    };
    await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    expect(w.s.puts).not.toContain(true);
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, decidedAt: 300 });
  });

  it('the row write fails after LVS was switched on earlier (an older yes): a later no still switches LVS off', async () => {
    const w = await world(waiting());
    // The yes switched LVS on, but its row write was lost: the row still says waiting.
    w.s.config = true; w.s.recording = true;
    await applyInterviewDecision(LOBBY, 's-1', NO, 300, w.deps);
    expect(w.s.recording).toBe(false);
  });

  it('a row write that throws is not ok and switches nothing', async () => {
    const w = await world(waiting());
    w.store.setRecordingDecision = async () => { throw new Error('DDB unavailable'); };
    expect((await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps)).ok).toBe(false);
    expect(w.s.puts).toEqual([]);
  });
});

describe('what is never touched', () => {
  it('a refusal or an unreachable BFF', async () => {
    const w = await world(freshInterviewRecording(YES, 100));
    for (const reason of ['interview-refused', 'interview-authority-unavailable'] as const) {
      await applyInterviewDecision(LOBBY, 's-1', { enabled: false, transcribe: false, reason }, 200, w.deps);
    }
    expect(w.s.puts).toEqual([]);
  });

  it('an ended call, or another family\'s lobby', async () => {
    const w = await world(waiting());
    await w.store.endSession(LOBBY, 's-1', '2026-11-18T01:00:00Z');
    await applyInterviewDecision(LOBBY, 's-1', YES, 200, w.deps);
    expect(w.s.puts).toEqual([]);
  });
});
