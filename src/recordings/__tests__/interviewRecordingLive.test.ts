/**
 * An interview's call re-decided mid-call (recordings/interviewRecordingLive.ts),
 * against the in-memory session store and an LVS that keeps state: its saved
 * configuration, whether it records, a start still spawning (it says "not
 * recording" and drops a stop sent then). The BFF's version order, a no
 * landing in every gap of a yes, a decline being final, unconfirmed stops.
 */
import { MemoryVideoSessionStore } from '../../repositories/MemoryVideoSessionStore';
import type { VideoSessionRecord, VideoSessionRecordingDecision } from '../../repositories/VideoSessionStore';
import {
  applyInterviewDecision, decisionForClient, freshInterviewRecording, reaskOnJoin, type LvsRecordingSwitch,
} from '../interviewRecordingLive';
import type { InterviewRecordingDecision } from '../interviewRecording';

const LOBBY = 'interviews:interview:iv-1';
const yes = (version?: number, transcribe = true): InterviewRecordingDecision => ({ enabled: true, transcribe, reason: 'interview-consented', ...(version !== undefined ? { version } : {}) });
const no = (version?: number): InterviewRecordingDecision => ({ enabled: false, transcribe: false, reason: 'interview-recording-declined', ...(version !== undefined ? { version } : {}) });
const missing = (version?: number): InterviewRecordingDecision => ({ enabled: false, transcribe: false, reason: 'interview-consent-missing', ...(version !== undefined ? { version } : {}) });

type Mode = 'ok' | 'refuse' | 'lock' | 'stop-hangs';
/** LVS as the PUT and GET see it. `spawning` reads say "not recording" while a start is spawning, and drop a stop. */
function fakeLvs() {
  const s = { config: false, recording: false, spawning: 0, puts: [] as boolean[], mode: 'ok' as Mode,
    /** Run once just before LVS takes a switch-on (a no landing in that gap). */
    beforeOn: null as null | (() => Promise<void>) };
  const lvs: LvsRecordingSwitch = {
    async set(_arn, enabled) {
      s.puts.push(enabled);
      if (enabled && s.beforeOn) { const f = s.beforeOn; s.beforeOn = null; await f(); }
      if (s.mode === 'refuse') return false;
      if (s.mode === 'lock') { s.config = enabled; return false; }
      s.config = enabled;
      if (enabled) { s.recording = true; return true; }
      if (s.spawning > 0) return true; // dropped: the start is still spawning
      if (s.mode !== 'stop-hangs') s.recording = false;
      return true;
    },
    async isRecording() {
      if (s.spawning > 0) { s.spawning -= 1; return false; }
      return s.recording;
    },
  };
  return { s, lvs };
}

async function world(recording: VideoSessionRecordingDecision) {
  const store = new MemoryVideoSessionStore();
  await store.createSession({
    documentId: LOBBY, sessionId: 's-1', channelArn: 'arn:iv', streamKey: '', status: 'active', startedAt: '2026-11-18T00:00:00Z',
    startedBy: 'lead-1', participants: [], recording,
  } as VideoSessionRecord);
  const { s, lvs } = fakeLvs();
  const deps = { store, lvs, sleep: async () => undefined };
  const held = async () => (await store.getSession(LOBBY, 's-1'))!.recording!;
  const apply = (d: InterviewRecordingDecision) => applyInterviewDecision(LOBBY, 's-1', d, deps);
  return { store, s, deps, held, apply };
}

const waiting = () => freshInterviewRecording(missing(0));
const recordingRow = () => freshInterviewRecording(yes(1, false));

describe('the row stamp and the client view', () => {
  it('a yes or an open no is switchable with the profile LVS was given; a final no is not', () => {
    expect(freshInterviewRecording(yes(3))).toEqual({ enabled: true, transcribe: true, reason: 'interview-consented', switchable: true, lvsProfile: 'hangout', decisionVersion: 3, rev: 1 });
    expect(freshInterviewRecording(yes(3, false))).toMatchObject({ switchable: true, lvsProfile: 'dm' });
    expect(freshInterviewRecording(missing())).toMatchObject({ switchable: true, lvsProfile: 'dm', decisionVersion: 0 });
    expect(freshInterviewRecording(no(2))).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined', decisionVersion: 2, rev: 1 });
  });

  it('the client sees pending only while an open no can still switch on, recording while a stop is unconfirmed, and no stamp', () => {
    expect(decisionForClient(waiting())).toEqual({ enabled: false, transcribe: false, reason: 'interview-consent-missing', pending: true });
    expect(decisionForClient(freshInterviewRecording(yes(1)))).toEqual({ enabled: true, transcribe: true, reason: 'interview-consented' });
    expect(decisionForClient({ ...freshInterviewRecording(no(1)), stopUnconfirmed: true })).toMatchObject({ enabled: true });
  });

  it('a join re-asks for a switchable, recording, unknown or unconfirmed-stop row; not for a settled decline', () => {
    const row = (recording: VideoSessionRecordingDecision) => ({ documentId: LOBBY, status: 'active' as const, recording });
    expect(reaskOnJoin(row(waiting()))).toBe(true);
    expect(reaskOnJoin(row(recordingRow()))).toBe(true);
    expect(reaskOnJoin(row({ enabled: true, reason: 'interview-consented', transcribe: true }))).toBe(true); // made before this release
    expect(reaskOnJoin(row({ enabled: false, reason: 'interview-decision-unknown' }))).toBe(true);
    expect(reaskOnJoin(row({ ...freshInterviewRecording(no(1)), stopUnconfirmed: true }))).toBe(true);
    expect(reaskOnJoin(row(freshInterviewRecording(no(1))))).toBe(false);
    expect(reaskOnJoin({ ...row(waiting()), documentId: 'orgiq:initiative:p-1' })).toBe(false);
  });
});

describe('a yes', () => {
  it('on a waiting row: written, LVS switched on; no transcript (LVS keeps the dm profile)', async () => {
    const w = await world(waiting());
    expect((await w.apply(yes(1))).ok).toBe(true);
    expect(w.s.puts).toEqual([true]);
    expect(await w.held()).toEqual({ enabled: true, transcribe: false, reason: 'interview-consented', switchable: true, lvsProfile: 'dm', decisionVersion: 1, rev: 2 });
  });

  it('on a row already on: only restamped, LVS untouched (no switch, no stop on a failure)', async () => {
    const w = await world(recordingRow());
    w.s.recording = true; w.s.mode = 'refuse';
    expect((await w.apply(yes(2))).ok).toBe(true);
    expect(w.s.puts).toEqual([]);
    expect(w.s.recording).toBe(true);
    expect(await w.held()).toMatchObject({ enabled: true, decisionVersion: 2 });
  });

  it('LVS refuses: switched off again, the row rolled back, not ok', async () => {
    const w = await world(waiting());
    w.s.mode = 'refuse';
    expect((await w.apply(yes(1))).ok).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, reason: 'interview-consent-missing', switchable: true, decisionVersion: 0 });
  });

  it('LVS answers 503 having saved the configuration: switched off again so nothing records behind a row that says off', async () => {
    const w = await world(waiting());
    w.s.mode = 'lock';
    expect((await w.apply(yes(1))).ok).toBe(false);
    expect(w.s.config).toBe(false);
    expect(decisionForClient(await w.held())).toMatchObject({ enabled: true }); // the stop could not be confirmed (LVS keeps refusing)
  });

  it('never starts a row LVS holds no profile for', async () => {
    const w = await world(freshInterviewRecording(no(0)));
    await w.apply(yes(5));
    expect(w.s.puts).toEqual([]);
  });

  it('a no landing between the yes\'s row write and its LVS switch: the yes re-reads the row and switches LVS off', async () => {
    const w = await world(waiting());
    // The no applies while the yes's switch-on is in flight; LVS's start is
    // still spawning when the no's stop arrives, so that stop is dropped.
    w.s.beforeOn = async () => { w.s.spawning = 1; await applyInterviewDecision(LOBBY, 's-1', no(2), { ...w.deps }); };
    await w.apply(yes(1));
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, reason: 'interview-recording-declined', decisionVersion: 2 });
  });

  it('a no landing between the yes reading the row and writing it: the yes loses the write, re-reads, and drops out', async () => {
    const w = await world(waiting());
    const realSet = w.store.setRecordingDecision.bind(w.store);
    let raced = false;
    w.store.setRecordingDecision = async (...a: Parameters<typeof realSet>) => {
      if (!raced && a[2].enabled) {
        raced = true;
        await applyInterviewDecision(LOBBY, 's-1', no(2), { ...w.deps, store: { getSession: w.store.getSession.bind(w.store), setRecordingDecision: realSet } });
      }
      return realSet(...a);
    };
    await w.apply(yes(1));
    expect(w.s.puts).not.toContain(true);
    expect(await w.held()).toMatchObject({ enabled: false, decisionVersion: 2 });
  });
});

describe('a no', () => {
  it('on a waiting row while LVS records anyway (a saved config, a lost write): LVS is switched off', async () => {
    const w = await world(waiting());
    w.s.config = true; w.s.recording = true;
    expect((await w.apply(no(1))).ok).toBe(true);
    expect(w.s.recording).toBe(false);
  });

  it('a still-open answer on a waiting row also sends the off switch, and stays pending', async () => {
    const w = await world(waiting());
    await w.apply(missing(1));
    expect(w.s.puts[0]).toBe(false);
    expect(decisionForClient(await w.held())).toMatchObject({ pending: true });
  });

  it('a stop sent while a start is spawning: resent on each check, counted only after two clear reads', async () => {
    const w = await world(recordingRow());
    // One "not recording" read while the start spawns, and the stop sent then is dropped:
    // a single clear read would have called it stopped while LVS still records.
    w.s.recording = true; w.s.spawning = 1;
    expect((await w.apply(no(2))).ok).toBe(true);
    expect(w.s.recording).toBe(false);
    expect(w.s.puts).toEqual([false, false]);
  });

  it('a stop LVS takes but never finishes is not ok and is stamped; the next no stops it', async () => {
    const w = await world(recordingRow());
    w.s.recording = true; w.s.mode = 'stop-hangs';
    expect((await w.apply(no(2))).ok).toBe(false);
    expect(await w.held()).toMatchObject({ stopUnconfirmed: true });
    w.s.mode = 'ok';
    expect((await w.apply(no(2))).ok).toBe(true); // the BFF's retry of the same answer
    expect(w.s.recording).toBe(false);
    expect((await w.held()).stopUnconfirmed).toBeUndefined();
  });

  it('a row made before this release that records (no switchable stamp): the no stops LVS, and an unconfirmed stop is retried', async () => {
    const w = await world({ enabled: true, transcribe: true, reason: 'interview-consented' });
    w.s.recording = true; w.s.mode = 'stop-hangs';
    expect((await w.apply(no())).ok).toBe(false);
    w.s.mode = 'ok';
    expect((await w.apply(no())).ok).toBe(true);
    expect(w.s.recording).toBe(false);
  });

  it('an unknown row: the no tries the stop', async () => {
    const w = await world({ enabled: false, transcribe: false, reason: 'interview-decision-unknown' });
    w.s.recording = true;
    await w.apply(no());
    expect(w.s.recording).toBe(false);
  });
});

describe('the BFF owns the order', () => {
  it('yes then no: the no switches it off', async () => {
    const w = await world(waiting());
    await w.apply(yes(1));
    await w.apply(no(2));
    expect(w.s.recording).toBe(false);
    expect(await w.held()).toMatchObject({ enabled: false, decisionVersion: 2 });
  });

  it('a retried or replayed yes older than the applied no changes nothing, whenever it arrives', async () => {
    const w = await world(waiting());
    await w.apply(no(2));
    const puts = w.s.puts.length;
    await w.apply(yes(1));
    expect(w.s.puts).toHaveLength(puts);
    expect(w.s.recording).toBe(false);
  });

  it('a decline is final for the call: no longer switchable, a newer yes is ignored, the client stops looking', async () => {
    const w = await world(waiting());
    await w.apply(no(2));
    expect((await w.held()).switchable).toBeUndefined();
    expect(decisionForClient(await w.held())).toEqual({ enabled: false, transcribe: false, reason: 'interview-recording-declined' });
    await w.apply(yes(3));
    expect(w.s.puts).not.toContain(true);
  });

  it('a versionless (older BFF) yes never overwrites a versioned no', async () => {
    const w = await world(waiting());
    await w.apply(no(4));
    await w.apply(yes());
    expect(w.s.puts).not.toContain(true);
  });

  it('versionless answers: a yes starts a waiting call, and a decline beats it at the same version 0', async () => {
    const w = await world(waiting());
    await w.apply(yes());
    expect(w.s.recording).toBe(true);
    await w.apply(no());
    expect(w.s.recording).toBe(false);
  });

  it('at an equal version an open no (a notice bump: consent missing again) stops a yes, and the call waits again', async () => {
    const w = await world(waiting());
    await w.apply(yes(3));
    expect(w.s.recording).toBe(true);
    await w.apply(missing(3));
    expect(w.s.recording).toBe(false);
    expect(decisionForClient(await w.held())).toMatchObject({ enabled: false, pending: true });
  });

  it('a no that loses every write race is not ok (the BFF retries); a yes that does is left to the winners', async () => {
    const w = await world(recordingRow());
    w.store.setRecordingDecision = async () => null; // another write always lands first
    expect((await w.apply(no(2))).ok).toBe(false);
    expect((await w.apply(yes(2))).ok).toBe(true);
  });

  it('a row write that throws is not ok and switches nothing', async () => {
    const w = await world(waiting());
    w.store.setRecordingDecision = async () => { throw new Error('DDB unavailable'); };
    expect((await w.apply(yes(1))).ok).toBe(false);
    expect(w.s.puts).toEqual([]);
  });
});

describe('what is never touched', () => {
  it('a refusal or an unreachable BFF', async () => {
    const w = await world(recordingRow());
    for (const reason of ['interview-refused', 'interview-authority-unavailable'] as const) {
      await w.apply({ enabled: false, transcribe: false, reason, version: 9 });
    }
    expect(w.s.puts).toEqual([]);
  });

  it('an ended call', async () => {
    const w = await world(waiting());
    await w.store.endSession(LOBBY, 's-1', '2026-11-18T01:00:00Z');
    await w.apply(yes(1));
    expect(w.s.puts).toEqual([]);
  });
});
