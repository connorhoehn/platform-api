// platform-api/src/recordings/interviewRecordingLive.ts
//
// An interview's call re-decided while it runs. The BFF's recording decision
// (recordings/interviewRecording.ts) is first asked when the session is made,
// and the panel's lead normally starts the call before the candidate has
// answered the consent questions: that first answer is
// `interview-consent-missing`, and before this module nothing ever asked
// again, so the interview was never recorded.
//
// A fresh interview call whose answer is a yes, or a no that may still turn
// to yes (consent not answered, the BFF not reachable), is made in LVS with a
// real per-person profile (`hangout` with the transcript, else `dm`), on or
// off, and its row is stamped `switchable` with that profile. The BFF's answer
// is asked again
//   - each time someone finds the live call to join it (POST
//     /api/video/sessions, findOrCreate hit), with that person's own bearer,
//     for a switchable row or one whose LVS configuration is unknown; the
//     candidate joins right after answering, so this is the usual moment; and
//   - when the BFF pushes a changed answer (POST /internal/recordings/
//     interview-decision, service-signed), for a candidate who answers while
//     already in the call.
//
// Applying an answer (`applyInterviewDecision`):
//   - The BFF owns the order. Each answer carries its `decisionVersion` (an
//     answer without one is version 0) and the row keeps the version it
//     holds: an older answer is dropped; at an equal version any no beats a
//     yes, and a yes never undoes a decline. A no that loses every write race
//     is reported not ok, so the BFF retries it. Every
//     write is conditional on the row's write revision (`rev`), so a lost
//     race re-reads and decides again.
//   - Only the BFF's own 200 answers act; a refusal or an unreachable BFF
//     changes nothing (nothing starts without a yes, and a blip stops nothing).
//   - A yes on a switchable row that is off: the row is written first, then
//     LVS's recording is switched on, then the row is read again and, if a no
//     landed meanwhile, LVS is switched off. When LVS does not take the yes,
//     it is switched off again (a 503 may have saved the configuration) and
//     the row is rolled back. A yes on a row already on only restamps it.
//   - A no on a row LVS could be recording (switchable, on, unknown, or with
//     an unconfirmed stop): the row is written, then LVS is switched off
//     whatever the row said. LVS reports "not recording" while a start is
//     still spawning and drops a stop sent then, so the off switch is resent
//     on every check and the stop counts only after two clear reads in a row.
//     An unconfirmed stop is reported (`ok: false`) and stamped
//     `stopUnconfirmed`, and the next join or push stops it again.
//   - A decline is final for the call: the row stops being switchable, a
//     later yes is ignored (it applies to the next call), and the client
//     stops looking. A still-open no (consent not answered) keeps it waiting.
// A recording started mid-call keeps the profile the call was made with
// (LVS cannot change a running call's profile): one made while consent was
// open is `dm`, so it has no transcript and the call no captions.

import { withContext } from '../lib/logger';
import { VIDEO_API_URL } from '../lib/video-auth';
import { callSfu } from '../lib/sfu-breaker';
import { lvsAdminAuthHeader } from '../lib/lvsAdminToken';
import type { VideoSessionRecord, VideoSessionRecordingDecision, VideoSessionStore } from '../repositories/VideoSessionStore';
import { isInterviewRecordingLobby, isOpenInterviewDecision, type InterviewRecordingDecision } from './interviewRecording';

const log = withContext({ component: 'interview-recording-live' });

/** The answers that come from the BFF itself (a 200), the only ones acted on mid-call. */
const BFF_ANSWERS: ReadonlySet<string> = new Set([
  'interview-consented', 'interview-recording-declined', 'interview-consent-missing', 'interview-not-open', 'interview-not-consented',
]);

/** The no answers that are final for the call (a decline): the row stops being switchable. */
const FINAL_NO: ReadonlySet<string> = new Set(['interview-recording-declined', 'interview-not-open', 'interview-not-consented']);

/** How many times a lost write race is re-read and decided again. */
const MAX_RACES = 3;

/**
 * The row stamp for a fresh interview call: its decision and the BFF's
 * version of it, and (for a yes or an open no) the profile LVS was given,
 * which makes it switchable mid-call. Must match interviewRecordingConfiguration.
 */
export function freshInterviewRecording(decision: InterviewRecordingDecision): VideoSessionRecordingDecision {
  const { version, ...d } = decision;
  const stamp = { decisionVersion: version ?? 0, rev: 1 };
  if (d.enabled) return { ...d, switchable: true, lvsProfile: d.transcribe ? 'hangout' : 'dm', ...stamp };
  if (isOpenInterviewDecision(d.reason)) return { ...d, switchable: true, lvsProfile: 'dm', ...stamp };
  return { ...d, ...stamp };
}

/** May LVS be recording behind this decision without the row being switchable (a call made before this release, an unknown one)? */
function lvsMayRecord(held: VideoSessionRecordingDecision | undefined): boolean {
  return held?.enabled === true || held?.reason === 'interview-decision-unknown' || held?.stopUnconfirmed === true;
}

/** Should a joiner's arrival ask the BFF again for this row? */
export function reaskOnJoin(row: Pick<VideoSessionRecord, 'documentId' | 'status' | 'recording'> | null | undefined): boolean {
  if (!row || row.status !== 'active' || !isInterviewRecordingLobby(row.documentId)) return false;
  return row.recording?.switchable === true || lvsMayRecord(row.recording);
}

/**
 * The decision as the client sees it: the internal stamps removed, `pending:
 * true` while the call may still start recording (the call chrome looks
 * again: POST /api/video/sessions/:id/recording-state), and `enabled: true`
 * while a stop is unconfirmed (LVS may still be recording).
 */
export function decisionForClient(recording: VideoSessionRecordingDecision | undefined | null):
  { enabled: boolean; reason: string; transcribe?: boolean; pending?: true } | undefined {
  if (!recording) return undefined;
  const { switchable, lvsProfile: _profile, decisionVersion: _version, rev: _rev, stopUnconfirmed, ...rest } = recording;
  if (stopUnconfirmed === true) return { ...rest, enabled: true };
  return switchable === true && rest.enabled !== true && isOpenInterviewDecision(rest.reason) ? { ...rest, pending: true } : rest;
}
export interface LvsRecordingSwitch {
  /** Switch LVS's recording for a channel; true when LVS took it (2xx). */
  set(channelArn: string, enabled: boolean): Promise<boolean>;
  /** LVS's recording state for a channel; null when it could not be read. */
  isRecording(channelArn: string): Promise<boolean | null>;
}

export interface LiveDeps {
  store: Pick<VideoSessionStore, 'getSession' | 'setRecordingDecision'>;
  lvs?: LvsRecordingSwitch;
  /** Waits between stop confirmations (tests pass a no-op). */
  sleep?: (ms: number) => Promise<void>;
}

const channelUrl = (channelArn: string, tail: string) => `${VIDEO_API_URL}/api/channels/${encodeURIComponent(channelArn)}/${tail}`;

/** LVS over HTTP with the admin token. Never throws. */
export const httpLvsRecording: LvsRecordingSwitch = {
  async set(channelArn, enabled) {
    if (!VIDEO_API_URL || !channelArn) return false;
    try {
      const res = await callSfu(channelUrl(channelArn, 'recording-config'), {
        method: 'PUT',
        headers: { ...lvsAdminAuthHeader(['LVS_ADMIN_TOKEN', 'VIDEO_ADMIN_TOKEN']), 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
      });
      if (!res.ok) log.warn({ status: res.status, enabled }, 'LVS refused the recording switch');
      return res.ok;
    } catch (err) {
      log.warn({ enabled, reason: err instanceof Error ? err.name : 'error' }, 'LVS recording switch failed');
      return false;
    }
  },
  async isRecording(channelArn) {
    if (!VIDEO_API_URL || !channelArn) return null;
    try {
      const res = await callSfu(channelUrl(channelArn, 'recording'), { method: 'GET' });
      if (res.status === 404) return false;
      if (!res.ok) return null;
      const body = await res.json() as { isRecording?: unknown };
      return body.isRecording === true;
    } catch {
      return null;
    }
  },
};

const STOP_CHECKS = 8;
const STOP_CHECK_GAP_MS = 250;

/**
 * Switch LVS off until two reads in a row say it is not recording. The off
 * switch is resent before each read: LVS drops a stop that arrives while a
 * start is still spawning, and says "not recording" meanwhile.
 */
async function stopAndConfirm(channelArn: string, lvs: LvsRecordingSwitch, sleep: (ms: number) => Promise<void>): Promise<boolean> {
  let clear = 0;
  for (let i = 0; i < STOP_CHECKS; i++) {
    const took = await lvs.set(channelArn, false);
    clear = took && await lvs.isRecording(channelArn) === false ? clear + 1 : 0;
    if (clear >= 2) return true;
    if (i < STOP_CHECKS - 1) await sleep(STOP_CHECK_GAP_MS);
  }
  return false;
}

export interface ApplyResult {
  /** The row's decision afterwards (unchanged when nothing applied). */
  recording: VideoSessionRecordingDecision | undefined;
  /** false when LVS had to be switched and could not be (or a stop was not confirmed). */
  ok: boolean;
}

/**
 * Apply the BFF's answer to the live interview call `lobbyName` /
 * `sessionId`. Never throws.
 */
export async function applyInterviewDecision(
  lobbyName: string, sessionId: string, decision: InterviewRecordingDecision, deps: LiveDeps,
): Promise<ApplyResult> {
  const lvs = deps.lvs ?? httpLvsRecording;
  const sleep = deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const version = decision.version ?? 0;
  const { version: _v, ...said } = decision;
  const write = (next: VideoSessionRecordingDecision, rev: number | null) => deps.store.setRecordingDecision(lobbyName, sessionId, next, { rev });
  try {
    for (let race = 0; race < MAX_RACES; race++) {
      const row = await deps.store.getSession(lobbyName, sessionId);
      if (!row || row.status !== 'active' || !isInterviewRecordingLobby(row.documentId) || !BFF_ANSWERS.has(decision.reason)) {
        return { recording: row?.recording, ok: true };
      }
      const held = row.recording;
      const heldVersion = held?.decisionVersion ?? 0;
      const rev = held?.rev ?? null;
      const nextRev = (held?.rev ?? 0) + 1;
      const finalNo = !decision.enabled && FINAL_NO.has(decision.reason);
      // The BFF's order: older answers lose; at an equal version any no beats
      // a yes (a notice bump can answer "consent missing" at the same version,
      // and that must stop recording), and a yes never undoes a decline.
      if (version < heldVersion) return { recording: held, ok: true };
      if (version === heldVersion && decision.enabled && FINAL_NO.has(held?.reason ?? '')) return { recording: held, ok: true };
      const switchable = held?.switchable === true;

      if (decision.enabled) {
        if (held?.enabled === true) { // already on: restamp only, LVS untouched
          const restamped = { ...held, decisionVersion: version, rev: nextRev };
          if (!await write(restamped, rev)) continue;
          return { recording: restamped, ok: true };
        }
        if (!switchable) return { recording: held, ok: true }; // no profile, or declined for this call: never start
        const next: VideoSessionRecordingDecision = {
          enabled: true, transcribe: held!.lvsProfile === 'hangout' && said.transcribe, reason: 'interview-consented',
          switchable: true, ...(held!.lvsProfile ? { lvsProfile: held!.lvsProfile } : {}), decisionVersion: version, rev: nextRev,
        };
        if (!await write(next, rev)) continue;
        if (!await lvs.set(row.channelArn, true)) {
          // LVS did not take it. A 503 may still have saved `enabled: true`:
          // switch it off again, then put the row back (only if ours is still
          // the row's latest write).
          const cleared = await stopAndConfirm(row.channelArn, lvs, sleep);
          if (!cleared) log.error({ sessionId }, 'interview recording switch failed and LVS could not be confirmed off');
          const back: VideoSessionRecordingDecision = { ...held!, rev: nextRev + 1, ...(cleared ? {} : { stopUnconfirmed: true }) };
          await write(back, nextRev);
          return { recording: back, ok: false };
        }
        // A no may have landed between our row write and the switch (its own
        // stop then raced our start): read the row again and obey it.
        const after = (await deps.store.getSession(lobbyName, sessionId))?.recording;
        if (after && after.rev !== nextRev && after.enabled !== true) {
          const stopped = await stopAndConfirm(row.channelArn, lvs, sleep);
          if (!stopped) log.error({ sessionId }, 'a no landed during the switch-on and LVS could not be confirmed off');
          return { recording: after, ok: stopped };
        }
        log.info({ sessionId }, 'interview recording switched on mid-call on the BFF\'s yes');
        return { recording: next, ok: true };
      }

      const next: VideoSessionRecordingDecision = {
        enabled: false, transcribe: false, reason: said.reason,
        ...(switchable && !finalNo ? { switchable: true } : {}), ...(held?.lvsProfile ? { lvsProfile: held.lvsProfile } : {}),
        decisionVersion: version, rev: nextRev,
      };
      if (!await write(next, rev)) continue;
      if (!switchable && !lvsMayRecord(held)) return { recording: next, ok: true }; // LVS has nothing to switch
      // Every no on a row LVS could be recording switches LVS off, whatever the row said.
      if (await stopAndConfirm(row.channelArn, lvs, sleep)) {
        if (held?.enabled) log.info({ sessionId, reason: said.reason }, 'interview recording switched off mid-call on the BFF\'s no');
        return { recording: next, ok: true };
      }
      log.error({ sessionId, reason: said.reason }, 'interview recording not confirmed stopped on the BFF\'s no');
      const unconfirmed = { ...next, stopUnconfirmed: true, rev: nextRev + 1 };
      return { recording: (await write(unconfirmed, nextRev)) ? unconfirmed : next, ok: false };
    }
    // Other writes kept winning the row. A yes leaves it to them; a no is not
    // known to have applied, so it answers not ok and the BFF retries it.
    const now = await deps.store.getSession(lobbyName, sessionId);
    return { recording: now?.recording, ok: decision.enabled };
  } catch (err) {
    log.warn({ sessionId, reason: err instanceof Error ? err.name : 'error' }, 'interview decision not applied');
    return { recording: undefined, ok: false };
  }
}
