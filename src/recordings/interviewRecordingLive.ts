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
//   - The newest answer wins. Each answer carries `decidedAt` (when it reached
//     this service); the row keeps the one it holds, an older answer is
//     dropped, and the write is conditional on the row still holding what was
//     read (a lost race re-reads and decides again).
//   - Only the BFF's own 200 answers act; a refusal or an unreachable BFF
//     changes nothing (nothing starts without a yes, and a blip stops nothing).
//   - A yes on a switchable row: the row is written first, then LVS's
//     recording is switched on (PUT /api/channels/:arn/recording-config).
//     When LVS does not take it, LVS is switched off again (a 503 may have
//     saved the configuration) and the row is rolled back.
//   - A no on a switchable row (or one whose configuration is unknown): the
//     row is written, then LVS is switched off EVERY time, whatever the row
//     said, because LVS can be on behind a row that says off (a saved
//     configuration under a 503, a row write that failed after a switch).
//     LVS's stop does not wait, so the stop is confirmed by reading LVS's
//     recording state; an unconfirmed stop is reported (`ok: false`) and the
//     next join or push switches it off again.
//   - A yes on a row LVS holds no profile for starts nothing.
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

/** How many times a lost write race is re-read and decided again. */
const MAX_RACES = 3;

/**
 * The row stamp for a fresh interview call: its decision, when it arrived,
 * and (for a yes or an open no) the profile LVS was given, which makes it
 * switchable mid-call. Must match interviewRecordingConfiguration.
 */
export function freshInterviewRecording(decision: InterviewRecordingDecision, decidedAt: number): VideoSessionRecordingDecision {
  if (decision.enabled) return { ...decision, switchable: true, lvsProfile: decision.transcribe ? 'hangout' : 'dm', decidedAt };
  if (isOpenInterviewDecision(decision.reason)) return { ...decision, switchable: true, lvsProfile: 'dm', decidedAt };
  return { ...decision, decidedAt };
}

/** Should a joiner's arrival ask the BFF again for this row? */
export function reaskOnJoin(row: Pick<VideoSessionRecord, 'documentId' | 'status' | 'recording'> | null | undefined): boolean {
  if (!row || row.status !== 'active' || !isInterviewRecordingLobby(row.documentId)) return false;
  return row.recording?.switchable === true || row.recording?.reason === 'interview-decision-unknown';
}

/**
 * The decision as the client sees it: the internal stamps removed, and
 * `pending: true` while the call may still start recording, so the call
 * chrome knows to look again (POST /api/video/sessions/:id/recording-state).
 */
export function decisionForClient(recording: VideoSessionRecordingDecision | undefined | null):
  { enabled: boolean; reason: string; transcribe?: boolean; pending?: true } | undefined {
  if (!recording) return undefined;
  const { switchable, lvsProfile: _profile, decidedAt: _at, ...rest } = recording;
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

const STOP_CHECKS = 5;
const STOP_CHECK_GAP_MS = 200;

/** Switch LVS off and read its state until it says it is not recording. */
async function stopAndConfirm(channelArn: string, lvs: LvsRecordingSwitch, sleep: (ms: number) => Promise<void>): Promise<boolean> {
  if (!await lvs.set(channelArn, false)) return false;
  for (let i = 0; i < STOP_CHECKS; i++) {
    if (await lvs.isRecording(channelArn) === false) return true;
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
 * Apply the BFF's answer, which reached this service at `decidedAt`, to the
 * live interview call `lobbyName` / `sessionId`. Never throws.
 */
export async function applyInterviewDecision(
  lobbyName: string, sessionId: string, decision: InterviewRecordingDecision, decidedAt: number, deps: LiveDeps,
): Promise<ApplyResult> {
  const lvs = deps.lvs ?? httpLvsRecording;
  const sleep = deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  try {
    for (let race = 0; race < MAX_RACES; race++) {
      const row = await deps.store.getSession(lobbyName, sessionId);
      if (!row || row.status !== 'active' || !isInterviewRecordingLobby(row.documentId) || !BFF_ANSWERS.has(decision.reason)) {
        return { recording: row?.recording, ok: true };
      }
      const held = row.recording;
      const heldAt = held?.decidedAt ?? null;
      if (heldAt !== null && heldAt > decidedAt) return { recording: held, ok: true }; // a newer answer is already applied
      const switchable = held?.switchable === true;
      const unknown = held?.reason === 'interview-decision-unknown';

      if (decision.enabled) {
        if (!switchable) return { recording: held, ok: true }; // LVS holds no profile for it: never start
        const next: VideoSessionRecordingDecision = {
          enabled: true, transcribe: held!.lvsProfile === 'hangout' && decision.transcribe, reason: 'interview-consented',
          switchable: true, ...(held!.lvsProfile ? { lvsProfile: held!.lvsProfile } : {}), decidedAt,
        };
        if (!await deps.store.setRecordingDecision(lobbyName, sessionId, next, { decidedAt: heldAt })) continue;
        if (await lvs.set(row.channelArn, true)) {
          log.info({ sessionId }, 'interview recording switched on mid-call on the BFF\'s yes');
          return { recording: next, ok: true };
        }
        // LVS did not take it. A 503 may still have saved `enabled: true`, so
        // switch it off again, then put the row back (only if ours is still
        // the newest; a newer answer has already decided otherwise).
        const cleared = await stopAndConfirm(row.channelArn, lvs, sleep);
        if (!cleared) log.error({ sessionId }, 'interview recording switch failed and LVS could not be confirmed off');
        const back: VideoSessionRecordingDecision = held ?? { enabled: false, reason: 'interview-consent-missing' };
        await deps.store.setRecordingDecision(lobbyName, sessionId, back, { decidedAt });
        return { recording: back, ok: false };
      }

      const next: VideoSessionRecordingDecision = {
        enabled: false, transcribe: false, reason: decision.reason,
        ...(switchable ? { switchable: true } : {}), ...(held?.lvsProfile ? { lvsProfile: held.lvsProfile } : {}), decidedAt,
      };
      if (!await deps.store.setRecordingDecision(lobbyName, sessionId, next, { decidedAt: heldAt })) continue;
      if (!switchable && !unknown) return { recording: next, ok: true }; // LVS has nothing to switch
      // Every no on a row LVS could be recording switches LVS off, whatever the row said.
      const stopped = await stopAndConfirm(row.channelArn, lvs, sleep);
      if (!stopped) log.error({ sessionId, reason: decision.reason }, 'interview recording not confirmed stopped on the BFF\'s no');
      else if (held?.enabled) log.info({ sessionId, reason: decision.reason }, 'interview recording switched off mid-call on the BFF\'s no');
      return { recording: next, ok: stopped };
    }
    const now = await deps.store.getSession(lobbyName, sessionId);
    return { recording: now?.recording, ok: true }; // newer answers kept winning the row: they decide
  } catch (err) {
    log.warn({ sessionId, reason: err instanceof Error ? err.name : 'error' }, 'interview decision not applied');
    return { recording: undefined, ok: false };
  }
}
