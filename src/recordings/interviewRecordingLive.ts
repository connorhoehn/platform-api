// platform-api/src/recordings/interviewRecordingLive.ts
//
// An interview's call re-decided while it runs. The BFF's recording decision
// (recordings/interviewRecording.ts) is first asked when the session is made,
// and the panel's lead normally starts the call before the candidate has
// answered the consent questions: that first answer is
// `interview-consent-missing`, and before this module nothing ever asked
// again, so the interview was never recorded.
//
// Now a call made while the decision could still turn to yes (consent not yet
// answered, or the BFF not reachable) is created in LVS with a switched-off
// per-person recording configuration (`dm`'s shape: per-person audio, no
// transcript) and its row is stamped `canStartLater`. The decision is asked
// again
//   - when someone finds the live call to join it (POST /api/video/sessions,
//     findOrCreate hit), with that person's own bearer; the candidate joins
//     right after answering, so this is the usual moment; and
//   - when the BFF says the answers changed (POST /internal/recordings/
//     interview-decision, service-signed), for a candidate who answers while
//     already in the call.
// Only the BFF's own 200 answer changes anything:
//   - yes, on a row that can start later: LVS's recording is switched on
//     (PUT /api/channels/:arn/recording-config { enabled: true }); LVS then
//     records every producer already in the call and each one that joins.
//     The row says `transcribe: false`: LVS keeps the profile the call was
//     made with, so a recording started mid-call has no transcript (and the
//     call no captions) even when the transcript was consented.
//   - no, on a row that records (or whose configuration is unknown): LVS's
//     recording is switched off and the row says why.
//   - no, on a row still waiting: the row takes the final reason.
// A refusal or an unreachable BFF changes nothing: nothing starts without a
// yes, and a recording the BFF consented to is not stopped by a blip.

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

/** Is this row's decision waiting on the BFF, with LVS ready to start recording? */
export function awaitsInterviewDecision(row: Pick<VideoSessionRecord, 'documentId' | 'recording'> | null | undefined): boolean {
  return !!row && isInterviewRecordingLobby(row.documentId) && row.recording?.enabled !== true
    && row.recording?.canStartLater === true && isOpenInterviewDecision(row.recording?.reason);
}

/**
 * The decision as the client sees it: `pending: true` while the call may
 * still start recording, so the call chrome knows to look again
 * (GET /api/video/sessions/:id/recording).
 */
export function decisionForClient(recording: VideoSessionRecordingDecision | undefined | null):
  { enabled: boolean; reason: string; transcribe?: boolean; pending?: true } | undefined {
  if (!recording) return undefined;
  const { canStartLater, ...rest } = recording;
  return canStartLater === true && rest.enabled !== true && isOpenInterviewDecision(rest.reason) ? { ...rest, pending: true } : rest;
}

export interface LiveDeps {
  store: Pick<VideoSessionStore, 'setRecordingDecision'>;
  /** Switch LVS's recording for a channel; true when LVS took it. */
  setLvsRecording?: (channelArn: string, enabled: boolean) => Promise<boolean>;
}

/** PUT LVS `/api/channels/:arn/recording-config { enabled }` with the admin token. Never throws. */
export async function setLvsRecording(channelArn: string, enabled: boolean): Promise<boolean> {
  if (!VIDEO_API_URL || !channelArn) return false;
  try {
    const res = await callSfu(`${VIDEO_API_URL}/api/channels/${encodeURIComponent(channelArn)}/recording-config`, {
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
}

/**
 * Apply a fresh BFF decision to a live interview call's row. Returns the
 * row's decision afterwards (unchanged when nothing applied). Never throws.
 */
export async function applyInterviewDecision(
  row: VideoSessionRecord, decision: InterviewRecordingDecision, deps: LiveDeps,
): Promise<VideoSessionRecordingDecision | undefined> {
  const current = row.recording;
  if (!isInterviewRecordingLobby(row.documentId) || row.status !== 'active' || !BFF_ANSWERS.has(decision.reason)) return current;
  const toggle = deps.setLvsRecording ?? setLvsRecording;
  const write = async (next: VideoSessionRecordingDecision): Promise<VideoSessionRecordingDecision | undefined> => {
    try {
      const saved = await deps.store.setRecordingDecision(row.documentId, row.sessionId, next);
      return saved?.recording ?? next;
    } catch (err) {
      log.warn({ sessionId: row.sessionId, reason: err instanceof Error ? err.name : 'error' }, 'recording decision not saved');
      return next;
    }
  };

  if (decision.enabled) {
    if (current?.enabled === true || !awaitsInterviewDecision(row)) return current;
    if (!await toggle(row.channelArn, true)) return current;
    log.info({ sessionId: row.sessionId }, 'interview recording started mid-call on the BFF\'s yes');
    return write({ enabled: true, transcribe: false, reason: 'interview-consented', canStartLater: true });
  }

  // A no. Stop whatever may be recording; a waiting row only takes the reason.
  if (current?.enabled === true || current?.reason === 'interview-decision-unknown') {
    if (!await toggle(row.channelArn, false)) {
      log.error({ sessionId: row.sessionId }, 'interview recording could not be stopped on the BFF\'s no');
      return current;
    }
    log.info({ sessionId: row.sessionId, reason: decision.reason }, 'interview recording stopped mid-call on the BFF\'s no');
    return write({ enabled: false, transcribe: false, reason: decision.reason, ...(current?.canStartLater ? { canStartLater: true } : {}) });
  }
  if (awaitsInterviewDecision(row) && decision.reason !== current?.reason) {
    return write({ enabled: false, transcribe: false, reason: decision.reason, ...(isOpenInterviewDecision(decision.reason) ? { canStartLater: true } : {}) });
  }
  return current;
}
