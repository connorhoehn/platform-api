// An interview's call (the interviews tenant's lobby family
// `interviews:interview:<id>`) is recorded, transcribed and played back only
// on the OrgIQ BFF's word, because only the BFF holds the candidate's consent
// answers and knows who the interview's panel is.
//
//   Does this call record?           POST <lobby authority base>/recording-decision
//     asked when the session is made, with the creating caller's own bearer,
//     and again while the answer may still turn to yes (consent not answered
//     yet) each time someone finds the live call to join it, with theirs
//     (recordings/interviewRecordingLive.ts); 200 `{ record, transcribe, reason }`. `record === true` in a 200
//     is the only yes, and `transcribe === true` in a 200 the only yes for the
//     transcript and live captions. Whatever the client sent in
//     `recordingConfiguration` is ignored for this family.
//   May this person list or play it? POST <lobby authority base>/recording-access
//     asked on every read of an interview's recording, with the caller's own
//     bearer; 200 `{ allowed: true }` is the only yes. Being a participant of
//     the call is neither needed nor enough: the panel side of an interview is
//     the BFF's answer (its lead, its panel, a recruiter, the opening's hiring
//     manager), and the candidate is never on it.
//
// Both fail closed, as `askLobbyAuthority` does: no URL configured, a refusal,
// a 5xx, a timeout, an oversized or malformed body — the call is not recorded
// and the recording is not played. Neither function throws.
//
// Share links do not exist for this family: minting one is refused and an
// existing one does not play (routes/recordings.ts).

import { withContext } from '../lib/logger';
import { lobbyAuthorityUrl, LOBBY_AUTHORITY_TIMEOUT_MS } from '../lib/lobbyAuthority';

const log = withContext({ component: 'interview-recording' });

/** The family's prefix. Every lobby under it is treated as an interview's. */
export const INTERVIEW_LOBBY_PREFIX = 'interviews:';

const INTERVIEW_LOBBY = /^interviews:interview:([A-Za-z0-9_-]{1,128})$/;

/**
 * Does this stored lobby name belong to an interview? The one test every
 * recording rule of the family uses. Deliberately the whole `interviews:`
 * prefix, not only the well-formed `interviews:interview:<id>`: a malformed
 * name in the family is still refused a share link and still needs the BFF.
 */
export function isInterviewRecordingLobby(lobbyName: unknown): boolean {
  return typeof lobbyName === 'string' && lobbyName.startsWith(INTERVIEW_LOBBY_PREFIX);
}

/** `interviews:interview:<id>` → `<id>`; '' for anything else. */
export function interviewIdOfLobby(lobbyName: unknown): string {
  if (typeof lobbyName !== 'string') return '';
  const m = INTERVIEW_LOBBY.exec(lobbyName);
  return m ? m[1] : '';
}

/**
 * The closed vocabulary of an interview call's recording reason.
 *   interview-consented             the BFF said record
 *   interview-recording-declined    the candidate answered no to recording
 *   interview-consent-missing       no stored answers yet
 *   interview-not-open              the interview is not open for a call
 *   interview-not-consented         a 200 that did not say record, with no
 *                                   reason this service knows
 *   interview-refused               the BFF refused the asking caller (403)
 *   interview-authority-unavailable the BFF could not be asked or answered
 *                                   anything else (unset URL, 401, 404, 5xx,
 *                                   timeout, malformed body)
 *   interview-decision-unknown      LVS reused a call that had no session row
 *                                   here: LVS keeps the configuration the call
 *                                   was made with and does not report it, so
 *                                   no decision (and no transcript, so no
 *                                   captions) is claimed for it
 */
export type InterviewRecordingReason =
  | 'interview-consented'
  | 'interview-recording-declined'
  | 'interview-consent-missing'
  | 'interview-not-open'
  | 'interview-not-consented'
  | 'interview-refused'
  | 'interview-authority-unavailable'
  | 'interview-decision-unknown';

export const INTERVIEW_RECORDING_REASONS: ReadonlySet<string> = new Set<InterviewRecordingReason>([
  'interview-consented', 'interview-recording-declined', 'interview-consent-missing', 'interview-not-open',
  'interview-not-consented', 'interview-refused', 'interview-authority-unavailable', 'interview-decision-unknown',
]);

/** The no answers that may still turn to yes while the call runs. */
const MAY_STILL_RECORD: ReadonlySet<string> = new Set(['interview-consent-missing', 'interview-authority-unavailable']);

/** May this decision still turn to yes during the call? */
export function isOpenInterviewDecision(reason: unknown): boolean {
  return typeof reason === 'string' && MAY_STILL_RECORD.has(reason);
}

/** The reasons the BFF itself may send in a 200 (contract D2). */
const BFF_NO_REASONS: ReadonlySet<string> = new Set([
  'interview-recording-declined', 'interview-consent-missing', 'interview-not-open',
]);

export function isInterviewRecordingReason(value: unknown): value is InterviewRecordingReason {
  return typeof value === 'string' && INTERVIEW_RECORDING_REASONS.has(value);
}

export interface InterviewRecordingDecision {
  enabled: boolean;
  /** The transcript with the recording and live captions. */
  transcribe: boolean;
  reason: InterviewRecordingReason;
  /**
   * The BFF's `decisionVersion` (its consent row's version: a monotonic
   * integer or an updatedAt in ms). The BFF owns the order of its answers;
   * an answer without one (an older BFF) is version 0.
   */
  version?: number;
}

/** A body's `decisionVersion` as a version; 0 when absent or not a non-negative finite number. */
export function decisionVersionOf(raw: unknown): number {
  return typeof raw === 'number' && Number.isFinite(raw) && raw >= 0 ? raw : 0;
}

/**
 * The row's decision when LVS reports it reused an interview's call that has
 * no session row here (the row was lost, or never written). Whatever the BFF
 * answers now is not what LVS is running, so nothing is claimed, and captions
 * (which need `transcribe === true`) stay off.
 */
export const INTERVIEW_DECISION_UNKNOWN: InterviewRecordingDecision = Object.freeze({
  enabled: false, transcribe: false, reason: 'interview-decision-unknown',
}) as InterviewRecordingDecision;

/** A sibling of the lobby authority's URL: `…/lobby-access` → `…/<route>`. '' when it cannot be derived. */
export function lobbyAuthoritySiblingUrl(route: 'recording-decision' | 'recording-access', lobbyUrl = lobbyAuthorityUrl()): string {
  try {
    const url = new URL(lobbyUrl);
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash
      || !url.pathname.endsWith('/lobby-access')) return '';
    url.pathname = url.pathname.slice(0, -'/lobby-access'.length) + `/${route}`;
    return url.toString();
  } catch { return ''; }
}

const MAX_BODY_BYTES = 8_192;

interface AskOptions { url?: string; fetchImpl?: typeof fetch; timeoutMs?: number }

type Answer = { status: number; body: Record<string, unknown> | null } | { status: 'unreachable' };

async function ask(route: 'recording-decision' | 'recording-access', bearer: string, lobbyName: string, opts: AskOptions): Promise<Answer> {
  const url = opts.url ?? lobbyAuthoritySiblingUrl(route);
  if (!url || !bearer || !lobbyName) return { status: 'unreachable' };
  const doFetch = opts.fetchImpl ?? fetch;
  try {
    const res = await doFetch(url, {
      method: 'POST',
      redirect: 'error',
      headers: { authorization: `Bearer ${bearer}`, 'content-type': 'application/json', accept: 'application/json' },
      body: JSON.stringify({ lobbyName }),
      signal: AbortSignal.timeout(opts.timeoutMs ?? LOBBY_AUTHORITY_TIMEOUT_MS),
    });
    if (res.status !== 200) return { status: res.status, body: null };
    if (!res.body) return { status: 'unreachable' };
    const reader = res.body.getReader(); const chunks: Uint8Array[] = []; let size = 0;
    try {
      for (;;) {
        const part = await reader.read(); if (part.done) break;
        size += part.value.byteLength;
        if (size > MAX_BODY_BYTES) { await reader.cancel(); return { status: 'unreachable' }; }
        chunks.push(part.value);
      }
    } finally { reader.releaseLock(); }
    const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8')) as unknown;
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return { status: 'unreachable' };
    return { status: 200, body: parsed as Record<string, unknown> };
  } catch (err) {
    log.warn({ route, reason: err instanceof Error ? err.name : 'error' }, 'interview recording authority unreachable — refused');
    return { status: 'unreachable' };
  }
}

/**
 * The BFF's D2 answer body `{ record, transcribe, reason, decisionVersion }` as a decision:
 * `record === true` is the only yes; a no keeps the BFF's reason when it is
 * one this service knows. Used for an asked answer and a pushed one
 * (POST /internal/recordings/interview-decision).
 */
export function decisionFromBffAnswer(body: Record<string, unknown>): InterviewRecordingDecision {
  const transcribe = body.transcribe === true;
  // Present only when the BFF sent one; absent reads as version 0.
  const v = body.decisionVersion === undefined ? {} : { version: decisionVersionOf(body.decisionVersion) };
  if (body.record === true) return { enabled: true, transcribe, reason: 'interview-consented', ...v };
  const said = body.reason;
  return { enabled: false, transcribe, reason: typeof said === 'string' && BFF_NO_REASONS.has(said) ? said as InterviewRecordingReason : 'interview-not-consented', ...v };
}

/**
 * Does this interview's call record, and is it transcribed? Asked when the
 * session is made, with the creating caller's bearer, and again by a joiner
 * while the call's answer is still open. Never throws.
 */
export async function askInterviewRecordingDecision(bearer: string, lobbyName: string, opts: AskOptions = {}): Promise<InterviewRecordingDecision> {
  const answer = await ask('recording-decision', bearer, lobbyName, opts);
  if (answer.status === 200 && answer.body) return decisionFromBffAnswer(answer.body);
  if (answer.status === 403) return { enabled: false, transcribe: false, reason: 'interview-refused' };
  if (answer.status !== 'unreachable') log.warn({ status: answer.status }, 'interview recording decision refused (non-403)');
  return { enabled: false, transcribe: false, reason: 'interview-authority-unavailable' };
}

/**
 * May the bearer list, play or read this interview's recording? Asked every
 * time; nothing cached. Never throws: anything but a 200 `{ allowed: true }`
 * is no.
 */
export async function askInterviewRecordingAccess(bearer: string, lobbyName: string, opts: AskOptions = {}): Promise<boolean> {
  const answer = await ask('recording-access', bearer, lobbyName, opts);
  if (answer.status === 200) return answer.body?.allowed === true;
  if (answer.status !== 403 && answer.status !== 'unreachable') log.warn({ status: answer.status }, 'interview recording access refused (non-403)');
  return false;
}

/**
 * The LVS recording configuration for an interview's call: decided by the BFF
 * alone, never by the client. Per-person audio with the transcript when both
 * are consented (`hangout`), per-person audio without it when only the
 * recording is (`dm`'s shape), nothing otherwise. A no that may still turn to
 * yes during the call (consent not answered yet, the BFF not reachable) gets
 * `dm`'s shape switched OFF, so the BFF's later yes can switch it on without
 * LVS ever recording before then (recordings/interviewRecordingLive.ts); LVS
 * cannot change a running call's profile, so that recording has no transcript.
 */
export function interviewRecordingConfiguration(decision: InterviewRecordingDecision): {
  enabled: boolean; destination: 'local'; recordingProfile: 'hangout' | 'dm' | 'none'; transcribe: boolean;
} {
  if (!decision.enabled && isOpenInterviewDecision(decision.reason)) return { enabled: false, destination: 'local', recordingProfile: 'dm', transcribe: false };
  if (!decision.enabled) return { enabled: false, destination: 'local', recordingProfile: 'none', transcribe: false };
  return decision.transcribe
    ? { enabled: true, destination: 'local', recordingProfile: 'hangout', transcribe: true }
    : { enabled: true, destination: 'local', recordingProfile: 'dm', transcribe: false };
}

/** The caller's bearer, as the BFF needs it forwarded; '' when absent. */
export function bearerOf(headers: { authorization?: string | string[] | undefined }): string {
  const raw = headers.authorization;
  const value = Array.isArray(raw) ? raw[0] : raw;
  return value?.startsWith('Bearer ') ? value.slice(7).trim() : '';
}
