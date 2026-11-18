// routes/internal-recordings.ts
//
// POST /internal/recordings/erase { lobbyName }
// POST /internal/recordings/interview-decision
//   { purpose: 'interview-decision', lobbyName, record, transcribe, reason, decisionVersion }
//   (the BFF's recording answer changed during a live call; see the route)
// Each body names its route in `purpose` (erase: 'recording-erase', or absent
// for the BFF already deployed), so a signed body does not replay elsewhere.
//
// The OrgIQ BFF erases an interview's recordings: when the interview's media
// period runs out, and when a candidate asks for their media to be deleted.
// Only `interviews:interview:<id>` lobbies (anything else is 400): this is not
// a general delete. Service-signed like /internal/video-sessions/* (the same
// `SERVICE_AUTH_HEADER` envelope over the body, `verifyEnvelope`, 30-second
// window); the caller is the BFF, which signs as `aws-agentcore`
// (RECORDING_ERASE_SERVICE_IDS overrides, comma list).
//
// For every recording of that lobby it removes:
//   - every share link pointing at it (none should exist: the family is
//     refused share links, but a link minted before that rule still goes);
//   - the recording row with its participant fan-out rows, which is where
//     this service keeps the transcript (`transcriptJson`), the summary and
//     the thumbnail and media pointers. Nothing here can find, list or mint a
//     playback token for it afterwards.
// It answers `{ erased: <recordings removed> }`; a repeat finds nothing and
// answers `{ erased: 0 }`.
//
// What this service does NOT hold, and so cannot erase: the media files in
// the media server's (LVS) storage, which no route of this service deletes
// (DELETE /api/recordings/:id leaves them to LVS's own retention sweep), and
// a transcript a worker wrote to blob storage under a `transcriptKey` other
// than `inline`. Live captions are not stored here (they are a Redis channel).

import { Router, type Request, type Response } from 'express';
import { SERVICE_AUTH_HEADER, verifyEnvelope } from '@connorhoehn/service-runtime';
import { ScanCommand, DeleteCommand } from '@aws-sdk/lib-dynamodb';
import { callRecordingRepo } from '../repositories';
import { docClient } from '../lib/aws-clients';
import { tableName } from '../lib/ddb-table-name';
import { decisionFromBffAnswer, interviewIdOfLobby } from '../recordings/interviewRecording';
import { applyInterviewDecision, decisionForClient, type LiveDeps } from '../recordings/interviewRecordingLive';
import { videoSessionRepo } from '../repositories';
import type { VideoSessionStore } from '../repositories/VideoSessionStore';
import log from '../lib/logger';

export const RECORDING_ERASE_DEFAULT_SERVICE = 'aws-agentcore';
const MAX_PAGES = 1_000;

export function recordingEraseServices(env: NodeJS.ProcessEnv = process.env): string[] {
  const raw = (env.RECORDING_ERASE_SERVICE_IDS ?? '').trim();
  return (raw ? raw.split(',') : [RECORDING_ERASE_DEFAULT_SERVICE]).map((s) => s.trim()).filter(Boolean);
}

function authenticated(req: Request, res: Response): boolean {
  const secret = process.env.SERVICE_AUTH_SECRET?.trim();
  const header = req.header(SERVICE_AUTH_HEADER);
  if (!secret || !header) {
    res.status(401).json({ error: 'SERVICE_AUTH_REQUIRED' });
    return false;
  }
  const result = verifyEnvelope(header, {
    secret,
    allowedServices: recordingEraseServices(),
    payload: req.body as object,
    ttlSec: 30,
    toleranceSec: 5,
  });
  if (!result.ok) {
    res.status(401).json({ error: 'SERVICE_AUTH_INVALID', reason: result.reason });
    return false;
  }
  return true;
}

export interface RecordingEraseStore {
  /** Every recording of the lobby: `{ callId, recordingId }`. */
  listByLobby(lobbyName: string): Promise<Array<{ callId: string; recordingId: string }>>;
  /** Remove every share link of this recording; how many went. */
  deleteShareLinks(recordingId: string): Promise<number>;
  /** Remove the recording row and its fan-out rows. */
  deleteRecording(callId: string, recordingId: string): Promise<void>;
}

const SHARE_LINKS_TABLE = tableName('video-recording-share-links');

export const ddbRecordingEraseStore: RecordingEraseStore = {
  async listByLobby(lobbyName) {
    const out: Array<{ callId: string; recordingId: string }> = [];
    let cursor: string | undefined;
    for (let page = 0; page < MAX_PAGES; page += 1) {
      const { items, cursor: next } = await callRecordingRepo.listByLobbyName(lobbyName, 100, cursor);
      for (const row of items) {
        if (row.recordingId && row.callId) out.push({ callId: row.callId, recordingId: row.recordingId });
      }
      if (!next || next === cursor) return out;
      cursor = next;
    }
    throw new Error('recording listing did not end');
  },
  async deleteShareLinks(recordingId) {
    let removed = 0;
    let start: Record<string, unknown> | undefined;
    for (let page = 0; page < MAX_PAGES; page += 1) {
      const out = await docClient.send(new ScanCommand({
        TableName: SHARE_LINKS_TABLE, ConsistentRead: true,
        FilterExpression: 'recordingId = :r', ExpressionAttributeValues: { ':r': recordingId },
        ProjectionExpression: 'shareToken',
        ...(start ? { ExclusiveStartKey: start } : {}),
      }));
      for (const item of out.Items ?? []) {
        const shareToken = (item as { shareToken?: unknown }).shareToken;
        if (typeof shareToken !== 'string') continue;
        await docClient.send(new DeleteCommand({ TableName: SHARE_LINKS_TABLE, Key: { shareToken } }));
        removed += 1;
      }
      start = out.LastEvaluatedKey;
      if (!start) return removed;
    }
    throw new Error('share link scan did not end');
  },
  deleteRecording: (callId, recordingId) => callRecordingRepo.deleteRecording(callId, recordingId),
};

/** What POST /interview-decision reads and writes. */
export interface InterviewDecisionDeps {
  sessions: Pick<VideoSessionStore, 'findActiveByLobbyName' | 'getSession' | 'setRecordingDecision'>;
  lvs?: LiveDeps['lvs'];
  sleep?: LiveDeps['sleep'];
}

/**
 * Each signed body names the route it is for, so an envelope captured on one
 * route does not replay on the other within its window (the envelope signs
 * the body, not the path). `interview-decision` must carry its purpose;
 * `erase` takes its own purpose or, for the BFF already deployed, none.
 */
export const INTERVIEW_DECISION_PURPOSE = 'interview-decision';
export const RECORDING_ERASE_PURPOSE = 'recording-erase';

export function createInternalRecordingsRouter(
  store: RecordingEraseStore = ddbRecordingEraseStore,
  live: InterviewDecisionDeps = { sessions: videoSessionRepo },
): Router {
  const router = Router();

  // The BFF's answer changed while the interview's call may be live (the
  // candidate answered the consent questions from inside the call). Body is
  // the BFF's own D2 answer for the lobby plus this route's purpose:
  // { purpose: 'interview-decision', lobbyName, record, transcribe, reason,
  //   decisionVersion }. Applied to the live call as an asked answer is
  // (recordings/interviewRecordingLive.ts), in the BFF's version order (a
  // retried or replayed older answer changes nothing): a yes
  // switches recording on only on a call LVS holds a profile for; a no
  // switches it off. 200 `{ applied, sessionId, recording }`; no live call is
  // `{ applied: false }`; a switch LVS did not take (or a stop it did not
  // confirm) is 503, and the BFF tries again.
  router.post('/interview-decision', async (req: Request, res: Response): Promise<void> => {
    if (!authenticated(req, res)) return;
    const body = (req.body ?? {}) as Record<string, unknown>;
    if (body.purpose !== INTERVIEW_DECISION_PURPOSE) { res.status(400).json({ error: `purpose must be '${INTERVIEW_DECISION_PURPOSE}'` }); return; }
    const lobbyName = body.lobbyName;
    if (!interviewIdOfLobby(lobbyName)) { res.status(400).json({ error: 'lobbyName must be an interviews:interview:<id> lobby' }); return; }
    if (typeof body.record !== 'boolean') { res.status(400).json({ error: 'record must be a boolean' }); return; }
    try {
      const row = await live.sessions.findActiveByLobbyName(lobbyName as string);
      if (!row) { res.status(200).json({ applied: false }); return; }
      const out = await applyInterviewDecision(lobbyName as string, row.sessionId, decisionFromBffAnswer(body), {
        store: live.sessions, ...(live.lvs ? { lvs: live.lvs } : {}), ...(live.sleep ? { sleep: live.sleep } : {}),
      });
      const recording = decisionForClient(out.recording) ?? null;
      if (!out.ok) { res.status(503).json({ error: 'recording not switched', sessionId: row.sessionId, recording }); return; }
      res.status(200).json({ applied: true, sessionId: row.sessionId, recording });
    } catch (err) {
      log.error({ reason: err instanceof Error ? err.message : String(err) }, '[internal-recordings] interview decision not applied');
      res.status(500).json({ error: 'decision not applied' });
    }
  });

  router.post('/erase', async (req: Request, res: Response): Promise<void> => {
    if (!authenticated(req, res)) return;
    const purpose = (req.body as { purpose?: unknown } | undefined)?.purpose;
    if (purpose !== undefined && purpose !== RECORDING_ERASE_PURPOSE) { res.status(400).json({ error: `purpose must be '${RECORDING_ERASE_PURPOSE}' or absent` }); return; }
    const lobbyName = (req.body as { lobbyName?: unknown } | undefined)?.lobbyName;
    const interviewId = interviewIdOfLobby(lobbyName);
    if (!interviewId) { res.status(400).json({ error: 'lobbyName must be an interviews:interview:<id> lobby' }); return; }
    const lobby = lobbyName as string;
    try {
      const recordings = await store.listByLobby(lobby);
      let erased = 0;
      let shareLinks = 0;
      for (const rec of recordings) {
        // Share links first: a link must never outlive the row it points at.
        shareLinks += await store.deleteShareLinks(rec.recordingId);
        await store.deleteRecording(rec.callId, rec.recordingId);
        erased += 1;
      }
      log.info({ interviewId, erased, shareLinks }, '[internal-recordings] interview recordings erased');
      res.status(200).json({ erased });
    } catch (err) {
      // A partial erase is safe to repeat: what is gone stays gone, the rest
      // is found again by the next call.
      log.error({ interviewId, reason: err instanceof Error ? err.message : String(err) }, '[internal-recordings] erase failed');
      res.status(500).json({ error: 'erase failed' });
    }
  });

  return router;
}

export const internalRecordingsRouter = createInternalRecordingsRouter();
