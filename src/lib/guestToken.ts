// platform-api/src/lib/guestToken.ts
//
// An interview guest's realtime token (the interviews tenant's candidate,
// minted by the OrgIQ BFF from an invite link). It verifies exactly like a
// staff realtime token — same secret, issuer, audience and kind — and carries:
//
//   sub      `guest:<inviteId>` (never an app user id)
//   org      `interviews` (the tenant whose call it joins; not a grant)
//   tenants  [] (no tenant grant anywhere)
//   role     `interview-guest`
//   guest    { interviewId, inviteId }
//
// A guest is an identity for ONE thing: creating or joining the video session
// of the lobby `interviews:interview:<its interviewId>`. Everything else is
// refused — by default, where authentication attaches the caller
// (middleware/auth.ts), so a route added later is refused without anyone
// remembering. The few video-session routes below are opened explicitly, and
// only for that one lobby; on them the BFF's answers (lobby access, and the
// call seat on call-binding) are still asked every time (lib/lobbyAccess.ts,
// lib/callSeatAuthority.ts), and lobbyAccess checks the interview id again.
//
// The one test for "is this a guest" is `isGuestClaims`: the `guest` claim is
// present OR the role is `interview-guest` OR the subject is `guest:<…>`. Any
// one marks a guest, so a malformed guest token (a role without the claim, a
// claim without an interview id, a guest subject with neither) is still a
// guest — one with no lobby, so refused everywhere. The subject alone is what
// a path without a token carries: the gateway's signed on-behalf-of envelope
// (middleware/serviceOnBehalfOf.ts, routes/internal-pipeline-access.ts) names
// only `userId`, and a candidate's socket names `guest:<inviteId>`.

export const GUEST_ROLE = 'interview-guest';
export const GUEST_TENANT = 'interviews';
/** Every guest subject starts with this; no app user id does. */
export const GUEST_SUBJECT_PREFIX = 'guest:';

/** Is this subject (a token's `sub`, an on-behalf-of `userId`) a guest's? */
export function isGuestSubject(sub: unknown): boolean {
  return typeof sub === 'string' && sub.startsWith(GUEST_SUBJECT_PREFIX);
}

/** The guest's one lobby: `interviews:interview:<interviewId>`. */
export function guestLobbyName(interviewId: string): string {
  return `${GUEST_TENANT}:interview:${interviewId}`;
}

/** Does this token payload (or principal) belong to a guest? The only such test. */
export function isGuestClaims(claims: Record<string, unknown> | null | undefined): boolean {
  if (!claims) return false;
  return (claims.guest !== undefined && claims.guest !== null) || claims.role === GUEST_ROLE || isGuestSubject(claims.sub);
}

const ID = /^[A-Za-z0-9_-]{1,128}$/;

/**
 * The interview a guest token names, or '' when the claim is absent or
 * malformed (then the guest has no lobby and every route refuses it).
 */
export function guestInterviewId(claims: Record<string, unknown>): string {
  const g = claims.guest;
  if (!g || typeof g !== 'object') return '';
  const id = (g as { interviewId?: unknown }).interviewId;
  return typeof id === 'string' && ID.test(id) ? id : '';
}

/**
 * The routes a guest may reach, exactly: POST only, under /api/video, each
 * with `body.lobbyName` naming the guest's own lobby (and `body.documentId`,
 * when present, naming that same lobby). `end` is NOT here: its
 * starter clause would let a guest who opened the call clear someone else's
 * entry, and the gateway's leave report reaps a guest who closes the tab.
 */
export const GUEST_OPEN_ROUTES: ReadonlyArray<{ method: 'POST'; path: string; pattern: RegExp }> = [
  { method: 'POST', path: '/api/video/sessions', pattern: /^\/api\/video\/sessions\/?$/ },
  { method: 'POST', path: '/api/video/sessions/:sessionId/join', pattern: /^\/api\/video\/sessions\/[^/]+\/join\/?$/ },
  { method: 'POST', path: '/api/video/sessions/:sessionId/call-binding', pattern: /^\/api\/video\/sessions\/[^/]+\/call-binding\/?$/ },
  { method: 'POST', path: '/api/video/sessions/:sessionId/refresh-token', pattern: /^\/api\/video\/sessions\/[^/]+\/refresh-token\/?$/ },
];

export interface GuestScopeRequest {
  method: string;
  originalUrl?: string;
  url?: string;
  body?: unknown;
  user?: { guest?: { interviewId: string }; [claim: string]: unknown } | undefined;
}

/**
 * May this request go on? true for every non-guest caller (nothing about
 * staff changes); for a guest, only an open route naming its own lobby.
 */
export function guestMayReach(req: GuestScopeRequest): boolean {
  const guest = req.user?.guest;
  if (!guest) return true;
  if (!guest.interviewId) return false;
  const path = (req.originalUrl ?? req.url ?? '').split('?')[0];
  const method = req.method.toUpperCase();
  if (!GUEST_OPEN_ROUTES.some((r) => r.method === method && r.pattern.test(path))) return false;
  const body = req.body as { lobbyName?: unknown; documentId?: unknown; kind?: unknown; documentIds?: unknown } | undefined;
  if (!body || typeof body !== 'object') return false;
  const own = guestLobbyName(guest.interviewId);
  // The video routes read `lobbyName ?? documentId`. The guest must name its
  // lobby as `lobbyName`; `documentId` (the call hooks still send it as a
  // back-compat alias of the lobby) is allowed only as that same string, so
  // every lobby-naming field names the one lobby and nothing else.
  if (body.lobbyName !== own) return false;
  if (body.documentId !== undefined && body.documentId !== own) return false;
  // A document review's fields name documents (POST /sessions adopts them onto
  // a call row that has none). A guest's call is never a document review.
  if (body.kind !== undefined || body.documentIds !== undefined) return false;
  return true;
}
