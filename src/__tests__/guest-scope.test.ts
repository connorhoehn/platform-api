// Interview guests (lib/guestToken.ts, middleware/auth.ts; interviews tenant
// row I2.2): "a guest token refused outside its video session".
//
// Walks the real Express app (createApp) and, with a guest realtime token
// minted by this repository's own HS256 test signer, calls every route that
// sits behind authentication. Every one refuses (404, code
// guest_out_of_scope) except the open video-session routes naming the
// guest's own lobby. The route list is derived from the router, not written
// by hand, so a route added later is covered without editing this file.
import http from 'http';
import type { AddressInfo } from 'net';
import jwt from 'jsonwebtoken';
import type { NextFunction, Request, Response } from 'express';
import { createApp } from '../app';
import { GUEST_OPEN_ROUTES, guestLobbyName, guestMayReach, isGuestClaims } from '../lib/guestToken';
import { requireAuth, optionalAuth } from '../middleware/auth';

const SECRET = 'guest-scope-test-secret';
const OWN = 'iv-design-1';
const guestClaims = {
  sub: 'guest:inv-1', displayName: 'Candidate', org: 'interviews', tenants: [], role: 'interview-guest',
  tokenKind: 'orgiq-hs256', guest: { interviewId: OWN, inviteId: 'inv-1' },
};
function mint(over: Record<string, unknown> = {}): string {
  const claims: Record<string, unknown> = { ...guestClaims, ...over };
  for (const k of Object.keys(claims)) if (claims[k] === undefined) delete claims[k];
  return jwt.sign(claims, SECRET, { algorithm: 'HS256', issuer: 'orgiq-middleware', audience: 'realtime', expiresIn: 600 });
}

// ---- the walk ----------------------------------------------------------------

interface Walked { method: string; path: string; behindAuth: boolean }

const PARAM = /\(\?:(?:\\\/)?\(\[\^\\?\/\]\+\?\)\)/g;
function mountPath(layer: { regexp?: RegExp & { fast_slash?: boolean }; keys?: Array<{ name: string }> }): string {
  if (!layer.regexp || layer.regexp.fast_slash) return '';
  const keys = (layer.keys ?? []).map((k) => k.name);
  let i = 0;
  const src = layer.regexp.source
    .replace(/^\^/, '')
    .replace(/\\\/\?\(\?=\\\/\|\$\)$/, '')
    .replace(PARAM, (m) => `${m.startsWith('(?:\\/') ? '/' : ''}:${keys[i++] ?? 'p'}`);
  return src.replace(/\\\//g, '/').replace(/\\\./g, '.').replace(/\\-/g, '-');
}

const AUTH_NAMES = new Set(['requireAuth', 'optionalAuth']);
/* eslint-disable @typescript-eslint/no-explicit-any */
function collect(stack: any[], prefix: string, behind: boolean, out: Walked[], opaque: Walked[]): boolean {
  for (const layer of stack) {
    if (layer.route) {
      const own = layer.route.stack.slice(0, -1).some((l: any) => AUTH_NAMES.has(l.handle?.name ?? l.name));
      const methods = Object.keys(layer.route.methods).filter((m) => m !== '_all').map((m) => m.toUpperCase());
      for (const method of methods.length ? methods : ['GET']) out.push({ method, path: `${prefix}${layer.route.path}`, behindAuth: behind || own });
    } else if (layer.handle?.stack) {
      collect(layer.handle.stack, prefix + mountPath(layer), behind, out, opaque);
    } else {
      const name = layer.handle?.name ?? layer.name;
      if (AUTH_NAMES.has(name) && layer.regexp?.fast_slash) behind = true;
      else if (layer.regexp?.fast_slash && prefix && (!name || name === '<anonymous>')) {
        // A lazily built router (`router.use((req, res, next) => built(req, res, next))`): its routes are invisible here.
        opaque.push({ method: 'GET', path: `${prefix}/x`, behindAuth: behind });
      }
    }
  }
  return behind;
}
/* eslint-enable @typescript-eslint/no-explicit-any */

function walkApp(): { routes: Walked[]; opaque: Walked[] } {
  const app = createApp() as unknown as { _router: { stack: unknown[] } };
  const routes: Walked[] = [];
  const opaque: Walked[] = [];
  collect(app._router.stack, '', false, routes, opaque);
  return { routes, opaque };
}

/** A concrete URL for a route path: every `:param` filled, a wildcard given a segment. */
function concrete(path: string): string {
  return path.replace(/:[A-Za-z0-9_]+(\([^)]*\))?\??/g, 'x1').replace(/\*/g, 'x').replace(/\/+/g, '/');
}

const openKey = (method: string, path: string) =>
  GUEST_OPEN_ROUTES.some((r) => r.method === method && r.pattern.test(concrete(path)));

// ---- HTTP ---------------------------------------------------------------------

let server: http.Server;
let base = '';
const saved = { ...process.env };

beforeAll(async () => {
  process.env.REALTIME_JWT_SECRET = SECRET;
  delete process.env.REALTIME_JWT_ISSUER;
  delete process.env.REALTIME_JWT_AUDIENCE;
  delete process.env.SKIP_AUTH;
  delete process.env.LOBBY_AUTHORITY_REQUIRED;
  delete process.env.LOBBY_AUTHORITY_URL; // the BFF is never reachable here: every lobby question says no
  server = createApp().listen(0, '127.0.0.1');
  await new Promise<void>((resolve) => server.once('listening', () => resolve()));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
afterAll(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
  process.env = saved;
});

async function call(method: string, url: string, token: string, body: unknown): Promise<{ status: number; json: { error?: string; code?: string } | null }> {
  const res = await fetch(`${base}${url}`, {
    method,
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    ...(method === 'GET' || method === 'HEAD' ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(10_000),
  });
  const text = await res.text();
  let json: { error?: string; code?: string } | null = null;
  try { json = JSON.parse(text); } catch { /* not JSON */ }
  return { status: res.status, json };
}

const refusedByGuestGate = (r: { status: number; json: { code?: string } | null }) => r.status === 404 && r.json?.code === 'guest_out_of_scope';
// /api/documents/:documentId is guarded by the document-grant policy BEFORE
// requireAuth (Ed25519 grants only): a guest's HS256 bearer never verifies there.
const documentPolicy = (path: string) => path.startsWith('/api/documents/:documentId');

describe('guest scope: the walk', () => {
  const { routes, opaque } = walkApp();
  const behind = routes.filter((r) => r.behindAuth);
  const ownBody = { lobbyName: guestLobbyName(OWN) };

  it('walks the whole app', () => {
    expect(routes.length).toBeGreaterThan(200);
    expect(behind.length).toBeGreaterThan(200);
  });

  it('every open guest route is a real, authenticated route', () => {
    for (const r of GUEST_OPEN_ROUTES) {
      expect([r.path, behind.some((w) => w.method === r.method && w.path === r.path)]).toEqual([r.path, true]);
    }
  });

  it('the only routes not behind authentication are the known public / own-secret mounts', () => {
    const outside = [...new Set(routes.filter((r) => !r.behindAuth).map((r) => r.path.split('/').slice(0, 3).join('/').replace(/\/$/, '')))].sort();
    // health + liveness (public), /internal (loopback or service signature),
    // /hooks (HMAC), /api/admin (ADMIN_TOKEN). A new mount here must be thought about for guests.
    // /internal/recordings (D5's erase): service-signed, a guest's bearer is never read there.
    const known = ['/api/admin', '/api/health', '/health', '/hooks/lvs', '/hooks/pipeline', '/internal/bus-publish-timing', '/internal/metrics', '/internal/pipeline-access', '/internal/recordings', '/internal/video-sessions', '/internal/work-graph', '/livez'];
    expect(outside).toEqual(known);
  });

  it('a guest token is refused on every authenticated route except its own video session', async () => {
    const leaks: string[] = [];
    for (const r of [...behind, ...opaque]) {
      const res = await call(r.method, concrete(r.path), mint(), ownBody);
      if (openKey(r.method, r.path)) {
        if (refusedByGuestGate(res)) leaks.push(`OPEN ROUTE REFUSED ${r.method} ${r.path}`);
        if (res.status < 400) leaks.push(`OPEN ROUTE PASSED WITHOUT THE BFF ${r.method} ${r.path} → ${res.status}`);
      } else if (documentPolicy(r.path) ? res.status < 400 : !refusedByGuestGate(res)) {
        leaks.push(`${r.method} ${r.path} → ${res.status} ${res.json?.code ?? res.json?.error ?? ''}`);
      }
    }
    expect(leaks).toEqual([]);
  }, 120_000);

  it('recordings, playback, share links, captions and transcripts are among the refused routes', async () => {
    // The one exception is the guest's own call's recording STATE (is it
    // recording now, for the consent notice): it reads no recording and is
    // open only for the guest's own lobby, checked like the other open routes.
    const media = behind.filter((r) => /recording|caption|transcript|share|playback/i.test(r.path)
      && !(r.method === 'POST' && r.path === '/api/video/sessions/:sessionId/recording-state'));
    expect(media.length).toBeGreaterThan(5);
    for (const r of media) {
      expect([r.method, r.path, openKey(r.method, r.path)]).toEqual([r.method, r.path, false]);
      const res = await call(r.method, concrete(r.path), mint(), ownBody);
      expect([r.method, r.path, refusedByGuestGate(res)]).toEqual([r.method, r.path, true]);
    }
  }, 60_000);

  it('a staff principal is unchanged on every walked route (the gate passes it)', () => {
    const staff = { sub: 'u-vera', orgId: 'orgiq', tenants: ['orgiq'], authKind: 'orgiq-hs256' as const };
    for (const r of [...routes, ...opaque]) {
      expect(guestMayReach({ method: r.method, originalUrl: concrete(r.path), body: {}, user: staff })).toBe(true);
    }
  });
});

describe('guest scope: the open video-session routes', () => {
  const open = GUEST_OPEN_ROUTES.map((r) => ({ method: r.method, url: concrete(r.path) }));

  it('its own lobby reaches the route; the lobby check then asks the BFF (unreachable here → 404 Session not found or a body error)', async () => {
    for (const r of open) {
      const res = await call(r.method, r.url, mint(), { lobbyName: guestLobbyName(OWN) });
      expect([r.url, refusedByGuestGate(res), res.status >= 400]).toEqual([r.url, false, true]);
    }
  });

  it('each open route takes exactly the keys the call hook sends', async () => {
    const own = guestLobbyName(OWN);
    const sent: Record<string, Record<string, unknown>> = {
      '/api/video/sessions': { lobbyName: own, documentId: own, displayName: 'Candidate', findOrCreate: true, recordingConfiguration: { enabled: false } },
      join: { lobbyName: own, documentId: own, displayName: 'Candidate', clientId: 'c-1' },
      'call-binding': { lobbyName: own, callId: 'call-1', participantId: 'p-1', clientId: 'c-1' },
      'refresh-token': { lobbyName: own, participantId: 'p-1' },
      'recording-state': { lobbyName: own },
    };
    for (const r of open) {
      const body = sent[r.url.split('/').pop() === 'sessions' ? '/api/video/sessions' : r.url.split('/').pop()!];
      expect([r.url, refusedByGuestGate(await call(r.method, r.url, mint(), body))]).toEqual([r.url, false]);
      // One key the route does not take, beside an otherwise good body, is refused.
      expect([r.url, refusedByGuestGate(await call(r.method, r.url, mint(), { ...body, metadata: {} }))]).toEqual([r.url, true]);
    }
  });

  it('its own lobby also named as documentId (the call hooks\' back-compat alias) reaches the route', async () => {
    // call-binding and recording-state take no documentId.
    for (const r of open.filter((x) => !x.url.endsWith('/call-binding') && !x.url.endsWith('/recording-state'))) {
      const res = await call(r.method, r.url, mint(), { lobbyName: guestLobbyName(OWN), documentId: guestLobbyName(OWN) });
      expect([r.url, refusedByGuestGate(res)]).toEqual([r.url, false]);
    }
  });

  it.each([
    ['another interview\'s lobby', { lobbyName: guestLobbyName('iv-other') }],
    ['a non-interviews lobby', { lobbyName: 'orgiq:initiative:p-1' }],
    ['an ad-hoc lobby', { lobbyName: 'global-hangout' }],
    ['a DM lobby', { lobbyName: 'interviews:dm:guest:inv-1:u-vera' }],
    ['its own lobby named as documentId', { documentId: guestLobbyName(OWN) }],
    ['its own lobby plus a documentId', { lobbyName: guestLobbyName(OWN), documentId: 'doc-1' }],
    ['its own lobby plus another interview\'s lobby as documentId', { lobbyName: guestLobbyName(OWN), documentId: guestLobbyName('iv-other') }],
    ['another lobby with its own lobby as documentId', { lobbyName: 'orgiq:initiative:p-1', documentId: guestLobbyName(OWN) }],
    ['its own lobby as a document review', { lobbyName: guestLobbyName(OWN), kind: 'document-review' }],
    ['its own lobby naming documents', { lobbyName: guestLobbyName(OWN), documentIds: ['doc-1'] }],
    ['its own lobby with metadata', { lobbyName: guestLobbyName(OWN), metadata: { any: 'thing' } }],
    ['its own lobby with a role', { lobbyName: guestLobbyName(OWN), role: 'host' }],
    ['its own lobby with an unknown field', { lobbyName: guestLobbyName(OWN), somethingNew: true }],
    ['an array body', [guestLobbyName(OWN)]],
    ['no body', undefined],
  ])('%s is refused by the gate', async (_label, body) => {
    for (const r of open) expect([r.url, refusedByGuestGate(await call(r.method, r.url, mint(), body))]).toEqual([r.url, true]);
  });

  it.each([
    ['the role alone (no guest claim)', { guest: undefined }],
    ['the guest claim alone (a staff role)', { role: 'recruiter' }],
    ['a guest claim with no interview id', { guest: { inviteId: 'inv-1' } }],
    ['a guest claim with a malformed interview id', { guest: { interviewId: 'iv/../x', inviteId: 'inv-1' } }],
  ])('a malformed guest token (%s) is still a guest', async (_label, over) => {
    const token = mint(over);
    expect(isGuestClaims(jwt.decode(token) as jwt.JwtPayload)).toBe(true);
    const lobby = (over as { guest?: { interviewId?: string } }).guest?.interviewId ?? OWN;
    for (const r of open) {
      const res = await call(r.method, r.url, token, { lobbyName: guestLobbyName(lobby) });
      // Only a well-formed guest claim (here: the staff-role case) opens its own lobby's routes.
      if ('role' in over) expect([r.url, refusedByGuestGate(res)]).toEqual([r.url, false]);
      else expect([r.url, refusedByGuestGate(res)]).toEqual([r.url, true]);
    }
    expect(refusedByGuestGate(await call('GET', '/api/recordings', token, undefined))).toBe(true);
  });

  it('a guest subject alone (no guest claim, a staff role) is still a guest, with no lobby', async () => {
    const token = mint({ guest: undefined, role: 'recruiter' });
    expect(isGuestClaims(jwt.decode(token) as jwt.JwtPayload)).toBe(true);
    for (const r of open) expect([r.url, refusedByGuestGate(await call(r.method, r.url, token, { lobbyName: guestLobbyName(OWN) }))]).toEqual([r.url, true]);
    expect(refusedByGuestGate(await call('GET', '/api/recordings', token, undefined))).toBe(true);
  });

  it('/end is not open to a guest, even for its own lobby', async () => {
    expect(refusedByGuestGate(await call('POST', '/api/video/sessions/x1/end', mint(), { lobbyName: guestLobbyName(OWN) }))).toBe(true);
  });

  it('a staff token on the open routes is never refused by the gate', async () => {
    const staff = mint({ sub: 'u-vera', org: 'orgiq', tenants: ['orgiq'], role: 'org-leader', guest: undefined });
    for (const r of open) {
      expect([r.url, refusedByGuestGate(await call(r.method, r.url, staff, { lobbyName: 'orgiq:initiative:p-1' }))]).toEqual([r.url, false]);
    }
  });
});

describe('guest scope: the SKIP_AUTH decode path and optionalAuth', () => {
  function res() {
    const r = { statusCode: 0, body: undefined as unknown, status(c: number) { r.statusCode = c; return r; }, json(b: unknown) { r.body = b; return r; } };
    return r;
  }
  const req = (url: string, token: string, body: unknown = {}) =>
    ({ method: 'GET', originalUrl: url, url, baseUrl: '', path: url, headers: { authorization: `Bearer ${token}` }, body }) as unknown as Request;

  it('a decoded (unverified) dev guest keeps the guest mark and is refused', async () => {
    const env = { ...process.env };
    try {
      delete process.env.REALTIME_JWT_SECRET; // the HS256 path is off: SKIP_AUTH decodes
      process.env.SKIP_AUTH = 'true';
      process.env.INSECURE_DEV_MODE = 'true';
      process.env.NODE_ENV = 'test';
      const r = res(); const next = jest.fn() as NextFunction;
      await requireAuth(req('/api/recordings', mint()), r as unknown as Response, next);
      expect(next).not.toHaveBeenCalled();
      expect(r.statusCode).toBe(404);
      const r2 = res(); const next2 = jest.fn() as NextFunction;
      await optionalAuth(req('/api/recordings', mint()), r2 as unknown as Response, next2);
      expect(next2).not.toHaveBeenCalled();
    } finally { process.env = env; }
  });

  it('optionalAuth refuses a verified guest instead of letting it through anonymously', async () => {
    const r = res(); const next = jest.fn() as NextFunction;
    await optionalAuth(req('/api/video/sessions/x1/end', mint(), { lobbyName: guestLobbyName(OWN) }), r as unknown as Response, next);
    expect(next).not.toHaveBeenCalled();
    expect(r.statusCode).toBe(404);
  });
});

describe('guest scope: an expired token and the gateway\'s on-behalf-of signature', () => {
  // A guest whose token runs out mid-call is told so (401, refresh), on its
  // own call's routes and everywhere else; the guest gate's 404 is only for a
  // token that is still good.
  function expired(): string {
    const now = Math.floor(Date.now() / 1000);
    return jwt.sign({ ...guestClaims, iat: now - 700, exp: now - 100 }, SECRET, { algorithm: 'HS256', issuer: 'orgiq-middleware', audience: 'realtime' });
  }
  it('an expired guest token answers 401 Token expired on its open routes, /end and the media routes, never the gate\'s 404', async () => {
    const urls: Array<[string, string]> = [
      ...GUEST_OPEN_ROUTES.map((r) => [r.method, concrete(r.path)] as [string, string]),
      ['POST', '/api/video/sessions/x1/end'],
      ['GET', '/api/recordings'],
      ['POST', '/api/recordings/x1/playback-token'],
      ['POST', '/api/recordings/x1/share'],
      ['POST', '/api/video/captions'],
    ];
    for (const [method, url] of urls) {
      const res = await call(method, url, expired(), { lobbyName: guestLobbyName(OWN) });
      expect([method, url, res.status, res.json?.error]).toEqual([method, url, 401, 'Token expired']);
    }
  });

  it('a guest subject named by a signed gateway trigger gets the gate\'s 404, never a staff principal', async () => {
    const { signEnvelope, SERVICE_AUTH_HEADER } = await import('@connorhoehn/service-runtime');
    const prev = process.env.SERVICE_AUTH_SECRET;
    process.env.SERVICE_AUTH_SECRET = 'guest-scope-service-secret';
    try {
      for (const onBehalfOf of [{ userId: 'guest:inv-1', orgId: 'interviews' }, { userId: 'guest:inv-1' }]) {
        const body = { triggerPayload: {}, onBehalfOf };
        const res = await fetch(`${base}/api/pipelines/x1/runs`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', [SERVICE_AUTH_HEADER]: signEnvelope(body, { secret: 'guest-scope-service-secret', serviceId: 'realtime-examples' }) },
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(10_000),
        });
        expect([res.status, ((await res.json()) as { code?: string }).code]).toEqual([404, 'guest_out_of_scope']);
      }
    } finally {
      if (prev === undefined) delete process.env.SERVICE_AUTH_SECRET; else process.env.SERVICE_AUTH_SECRET = prev;
    }
  });
});

describe('guest scope: the four media routes by name (O-091)', () => {
  // The walk above covers every media route by pattern; these are the ones a
  // candidate's client could plausibly call, named so a regex change cannot
  // quietly drop them.
  it.each([
    ['GET', '/api/recordings'],
    ['GET', '/api/recordings/x1'],
    ['POST', '/api/recordings/x1/playback-token'],
    ['POST', '/api/recordings/x1/share'],
    ['GET', '/api/recordings/share/x1/playback'],
    ['POST', '/api/video/captions'],
  ])('%s %s answers 404 guest_out_of_scope to a live guest token, its own lobby named or not', async (method, url) => {
    for (const body of [{ lobbyName: guestLobbyName(OWN) }, {}]) {
      expect(refusedByGuestGate(await call(method, url, mint(), body))).toBe(true);
    }
  });
});
