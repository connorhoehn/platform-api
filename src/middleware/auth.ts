import { Request, Response, NextFunction } from 'express';
import jwt from 'jsonwebtoken';
import jwksClient from 'jwks-rsa';
import { readOrgClaim } from '../lib/org-claim';
import { withContext } from '../lib/logger';
import { isOrgiqCandidate, verifyOrgiqToken } from '../lib/orgiqRealtimeToken';
import { skipAuthEnabled } from '../lib/insecureDevMode';
import { guestInterviewId, guestMayReach, isGuestClaims } from '../lib/guestToken';

// The SKIP_AUTH dev fallback: a request with no usable bearer runs as
// `dev-user` with no organization. That identity owns nothing and projects
// nowhere (NFR #72 hid behind it), so every use is logged — at most once a
// minute per route, with a count of the ones in between.
const authLog = withContext({ component: 'auth' });
const DEV_FALLBACK_LOG_MS = 60_000;
const devFallbackSeen = new Map<string, { at: number; suppressed: number }>();
export function devUserFallback(req: Request): { sub: string; email: string } {
  const route = `${req.method} ${(req.baseUrl || '') + (req.path || '')}`.replace(/\/[0-9a-f-]{16,}/gi, '/:id');
  const now = Date.now();
  const seen = devFallbackSeen.get(route);
  if (!seen || now - seen.at >= DEV_FALLBACK_LOG_MS) {
    authLog.warn({ route, suppressed: seen?.suppressed ?? 0 }, 'SKIP_AUTH dev fallback: no bearer, request runs as dev-user with no organization');
    devFallbackSeen.set(route, { at: now, suppressed: 0 });
  } else {
    seen.suppressed += 1;
  }
  return { sub: 'dev-user', email: 'dev@local' };
}

/**
 * Refuses a request that reached a handler with no principal. `requireAuth`
 * always sets one (a verified Cognito user, or — only with SKIP_AUTH=true and
 * INSECURE_DEV_MODE=true outside production — the logged `dev-user`
 * fallback), so this fires only
 * when a route is mounted outside it. Handlers behind it read `req.user.sub`
 * directly instead of defaulting to `'dev-user'` silently.
 */
export function requirePrincipal(req: Request, res: Response, next: NextFunction): void {
  if (req.user?.sub) { next(); return; }
  authLog.warn({ route: `${req.method} ${(req.baseUrl || '') + (req.path || '')}` }, 'request reached a handler with no principal; refused');
  res.status(401).json({ error: 'Authorization required' });
}

const region = process.env.COGNITO_REGION!;
const userPoolId = process.env.COGNITO_USER_POOL_ID!;
const issuer = `https://cognito-idp.${region}.amazonaws.com/${userPoolId}`;

const client = jwksClient({
  jwksUri: `https://cognito-idp.${region}.amazonaws.com/${userPoolId}/.well-known/jwks.json`,
  cache: true,
  cacheMaxAge: 3600000,
  rateLimit: true,
  jwksRequestsPerMinute: 10,
});

async function getPublicKey(kid: string): Promise<string> {
  const key = await client.getSigningKey(kid);
  return key.getPublicKey();
}

/**
 * The Cognito app clients whose ID tokens this API accepts
 * (COGNITO_CLIENT_ID, comma-separated). Read per call so tests and a config
 * reload see the current value.
 */
export function allowedCognitoClients(env: NodeJS.ProcessEnv = process.env): string[] {
  return (env.COGNITO_CLIENT_ID ?? '').split(',').map((c) => c.trim()).filter(Boolean);
}

let warnedNoClient = false;

/**
 * Signature, issuer and algorithm, then the binding the pool alone does not
 * give: the token is an ID token (`token_use: 'id'`) minted for one of OUR app
 * clients (`aud`). Before this any token the pool signed was accepted —
 * another app client's, or an access token. ID tokens only: this API reads
 * `email` and `custom:orgId`, which access tokens do not carry. No client
 * configured refuses every Cognito token (fail closed). Throws on refusal.
 */
async function verifyCognitoToken(token: string): Promise<jwt.JwtPayload> {
  const decoded = jwt.decode(token, { complete: true });
  if (!decoded || typeof decoded === 'string' || !decoded.header.kid) {
    throw new Error('undecodable token');
  }
  const clients = allowedCognitoClients();
  if (clients.length === 0) {
    if (!warnedNoClient) {
      warnedNoClient = true;
      authLog.error('COGNITO_CLIENT_ID is unset — every Cognito token is refused');
    }
    throw new Error('no Cognito app client configured');
  }
  const publicKey = await getPublicKey(decoded.header.kid);
  const verified = jwt.verify(token, publicKey, {
    algorithms: ['RS256'],
    issuer,
    audience: clients as [string, ...string[]],
  }) as jwt.JwtPayload;
  if (verified.token_use !== 'id') throw new Error('not an ID token');
  const aud = Array.isArray(verified.aud) ? verified.aud : [verified.aud];
  if (!aud.some((a) => typeof a === 'string' && clients.includes(a))) {
    throw new Error('token minted for another app client');
  }
  return verified;
}

function bearerOf(req: Request): string | null {
  const h = req.headers.authorization;
  return h?.startsWith('Bearer ') ? h.slice(7) : null;
}

/**
 * The OrgIQ realtime-token path (lib/orgiqRealtimeToken.ts), beside Cognito.
 * Runs before the SKIP_AUTH branch on purpose: when REALTIME_JWT_SECRET is set,
 * an HS256 bearer is verified even in dev, so a forged or expired OrgIQ token
 * is refused rather than decoded. Returns the principal, or the 401 message.
 */
function orgiqPrincipal(req: Request, token: string): { user: NonNullable<Request['user']> } | { error: string } {
  try {
    return { user: verifyOrgiqToken(token) };
  } catch (err) {
    const expired = err instanceof Error && err.name === 'TokenExpiredError';
    authLog.warn(
      { route: `${req.method} ${(req.baseUrl || '') + (req.path || '')}`, reason: err instanceof Error ? err.message : String(err) },
      'OrgIQ realtime token refused',
    );
    return { error: expired ? 'Token expired' : 'Invalid token' };
  }
}

/**
 * The guest refusal (lib/guestToken.ts), applied wherever this file attaches
 * a caller, so every route — including one added later — refuses an interview
 * guest unless it is one of the guest's open video-session routes naming its
 * own lobby. 404, as a lobby refusal is: a guest learns nothing about what
 * exists. Returns true when it answered (the caller must not call next).
 */
function refusedGuest(req: Request, res: Response): boolean {
  if (!req.user?.guest || guestMayReach(req)) return false;
  authLog.warn({ route: `${req.method} ${(req.originalUrl || '').split('?')[0]}` }, 'interview guest refused outside its video session');
  res.status(404).json({ error: 'Not found', code: 'guest_out_of_scope' });
  return true;
}

/** A SKIP_AUTH decode keeps the guest mark too: the dev path never widens a guest. */
function guestOf(decoded: jwt.JwtPayload): { guest?: { interviewId: string } } {
  return isGuestClaims(decoded) ? { guest: { interviewId: guestInterviewId(decoded) } } : {};
}

export async function requireAuth(
  req: Request,
  res: Response,
  next: NextFunction
): Promise<void> {
  // This value is attached only after the document policy verifies signature,
  // current session epoch, tenant, document and operation on this request.
  if (req.documentGrant) { next(); return; }
  // A gateway call already verified by serviceOnBehalfOf (NFR #72). That
  // refuses a guest subject itself; this keeps the rule if anything else ever
  // sets a service principal naming one.
  if (req.serviceActor && req.user) {
    if (isGuestClaims(req.user as unknown as Record<string, unknown>)) {
      authLog.warn({ route: `${req.method} ${(req.originalUrl || '').split('?')[0]}` }, 'service principal names an interview guest; refused');
      res.status(404).json({ error: 'Not found', code: 'guest_out_of_scope' });
      return;
    }
    next();
    return;
  }
  const orgiqBearer = bearerOf(req);
  if (orgiqBearer && isOrgiqCandidate(orgiqBearer)) {
    const outcome = orgiqPrincipal(req, orgiqBearer);
    if ('error' in outcome) { res.status(401).json({ error: outcome.error }); return; }
    req.user = outcome.user;
    if (refusedGuest(req, res)) return;
    next();
    return;
  }
  // Skip auth in local development. We still try to extract the user
  // identity from the bearer when present — the FE's useAuth ships a
  // signed dev token whose `sub` is the actual dev userId (e.g. dev-bob
  // when running with `?as=bob`). Falling back to 'dev-user' for every
  // request broke per-user fan-outs (every Bob/Alice/Carol call ended
  // up keyed under 'dev-user' instead of their real identity, so
  // listByUser returned zero matches for new recordings).
  if (skipAuthEnabled()) {
    const authHeader = req.headers.authorization;
    if (authHeader?.startsWith('Bearer ')) {
      const token = authHeader.slice(7);
      try {
        const decoded = jwt.decode(token) as jwt.JwtPayload | null;
        if (decoded && typeof decoded.sub === 'string' && decoded.sub.length > 0) {
          req.user = { sub: decoded.sub, email: (decoded.email as string | undefined) ?? 'dev@local', orgId: readOrgClaim(decoded), ...guestOf(decoded) };
          if (refusedGuest(req, res)) return;
          next();
          return;
        }
      } catch {
        /* fall through to generic dev-user */
      }
    }
    req.user = devUserFallback(req);
    next();
    return;
  }

  const authHeader = req.headers.authorization;
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    res.status(401).json({ error: 'Authorization required' });
    return;
  }
  const token = authHeader.slice(7);
  try {
    const verified = await verifyCognitoToken(token);
    req.user = { sub: verified.sub!, email: verified.email as string | undefined, orgId: readOrgClaim(verified) };
    next();
  } catch (err) {
    const message = err instanceof Error && err.name === 'TokenExpiredError'
      ? 'Token expired'
      : 'Invalid token';
    res.status(401).json({ error: message });
  }
}

/**
 * Optional auth — sets req.user if a valid token is present, but allows
 * unauthenticated requests through (for sendBeacon cleanup calls).
 */
export async function optionalAuth(
  req: Request,
  res: Response,
  next: NextFunction
): Promise<void> {
  // This value is attached only after the document policy verifies signature,
  // current session epoch, tenant, document and operation on this request.
  if (req.documentGrant) { next(); return; }
  const orgiqBearer = bearerOf(req);
  if (orgiqBearer && isOrgiqCandidate(orgiqBearer)) {
    // Invalid → proceed without a user, like an invalid Cognito token below.
    const outcome = orgiqPrincipal(req, orgiqBearer);
    if ('user' in outcome) req.user = outcome.user;
    if (refusedGuest(req, res)) return;
    next();
    return;
  }
  if (skipAuthEnabled()) {
    const authHeader = req.headers.authorization;
    if (authHeader?.startsWith('Bearer ')) {
      const token = authHeader.slice(7);
      try {
        const decoded = jwt.decode(token) as jwt.JwtPayload | null;
        if (decoded && typeof decoded.sub === 'string' && decoded.sub.length > 0) {
          req.user = { sub: decoded.sub, email: (decoded.email as string | undefined) ?? 'dev@local', orgId: readOrgClaim(decoded), ...guestOf(decoded) };
          if (refusedGuest(req, res)) return;
          next();
          return;
        }
      } catch {
        /* fall through */
      }
    }
    req.user = devUserFallback(req);
    next();
    return;
  }

  const authHeader = req.headers.authorization;
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    next();
    return;
  }
  const token = authHeader.slice(7);
  try {
    const verified = await verifyCognitoToken(token);
    req.user = { sub: verified.sub!, email: verified.email as string | undefined, orgId: readOrgClaim(verified) };
  } catch {
    // Token invalid — proceed without user
  }
  next();
}
