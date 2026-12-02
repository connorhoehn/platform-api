# Changelog

Dated entries for changes other repos or operators need to know about. Commit
messages remain the detailed record.

## 2026-12-01 — 0.2.2, realtime-modules 0.157.1

- Pin moves: realtime-modules 0.146.5 to 0.157.1 (2eb845cf), now on the same service-runtime 0.8.1 and distributed-core 0.52.0 as this repo, so the nested copies are gone. The install brings the deck engine's optional renderers (resvg, pdfkit, fontkit) into the lockfile.
- `WorkNodeKind` in `src/repositories/WorkGraphRepository.ts` is now the library's own type instead of a copy. The library added the `subject` kind (0.147), and the stale copy made the library's `ViewerWorkNode` and `WorkGraphReducer` unassignable to this repo's types. No behaviour change.

## 2026-12-01 — 0.2.1, pipeline-runtime 1.8.2, event-catalog 0.10.9, service-runtime 0.8.1, distributed-core 0.52.0

- Pins move: pipeline-runtime 1.5.3 to 1.8.2 (1dc7ccfe; a run waiting for a person survives a restart and stays approvable), event-catalog 0.10.7 to 0.10.9 (2b7bcc30), service-runtime 0.7.3 to 0.8.1 (b4dcec13), distributed-core 0.51.2 to 0.52.0 (db7d7299). No code change.
- realtime-modules stays at 0.146.5: 0.157.1 fails the typecheck in `src/work-graph` (its `ViewerWorkNode` and `WorkGraphReducer` contracts moved away from this repo's copies), so that bump needs its own change.

## 2026-12-01 — 0.2.0, interview guests and recording; follows live-video-streaming's captions secret and publish control

Minor bump because `refresh-token` no longer forwards a client-chosen `role` (below).

- **Interviews tenant.** Lobby authority governs `interviews` by default (`LOBBY_AUTHORITY_TENANTS` now defaults to orgiq, assessment and interviews). An interview guest (named directly or through the gateway's on-behalf-of signature) is held to guest rules: its realtime token is refused everywhere but its own video session, its create, join and call binding wait for the waiting room, and the guest gate takes a per-route allowlist of body keys. An interview's call records only on the BFF's answer, recording routes are panel-side only, and mid-call recording follows the newest BFF answer by `decisionVersion` (at an equal version a no beats a yes).

- **New env `LIVE_CAPTIONS_SHARED_SECRET`** (= the live-captions sidecar's `LIVE_CAPTIONS_SHARED_SECRET`): sent as `X-Live-Captions-Secret` on voice-capture POSTs to the sidecar, which now answers 401 without it. Unset sends no header and logs one warning; only a sidecar in `INSECURE_DEV_MODE` with no secret accepts that. A sidecar 401 is logged as `voice.capture.sidecar_unauthorized` and answered 502. Call-caption taps need no change here: the video service adds the header itself when its `LIVE_CAPTIONS_SHARED_SECRET` and `LIVE_CAPTIONS_ORIGIN` are set and `LIVE_CAPTIONS_SINK_URL`'s origin matches.
- **`POST /api/video/sessions/:id/refresh-token` no longer forwards `role`.** The token's role is the one recorded at join, or set by the host since; a `role` in the body is ignored. A video-service 409 (role change refused) is answered 409 `{ error, role }`, a 403 `publish_revoked` is passed on as 403 `{ error, reason: 'publish_revoked' }`, and a 401/403 refusing platform-api's own service token is 502 instead of a 401/403 to the browser.
- **New `POST /api/video/sessions/:id/participants/:participantId/grant-publish` and `.../revoke-publish`**, body `{ lobbyName | documentId, reason? }`: the call's host promotes a participant to publisher or demotes one to subscriber through the video service's publish control (service token). Host only (403), active call only (409), participant from the session's join list (404). Answers `{ sessionId, participantId, userId, role, changed, publishPermission }`. The participant's client then calls refresh-token to get the new role; the video service tells it with a `participant.publish-granted` / `-revoked` stage frame.

## 2026-11-09 — 0.1.8, security follow-ups

- **`POST /api/v2/pipelines/:id/runs` refuses tool-requesting steps** in a body definition, like the v1 inline trigger and the save path (`toolRequestingSteps`): 400 `{ action: 'trigger', error: 'agent steps in a pipeline you write may not request tools: …' }`, before the trigger runs. A stored definition (body without `definition`) still runs as saved.
- **`SKIP_AUTH` needs a loopback bind.** The server now listens on `BIND_HOST` (unset = every interface, as before), and `SKIP_AUTH=true` refuses to start unless `BIND_HOST` is loopback or `INSECURE_DEV_MODE_ALLOW_NETWORK_BIND=true` is set (same rule and names as the realtime gateway). `npm run dev` sets `BIND_HOST=127.0.0.1`. **A container dev stack running with `SKIP_AUTH=true` must add `INSECURE_DEV_MODE_ALLOW_NETWORK_BIND=true`**, or it refuses to boot.
- **`/internal/metrics` and `/internal/bus-publish-timing`** (whose `?reset=1` clears counters) answer only a loopback socket or a request-bound service-auth envelope (`X-Service-Auth`, audience `platform-api`, services from `SERVICE_AUTH_ALLOWED_SERVICES`, default `orchestrator,orgiq-middleware`); anything else gets 401. A remote Prometheus scrape must run as a sidecar or sign its request.
- **LLM steps run the CLI with no tools and no MCP servers** (`--strict-mcp-config --tools ""`), the agent client's default-deny flags for a step with no allowlist.
- Tests: the lobby access with no OrgIQ authority hook denies; the route, bind and metrics rules above. Test fixtures no longer carry a developer's home path. CI removes the token-bearing git URL rewrites right after `npm ci` (`if: always()`), so typecheck, tests and dependency scripts cannot read `GH_PACKAGES_TOKEN`.

## 2026-11-08 — 0.1.7, pipeline-runtime 1.5.3, realtime-modules 0.146.5, event-catalog 0.10.7

- **`@connorhoehn/pipeline-runtime` 1.4.0 → 1.5.3** (`fa4b0d38`). Carries "authorise approvals before persisting; require an explicit approver": `DurableRunner.approve()` runs `authorizeApproval` before any write, refuses a missing approver (400 `approver`) unless `allowDefaultApprover`, and resume replays only decisions marked `verified: true`. platform-api does not run a `DurableRunner` (approvals go through `/api/pipelines/:runId/approvals`, which checks the step's approvers before `PipelineModule.resolveApproval`) and its run records keep step approvals empty, so behaviour here is unchanged. Also 1.5.0's resume fallbacks and distributed-core 0.51.2.
- **`@connorhoehn/realtime-modules` 0.139.0 → 0.146.5** (`b5a8632b`). Carries the 0.146.x fail-closed defaults (documents need an `authz` hook or `insecureAllowAll`, rooms and documents ask the router's `checkChannel`, calls reach members only and take caller identity from the auth context, DM membership enforced by default, socket rate/payload/channel caps, token expiry), the attachment-token fix and request-bound `GatewayProxyClient` envelopes. platform-api imports only `/server` document-grant types and helpers, `/work-graph` and `/hangout-rooms`, which are unchanged in shape; no code change was needed.
- **`@connorhoehn/event-catalog` 0.10.0 → 0.10.7** (`a045aca3`). Carries bearer-authenticated registry reads (`EVENT_CATALOG_AUTH_TOKEN` is now sent on `getSchemaFingerprint` too), the validating publisher's `strict` default (platform-api passes `mode: 'warn'` explicitly, so unchanged), and the renamed transitive `@connorhoehn/message-queue` 0.7.0 (`f89c7c31`), which replaces `@connorhoehnslalom/message-queue` 0.5.0: the old scope is gone from the lockfile. 0.10.7 rather than 0.10.6 because 0.10.6 (`8e9fe76c`) shipped a stale `dist/` that still required the old scope. MQ requests already use audience-bound headers (`src/lib/event-catalog.ts`); no code change.

## 2026-11-07 — 0.1.6, distributed-core 0.51.2

- Pin moves to distributed-core 0.51.2 (`5ff83f5c`): rebuilt dist, Raft election-safety fix, transport-level signature gating, and `lz4` is an optional peer only, so CI's git-dependency preparation no longer compiles it on Node 22. Webhook signature tests updated to the `t=<unix>,sha256=` header.

## 2026-11-07 — 0.1.5, one dev flag for every open default

- `INSECURE_DEV_MODE=true` (never in production) is now the only thing that opens a security default, through `@connorhoehn/service-runtime` 0.7.3's `insecureDevMode`. All raw `SKIP_AUTH` reads go through `skipAuthEnabled()`; `SKIP_AUTH=true` without the flag still refuses to boot.
- Also behind the flag now: the open document-policy branch (no grant config), `LOBBY_AUTHORITY_REQUIRED=false` (otherwise logged and ignored), `ALLOW_INTERNAL_IMAGE_FETCH`, and the `dev-user` identity in the default room-creation rule. A lobby access built with no authority hook now denies. Every `assertRequiredInProd` gate is armed regardless of `*_REQUIRED=false` unless the flag is on. `/livez` reports `insecureDevMode`, and start-up prints one loud line when it is on. `npm run dev` already sets the flag.

## 2026-11-07 — 0.1.4, media org backfill and 24 hour recording tokens

- At startup, catalog rows with no `orgId` are stamped with the walker's org when exactly one is configured (`MEDIA_WALKER_ORG_ID`; `default-org` under the insecure dev switch), in batches of 100; otherwise the count of hidden rows is logged once. Recording playback tokens are now minted for 24 hours (LVS's cap) on every read of the detail, list, share and new `GET /api/recordings/:id/card` routes, list rows and the chat card get a tokenised `thumbnailUrl` on read, and no token is ever stored.

## 2026-11-07 — 0.1.3, response security headers (fix package 20)

- Every response now carries nosniff, `Referrer-Policy: strict-origin-when-cross-origin`, `X-Frame-Options: DENY`, `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'`, a minimal Permissions-Policy and CORP `same-site`; `X-Powered-By` is removed. HSTS is sent over TLS (`req.secure`, or `x-forwarded-proto: https` with `TRUST_PROXY=1`). No new dependency.

## 2026-11-07 — 0.1.2, follows live-video-streaming's auth hardening

- Recording media URLs (composed MP4, tracks, thumbnail, share playback) now end in `?token=<LVS playback token for that channel>`; treat those URLs as secrets.
- **New required env `VIDEO_SERVICE_TOKEN`** (= LVS `LVS_SERVICE_TOKEN`): session create/join/refresh/end refuse with 503 when unset; the caller's bearer is no longer forwarded to LVS.
- The webhook bootstrap sends `VIDEO_OPS_TOKEN`/`LVS_OPS_TOKEN` (admin token fallback) and logs a hint when LVS refuses the target (add its host to LVS `LVS_WEBHOOK_ALLOWED_HOSTS`).

## 2026-11-07 — 0.1.1, security fixes (review packages 1 and 9)

Fails closed where it used to fail open. **Deployments must set new env before
taking this version**, or they lose Cognito sign-in, CORS, call lobbies and LVS
admin calls.

| Env | Needed by | Unset now means |
|-----|-----------|-----------------|
| `COGNITO_CLIENT_ID` | every deployment taking Cognito tokens (comma list of app client ids) | every Cognito token is refused (401); boot fails where `COGNITO_REQUIRED` applies |
| `CORS_ALLOWED_ORIGINS` | any browser origin calling with credentials (comma list of exact origins) | no CORS grant for any origin |
| `LOBBY_AUTHORITY_URL` | OrgIQ / Assessment calls (the BFF's `/api/realtime/lobby-access`) | every OrgIQ-token call lobby is refused; `LOBBY_AUTHORITY_REQUIRED` is now **on** unless set to `false` |
| `VIDEO_ADMIN_TOKEN` (or `LVS_ADMIN_TOKEN`) | LVS admin calls, the recording webhook bootstrap, playback tokens, captions | no Authorization header (LVS refuses); the bootstrap skips; there is no `'admin'` default |
| `INSECURE_DEV_MODE=true` | local development only, beside `SKIP_AUTH=true` | `SKIP_AUTH=true` without it refuses to start; never honoured with `NODE_ENV=production` |

- **Image sets `NODE_ENV=production`.** A local container stack that wants
  `SKIP_AUTH` must set `NODE_ENV=development` and `INSECURE_DEV_MODE=true`.
- **Agent steps.** A pipeline definition a person writes (run trigger body, `PUT
  /pipelines/defs/:id`) may not add or change agent steps that request tools
  (400 `agent_tools_not_allowed`). A re-save keeps a tool step the stored
  definition already has, unchanged, on `runtime: 'devbox'`. Tool-using steps run
  only on devbox. The `claude` and `codex` children (agent, LLM, vision, Codex
  summary) get an allowlisted environment (`src/pipeline/cliChildEnv.ts`): no
  keys, tokens or secrets; in Bedrock mode the AWS credential-provider pointers
  pass so the CLI can use the pod's role. `ANTHROPIC_API_KEY` is not passed:
  local CLI auth is the mounted `~/.claude` session.
- **Lobbies.** Every tenant-prefixed lobby needs the caller's partition, not only
  `dm:` and `room:` shapes.
- **Cognito.** Only ID tokens (`token_use: 'id'`) whose `aud` is in
  `COGNITO_CLIENT_ID`; access tokens are refused.
- **Admin.** `requireAdmin` compares in constant time, answers 401 for a missing
  or wrong token (was 403 for wrong), and `SKIP_AUTH` no longer bypasses it.
- **Media catalog.** Rows are per organisation (stored key `<orgId>#<hash>`;
  the API's `fileId` stays the hash). Rows written before (bucket `all`) are no
  longer returned; re-walk to rebuild. Batches: 20 per user per minute, 8 MB of
  thumbnails per batch, 12mb body. The walker waits out a 429.

## 2026-11-04 — shared pipeline stack

- **Pins.** `distributed-core` 0.48.0 → v0.50.1
  (`eea5c874766dea15b8b1f58b969af991b289a42c`), `@connorhoehn/pipeline-runtime`
  1.2.1 → v1.4.0 (`f8d4c07c4ba77f1474684385c66a006f00c8593f`). event-catalog,
  realtime-modules, service-runtime and message-queue still depend on 0.48.0;
  an `overrides` entry resolves them to the root pin so the process loads one
  distributed-core.
- **Boot resume runs on pipeline-runtime's `recoverInterruptedRuns`**
  (`/durable`), through `RunRecordRecoveryStore` (`src/pipeline/runRecordStore.ts`)
  over a new `RunRecordRepository` interface that `PipelineRunRepository`
  implements. Same outcomes as before (window, terminal evidence, conditional
  claim, seeded persistence, `module.resumeRun`).
- **`POST …/runs/:runId/resume?fromNodeId` works after a restart.** With no
  executor holding the run, the row's definition snapshot and checkpoint go to
  distributed-core's `resumeFromStep` fallback. A forwarded resume nobody
  acknowledges is rewound on the receiving replica instead of answering 409
  `run-not-resumable` (still the answer when the row has no checkpoint).
- **Action idempotency is real now.** The `onBeforeAction` hook was never read
  upstream; every executor now shares one process-wide `actionDedupStore`
  (still in memory, so a restart forgets it).
- **A forwarded resume-from-step runs once.** The replica holding the run now
  publishes `accepted` on `pipeline.controls` before the re-run starts (it used
  to ack only at the terminal snapshot, so a re-run over the route's 5 s wait,
  or one parked at an approval or breakpoint, was also rewound on the receiving
  replica and action steps fired twice). The route answers 202
  `{applied:false, acceptedBy}` on `accepted`. Both sides take a one-time claim
  `rerun:<runId>:<controlId>` in `idempotency-claims` (TTL 7 days, past any
  plausible re-run) before executing: the route falls back locally only when it
  wins, else 202; claims table down → 503. Still open: two *different*
  controlIds for one run while its owner is dead both fall back (needs a
  run-level claim).

## 2026-10-14 — upstream refinement (lane P1)

- **Pins (lane P1).** `@connorhoehn/realtime-modules` 0.92.0 → v0.117.0
  (`dc7eb68611946a5079dc59c618534c465c6d8ff8`) and `distributed-core`
  0.46.5 → v0.48.0 (`077d7594cc412e3153ace47ce0f0b4be60df84d5`). The
  realtime-modules copy now dedupes onto the root distributed-core;
  `@connorhoehn/pipeline-runtime` (peer) resolves the same 0.48.0. Nothing in
  `/work-graph`, `/server` or `/work-graph/server` needed a source change.
- **Schedule evaluator is single-flight across replicas (ROADMAP P2.1, lane P1).**
  `src/services/scheduler-fenced-leadership.ts`: a distributed-core
  `FencedLease` (`distributed-core/cluster/leases`, 30 s lease over a
  `BoundedRedis`) picks the one evaluating replica, and every fire is claimed by
  an atomic script that requires the lease key to still name this owner and the
  `(pipeline, minute)` marker to be unset. The old per-tick DynamoDB lock let two
  offset replicas both win in one minute. Without Redis no replica fires
  (fail closed). Contracts: `scheduleEvaluator.fenced-leadership.test.ts`
  (two evaluators, fake Redis: one fire per tick, takeover on fence, no double
  fire across a crash or hand-off, stale owner refused at the claim) and the
  opt-in real-Redis `scheduler-fenced-leadership.redis.test.ts`
  (`SCHEDULER_LEASE_REDIS_URL`, never db 0).
- **Definitions cache is event-invalidated (ROADMAP P2.2, lane P1).** While the
  `platform-api:pipeline-definitions:invalidate` subscription is live the
  DynamoDB Scan runs every 15 minutes as a safety poll instead of every 60 s; a
  dropped subscription restores the 60 s poll and the reconnect refreshes once.
  Document-automation writes now publish the invalidation too. Contracts:
  `definitions-cache.event-driven.test.ts`.
- **Unit-suite Redis leak (lane P1).** node-redis rejects `connect()` on the
  first socket error but keeps the client reconnecting; `getRedisClient()`
  dropped that client without closing it, so with no Redis it kept dialling
  `redis:6379` once a second after its caller (and its test file) had moved on.
  Route tests reach it through unmocked writes (definitions invalidation, video
  ARN index). A failed connect now destroys its client before anything else in
  the error path can throw, `closeRedisClients()` also cancels a connect in
  progress, and `jest.after-env.js` closes the shared clients after every test
  file. `--detectOpenHandles` on the five suites that made such clients reports
  nothing.
- **Recording-status heap soak (lane P1).** `scripts/soak/recording-status-soak.ts`
  drives the real long-poll route in-process (woken, deadline, changed,
  refused, expired and aborted cycles) and writes
  `docs/soak/<date>-recording-status.md`. First run
  (`docs/soak/2026-10-14-recording-status.md`): 125 minutes, 673,845 cycles
  (about 5,400 a minute), post-warm-up heap slope +0.12 MB/h against a 1 MB/h
  bound, no orphaned bus subscription — `verdict: pass`. Local only; the
  deployed media stack is still unconfirmed (cloud blocked).
- **Docs (lane P1).** CLAUDE.md and ROADMAP.md no longer point at the retired
  websocket-gateway name or its private memory paths.
