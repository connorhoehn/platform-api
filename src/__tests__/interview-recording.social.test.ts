// O-088: an interview's recording end to end on the agent-portal "social"
// profile (a running platform-api, the OrgIQ BFF, LVS and the gateway). It
// needs a real call with media, so it is SKIPPED unless INTERVIEW_SOCIAL_E2E=1
// and every variable below is set; nothing here starts a stack.
//
// Set up by hand first, on the social profile:
//   - two interviews in a call state: one whose candidate consented to the
//     recording (CONSENTED_LOBBY) and one who declined (DECLINED_LOBBY);
//   - the lead held a call on the consented one long enough to record, and the
//     recording finished (CONSENTED_RECORDING_ID);
//   - optionally, a share link that existed for that recording before the
//     family refused them (LEGACY_SHARE_TOKEN), to see it 404 after the erase.
// Tokens are realtime bearers the BFF minted for each seat (never committed):
//   LEAD_TOKEN, PANEL_TOKEN (a panel member of the consented interview),
//   OTHER_STAFF_TOKEN (staff of the tenant outside that interview's panel),
//   GUEST_TOKEN (the consented interview's candidate, admitted).
// The erase is signed as the BFF: SERVICE_AUTH_SECRET and ERASE_SERVICE_ID
// (default aws-agentcore). PLATFORM_API_URL is the base, e.g. http://127.0.0.1:<port>.
import { SERVICE_AUTH_HEADER, signEnvelope } from '@connorhoehn/service-runtime';

const NEEDED = ['PLATFORM_API_URL', 'CONSENTED_LOBBY', 'DECLINED_LOBBY', 'CONSENTED_RECORDING_ID',
  'LEAD_TOKEN', 'PANEL_TOKEN', 'OTHER_STAFF_TOKEN', 'GUEST_TOKEN', 'SERVICE_AUTH_SECRET'] as const;
const env = process.env;
const ready = env.INTERVIEW_SOCIAL_E2E === '1' && NEEDED.every((k) => !!env[k]);
const run = ready ? describe : describe.skip;

const base = () => env.PLATFORM_API_URL!.replace(/\/$/, '');
async function api(method: string, path: string, token: string | null, body?: unknown): Promise<{ status: number; json: any }> {
  const res = await fetch(`${base()}${path}`, {
    method,
    headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(15_000),
  });
  const text = await res.text();
  let json: any = null;
  try { json = JSON.parse(text); } catch { /* not JSON */ }
  return { status: res.status, json };
}

run('interview recording on the social profile (O-088, by hand set-up)', () => {
  const rec = () => encodeURIComponent(env.CONSENTED_RECORDING_ID!);

  it('the consented call records with the BFF\'s reason; the declined one does not', async () => {
    const yes = await api('POST', '/api/video/sessions', env.LEAD_TOKEN!, { lobbyName: env.CONSENTED_LOBBY, findOrCreate: true });
    expect([200, 201]).toContain(yes.status);
    expect(yes.json.recording).toMatchObject({ enabled: true, reason: 'interview-consented' });
    const no = await api('POST', '/api/video/sessions', env.LEAD_TOKEN!, { lobbyName: env.DECLINED_LOBBY, findOrCreate: true });
    expect([200, 201]).toContain(no.status);
    expect(no.json.recording).toMatchObject({ enabled: false, reason: 'interview-recording-declined' });
    const listed = await api('GET', `/api/recordings?lobbyName=${encodeURIComponent(env.DECLINED_LOBBY!)}`, env.LEAD_TOKEN!);
    expect(listed.status).toBe(200);
    expect(listed.json.items).toEqual([]);
  });

  it('the panel plays it back', async () => {
    expect((await api('GET', `/api/recordings/${rec()}`, env.PANEL_TOKEN!)).status).toBe(200);
    const token = await api('POST', `/api/recordings/${rec()}/playback-token`, env.PANEL_TOKEN!, {});
    expect(token.status).toBe(200);
  });

  it('other staff and the guest are refused with not-found; nobody mints a share link', async () => {
    for (const path of [`/api/recordings/${rec()}`, `/api/recordings/${rec()}/transcript`]) {
      expect((await api('GET', path, env.OTHER_STAFF_TOKEN!)).status).toBe(404);
    }
    expect((await api('POST', `/api/recordings/${rec()}/playback-token`, env.OTHER_STAFF_TOKEN!, {})).status).toBe(404);
    for (const [method, path] of [['GET', `/api/recordings/${rec()}`], ['POST', `/api/recordings/${rec()}/playback-token`], ['GET', '/api/recordings']]) {
      const res = await api(method, path, env.GUEST_TOKEN!, method === 'POST' ? {} : undefined);
      expect([path, res.status, res.json?.code]).toEqual([path, 404, 'guest_out_of_scope']);
    }
    expect((await api('POST', `/api/recordings/${rec()}/share`, env.PANEL_TOKEN!, {})).status).toBeGreaterThanOrEqual(400);
  });

  it('the BFF\'s signed erase removes it: the panel then gets not-found, and an old share link 404s', async () => {
    const body = { lobbyName: env.CONSENTED_LOBBY };
    const res = await fetch(`${base()}/internal/recordings/erase`, {
      method: 'POST',
      headers: { 'content-type': 'application/json',
        [SERVICE_AUTH_HEADER]: signEnvelope(body, { secret: env.SERVICE_AUTH_SECRET!, serviceId: env.ERASE_SERVICE_ID || 'aws-agentcore' }) },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(15_000),
    });
    expect(res.status).toBe(200);
    expect(((await res.json()) as { erased: number }).erased).toBeGreaterThanOrEqual(1);
    expect((await api('GET', `/api/recordings/${rec()}`, env.PANEL_TOKEN!)).status).toBe(404);
    expect((await api('POST', `/api/recordings/${rec()}/playback-token`, env.PANEL_TOKEN!, {})).status).toBe(404);
    if (env.LEGACY_SHARE_TOKEN) {
      expect((await api('GET', `/api/recordings/share/${encodeURIComponent(env.LEGACY_SHARE_TOKEN)}/playback`, env.PANEL_TOKEN!)).status).toBe(404);
    }
  });
});

if (!ready) {
  // One visible line in the run, so a skipped suite is not mistaken for a pass.
  test.skip('interview recording on the social profile: set INTERVIEW_SOCIAL_E2E=1 and the variables in this file\'s header', () => undefined);
}
