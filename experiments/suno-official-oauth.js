// Experimental official Suno OAuth client. Not imported by production.
import { randomBytes, createHash } from "node:crypto";

export const resource = "https://api.suno.com/mcp";
export const issuer = "https://studio-api-prod.suno.com/api/v2/external/oauth";
export const redirectUri = "https://fuoconero-social-bridge.onrender.com/oauth/suno/callback";
export const scopes = ["api:v0", "offline_access", "profile:read", "library:read", "library:search", "credits:spend", "download"];

async function readJson(url, init = {}, fetcher = fetch) {
  const response = await fetcher(url, {
    ...init, redirect: "error", signal: AbortSignal.timeout(15000)
  });
  if (!response.ok) throw new Error("Suno OAuth HTTP " + response.status);
  return response.json();
}

export async function discover(fetcher = fetch) {
  const p = await readJson("https://api.suno.com/.well-known/oauth-protected-resource/mcp", {}, fetcher);
  if (p.resource !== resource || !p.authorization_servers?.includes(issuer)) throw new Error("Unexpected Suno resource or issuer");
  const m = await readJson("https://studio-api-prod.suno.com/.well-known/oauth-authorization-server/api/v2/external/oauth", {}, fetcher);
  if (m.issuer !== issuer ||
      m.authorization_endpoint !== issuer + "/authorize/" ||
      m.token_endpoint !== issuer + "/token/" ||
      !m.grant_types_supported?.includes("authorization_code") ||
      !m.grant_types_supported?.includes("refresh_token") ||
      !m.code_challenge_methods_supported?.includes("S256") ||
      !m.token_endpoint_auth_methods_supported?.includes("none") ||
      !scopes.every(s => p.scopes_supported?.includes(s) && m.scopes_supported?.includes(s))) {
    throw new Error("Suno OAuth metadata changed or requested grants unavailable");
  }
  return m;
}

// Caller must restrict initiation to the owner, persist state/verifier securely
// with a short TTL, and atomically consume state at callback. Never log them.
export function beginAuthorization({ clientId }) {
  if (!clientId) throw new Error("Registered Suno client ID required");
  const state = randomBytes(32).toString("base64url");
  const verifier = randomBytes(48).toString("base64url");
  const challenge = createHash("sha256").update(verifier).digest("base64url");
  const url = new URL(issuer + "/authorize/");
  url.search = new URLSearchParams({
    response_type: "code", client_id: clientId, redirect_uri: redirectUri,
    scope: scopes.join(" "), state, code_challenge: challenge,
    code_challenge_method: "S256", resource
  }).toString();
  return { url: url.href, state, verifier };
}

// Public OAuth client only. Caller must validate/consume state before exchange.
// Tokens must be encrypted at rest and never emitted to logs or chat.
async function token(fields, fetcher) {
  return readJson(issuer + "/token/", {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams(fields)
  }, fetcher);
}

export function exchangeCode({clientId, code, verifier}, fetcher = fetch) {
  if (!clientId || !code || !verifier) throw new Error("Missing authorization inputs");
  return token({grant_type:"authorization_code", client_id:clientId, code,
    code_verifier:verifier, redirect_uri:redirectUri, resource}, fetcher);
}

export function refresh({clientId, refreshToken}, fetcher = fetch) {
  if (!clientId || !refreshToken) throw new Error("Missing refresh inputs");
  return token({grant_type:"refresh_token", client_id:clientId,
    refresh_token:refreshToken, resource}, fetcher);
}
