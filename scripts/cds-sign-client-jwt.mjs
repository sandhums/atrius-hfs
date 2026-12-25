#!/usr/bin/env node
// Sign a BFF-style CDS Hooks client JWT (ES384) for smokes.
// Usage:
//   node scripts/cds-sign-client-jwt.mjs --key PATH --kid KID --iss ISS --aud AUD --tenant TENANT
import { createPrivateKey, randomUUID, sign } from "node:crypto";
import { readFileSync } from "node:fs";

function arg(name, fallback = "") {
  const idx = process.argv.indexOf(`--${name}`);
  if (idx >= 0 && process.argv[idx + 1]) return process.argv[idx + 1];
  return fallback;
}

const keyPath = arg("key");
const kid = arg("kid", "atrius-bff-cds-dev");
const iss = arg("iss", "http://localhost:8084");
const aud = arg("aud");
const tenant = arg("tenant", "atrius-gurugram");
const sub = arg("sub", "atrius-clinical-bff");
if (!keyPath || !aud) {
  console.error("usage: cds-sign-client-jwt.mjs --key PATH --aud URL [--kid KID] [--iss ISS] [--tenant TENANT]");
  process.exit(2);
}

const now = Math.floor(Date.now() / 1000);
const header = Buffer.from(JSON.stringify({ alg: "ES384", typ: "JWT", kid })).toString("base64url");
const payload = Buffer.from(
  JSON.stringify({
    iss,
    sub,
    aud,
    exp: now + 60,
    iat: now,
    jti: randomUUID(),
    tenant,
  }),
).toString("base64url");
const signingInput = `${header}.${payload}`;
const key = createPrivateKey(readFileSync(keyPath));
const signature = sign("sha384", Buffer.from(signingInput), {
  key,
  dsaEncoding: "ieee-p1363",
}).toString("base64url");
process.stdout.write(`${signingInput}.${signature}\n`);
