#!/usr/bin/env bash
# Shared auth helpers for CDS smokes.
#
# Source from other scripts:
#   # shellcheck source=cds-smoke-auth.sh
#   source "$(dirname "$0")/cds-smoke-auth.sh"
#   cds_smoke_auth_init
#   seed_patient …
#   invoke …        # injects fhirServer + exchanged fhirAuthorization
#
# Env:
#   CDS_SMOKE_TOKEN_URL          Keycloak token endpoint
#   CDS_SMOKE_SEED_CLIENT_ID     client-credentials client used to seed HFS (default hfs-backend-client)
#   CDS_SMOKE_SEED_CLIENT_SECRET
#   CDS_SMOKE_EXCHANGE_CLIENT_ID / SECRET  atrius-cds-exchange
#   CDS_SMOKE_BFF_CLIENT_ID / SECRET       atrius-clinical-bff (password grant)
#   CDS_SMOKE_USERNAME / PASSWORD          clinician (default dr.demo / demo)
#   CDS_SMOKE_SESSION_TOKEN                skip password grant when set
#   CDS_SMOKE_TENANT_ID                    default atrius-gurugram
#   CDS_CLIENT_SIGNING_KEY                 ES384 PEM (default BFF dev key)
#   CDS_CLIENT_KEY_ID / CDS_CLIENT_ISSUER
#   CDS_SERVER_URL                         used to build JWT aud
#   CLINICAL_HFS_URL
#   CDS_SMOKE_SKIP_AUTH=1                  skip tokens (auth-disabled HFS only)

cds_smoke_b64url_decode() {
  python3 -c '
import sys, base64
s = sys.stdin.read().strip()
s += "=" * ((4 - len(s) % 4) % 4)
sys.stdout.buffer.write(base64.urlsafe_b64decode(s.encode()))
'
}

cds_smoke_jwt_payload() {
  local token="$1"
  python3 -c '
import sys, json, base64
tok = sys.argv[1]
part = tok.split(".")[1]
part += "=" * ((4 - len(part) % 4) % 4)
print(json.dumps(json.loads(base64.urlsafe_b64decode(part.encode()))))
' "$token"
}

cds_smoke_sign_jwt() {
  local aud="$1"
  local key="${CDS_CLIENT_SIGNING_KEY:-}"
  if [[ -z "$key" ]]; then
    local script_dir
    script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    for candidate in \
      "${script_dir}/../../atrius-bff/config/dev-cds-client-es384.pem" \
      "${HOME}/RustroverProjects/atrius-bff/config/dev-cds-client-es384.pem"; do
      if [[ -f "$candidate" ]]; then
        key="$candidate"
        break
      fi
    done
  fi
  if [[ -z "$key" || ! -f "$key" ]]; then
    echo "cds-smoke-auth: CDS client signing key not found (set CDS_CLIENT_SIGNING_KEY)" >&2
    return 1
  fi
  node "${SCRIPT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}/cds-sign-client-jwt.mjs" \
    --key "$key" \
    --kid "${CDS_CLIENT_KEY_ID:-atrius-bff-cds-dev}" \
    --iss "${CDS_CLIENT_ISSUER:-http://localhost:8084}" \
    --aud "$aud" \
    --tenant "${CDS_SMOKE_TENANT_ID}"
}

cds_smoke_password_grant() {
  if [[ -n "${CDS_SMOKE_SESSION_TOKEN:-}" ]]; then
    CDS_SMOKE_SESSION_TOKEN_VALUE="$CDS_SMOKE_SESSION_TOKEN"
    return 0
  fi
  local resp
  resp="$(curl -skS -X POST "$CDS_SMOKE_TOKEN_URL" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    --data-urlencode "grant_type=password" \
    --data-urlencode "client_id=${CDS_SMOKE_BFF_CLIENT_ID}" \
    --data-urlencode "client_secret=${CDS_SMOKE_BFF_CLIENT_SECRET}" \
    --data-urlencode "username=${CDS_SMOKE_USERNAME}" \
    --data-urlencode "password=${CDS_SMOKE_PASSWORD}" \
    --data-urlencode "scope=openid" 2>&1)" || {
    echo "cds-smoke-auth: clinician password grant failed" >&2
    echo "$resp" >&2
    return 1
  }
  CDS_SMOKE_SESSION_TOKEN_VALUE="$(echo "$resp" | jq -r '.access_token // empty')"
  if [[ -z "$CDS_SMOKE_SESSION_TOKEN_VALUE" ]]; then
    echo "cds-smoke-auth: no clinician access_token (MFA may block password grant; export CDS_SMOKE_SESSION_TOKEN):" >&2
    echo "$resp" | jq . >&2 || echo "$resp" >&2
    return 1
  fi
}

cds_smoke_exchange_token() {
  local scopes="$1"
  local resp
  local -a aud=()
  if [[ -n "${CDS_SMOKE_HFS_AUDIENCE:-}" ]]; then
    aud=(--data-urlencode "audience=${CDS_SMOKE_HFS_AUDIENCE}")
  fi
  resp="$(curl -skS -X POST "$CDS_SMOKE_TOKEN_URL" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    --data-urlencode "grant_type=urn:ietf:params:oauth:grant-type:token-exchange" \
    --data-urlencode "client_id=${CDS_SMOKE_EXCHANGE_CLIENT_ID}" \
    --data-urlencode "client_secret=${CDS_SMOKE_EXCHANGE_CLIENT_SECRET}" \
    --data-urlencode "subject_token=${CDS_SMOKE_SESSION_TOKEN_VALUE}" \
    --data-urlencode "subject_token_type=urn:ietf:params:oauth:token-type:access_token" \
    --data-urlencode "requested_token_type=urn:ietf:params:oauth:token-type:access_token" \
    "${aud[@]}" \
    --data-urlencode "scope=${scopes}" 2>&1)" || {
    echo "cds-smoke-auth: token exchange failed" >&2
    echo "$resp" >&2
    return 1
  }
  CDS_SMOKE_ACCESS_TOKEN="$(echo "$resp" | jq -r '.access_token // empty')"
  CDS_SMOKE_EXPIRES_IN="$(echo "$resp" | jq -r '.expires_in // 300')"
  CDS_SMOKE_GRANTED_SCOPE="$(echo "$resp" | jq -r '.scope // empty')"
  if [[ -z "$CDS_SMOKE_ACCESS_TOKEN" ]]; then
    echo "cds-smoke-auth: token exchange returned no access_token:" >&2
    echo "$resp" | jq . >&2 || echo "$resp" >&2
    return 1
  fi
}

# Exchange again for one service. cds-server refuses any user/ scope outside
# that service's fhirScopes, so the smoke cannot reuse one broad token.
cds_smoke_exchange_for_service() {
  local svc="$1"
  if [[ "${CDS_SMOKE_SKIP_AUTH:-0}" == "1" ]]; then
    return 0
  fi
  local scopes
  scopes="$(cds_smoke_service_scopes "$svc")" || return 1
  cds_smoke_exchange_token "openid ${scopes}"
}

cds_smoke_service_scopes() {
  local svc="$1"
  local jwt discovery
  jwt="$(cds_smoke_sign_jwt "${CDS_SERVER_URL%/}/cds-services")" || return 1
  discovery="$(curl -sS -H "Authorization: Bearer ${jwt}" "${CDS_SERVER_URL%/}/cds-services")" || return 1
  printf '%s' "$discovery" | jq -r --arg id "$svc" '
    .services[] | select(.id == $id)
    | (.extension["https://atrius.in/fhir/cds-hooks/extension/fhir-scopes"] // [])
    | join(" ")
  '
}

cds_smoke_auth_init() {
  CLINICAL="${CLINICAL_HFS_URL:-http://127.0.0.1:8082}"
  clinical="${CLINICAL%/}"
  CDS_SMOKE_TENANT_ID="${CDS_SMOKE_TENANT_ID:-atrius-gurugram}"
  CDS_SMOKE_TOKEN_URL="${CDS_SMOKE_TOKEN_URL:-https://localhost:8443/realms/fhir/protocol/openid-connect/token}"
  CDS_SMOKE_SEED_CLIENT_ID="${CDS_SMOKE_SEED_CLIENT_ID:-hfs-backend-client}"
  CDS_SMOKE_SEED_CLIENT_SECRET="${CDS_SMOKE_SEED_CLIENT_SECRET:-hfs-backend-secret}"
  CDS_SMOKE_EXCHANGE_CLIENT_ID="${CDS_SMOKE_EXCHANGE_CLIENT_ID:-atrius-cds-exchange}"
  CDS_SMOKE_EXCHANGE_CLIENT_SECRET="${CDS_SMOKE_EXCHANGE_CLIENT_SECRET:-atrius-cds-exchange-secret}"
  CDS_SMOKE_BFF_CLIENT_ID="${CDS_SMOKE_BFF_CLIENT_ID:-atrius-clinical-bff}"
  CDS_SMOKE_BFF_CLIENT_SECRET="${CDS_SMOKE_BFF_CLIENT_SECRET:-atrius-clinical-bff-secret}"
  CDS_SMOKE_USERNAME="${CDS_SMOKE_USERNAME:-dr.demo}"
  CDS_SMOKE_PASSWORD="${CDS_SMOKE_PASSWORD:-demo}"
  CDS_SMOKE_HFS_AUDIENCE="${CDS_SMOKE_HFS_AUDIENCE-hfs-api}"
  CDS_SMOKE_SCOPE="${CDS_SMOKE_SCOPE:-openid user/Patient.rs user/Observation.rs user/Condition.rs user/Encounter.rs user/Procedure.rs user/Medication.rs user/MedicationRequest.rs user/ServiceRequest.rs user/QuestionnaireResponse.rs user/DiagnosticReport.rs user/MedicationAdministration.rs user/Task.rs user/Immunization.rs}"
  CDS_SMOKE_SUBJECT="${CDS_SMOKE_SUBJECT:-Practitioner/dr-patel}"
  CDS_SMOKE_ACCESS_TOKEN=""
  CDS_SMOKE_SEED_TOKEN=""
  CDS_SMOKE_EXPIRES_IN=300
  CDS_SMOKE_SESSION_TOKEN_VALUE=""
  CDS_SERVER_URL="${CDS_SERVER_URL:-http://127.0.0.1:8095}"

  if [[ "${CDS_SMOKE_SKIP_AUTH:-0}" == "1" ]]; then
    echo "cds-smoke-auth: CDS_SMOKE_SKIP_AUTH=1 — no bearer token" >&2
    return 0
  fi

  local probe
  probe="$(curl -sS -o /dev/null -w '%{http_code}' "$clinical/Patient/cds-smoke-auth-probe" || true)"
  if [[ "$probe" != "401" && "$probe" != "403" ]]; then
    echo "cds-smoke-auth: clinical HFS returned HTTP $probe without auth — skipping token" >&2
    return 0
  fi

  local resp
  resp="$(curl -skS -X POST "$CDS_SMOKE_TOKEN_URL" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    --data-urlencode "grant_type=client_credentials" \
    --data-urlencode "client_id=${CDS_SMOKE_SEED_CLIENT_ID}" \
    --data-urlencode "client_secret=${CDS_SMOKE_SEED_CLIENT_SECRET}" 2>&1)" || {
    echo "cds-smoke-auth: seed token request failed" >&2
    echo "$resp" >&2
    return 1
  }
  CDS_SMOKE_SEED_TOKEN="$(echo "$resp" | jq -r '.access_token // empty')"
  if [[ -z "$CDS_SMOKE_SEED_TOKEN" ]]; then
    echo "cds-smoke-auth: no seed access_token:" >&2
    echo "$resp" | jq . >&2 || echo "$resp" >&2
    return 1
  fi

  cds_smoke_password_grant || return 1
  cds_smoke_exchange_token "$CDS_SMOKE_SCOPE" || return 1
  echo "cds-smoke-auth: exchanged Bearer token (expires_in=${CDS_SMOKE_EXPIRES_IN}s, tenant=${CDS_SMOKE_TENANT_ID})" >&2
}

# Merge fhirServer + exchanged fhirAuthorization into a CDS Hooks request JSON object.
cds_smoke_inject_fhir_auth() {
  if [[ -z "${CDS_SMOKE_ACCESS_TOKEN:-}" ]]; then
    cat
    return 0
  fi
  jq --arg tok "$CDS_SMOKE_ACCESS_TOKEN" \
     --arg server "$clinical" \
     --arg scope "${CDS_SMOKE_GRANTED_SCOPE:-$CDS_SMOKE_SCOPE}" \
     --arg sub "$CDS_SMOKE_SUBJECT" \
     --argjson exp "${CDS_SMOKE_EXPIRES_IN:-300}" \
     '.
      + {
          fhirServer: $server,
          fhirAuthorization: {
            access_token: $tok,
            token_type: "Bearer",
            expires_in: $exp,
            scope: $scope,
            subject: $sub
          }
        }'
}

cds_smoke_preflight_search() {
  local code
  local -a auth=()
  local tok="${CDS_SMOKE_SEED_TOKEN:-${CDS_SMOKE_ACCESS_TOKEN:-}}"
  if [[ -n "$tok" ]]; then
    auth=(-H "Authorization: Bearer ${tok}")
  fi
  code="$(curl -sS -o /dev/null -w '%{http_code}' "${auth[@]}" \
    "$clinical/Observation?_count=1" || true)"
  if [[ "$code" == "503" ]]; then
    echo "cds-smoke-auth: WARN clinical Observation search returned HTTP 503." >&2
    echo "  Elasticsearch is likely down; PlanDefinition/\$apply CQL retrieve falls through to HFS search" >&2
    echo "  and conditions fail → cds-server emits critical fallback cards ('… — active')." >&2
    echo "  Start ES (or the HFS compose stack) and re-run." >&2
    return 1
  fi
  return 0
}
