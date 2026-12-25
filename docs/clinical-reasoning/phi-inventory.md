# PHI inventory for CDS and analytics

Patient data in the clinical-reasoning path sits only in the places listed here. Correlation in logs uses `tenant`, `service_id`, and `hook_instance`. No cds-server log line carries a patient id, encounter id, token, `userComment`, or prefetch body.

## Per request (memory only)

| Place | What | Lifetime |
|---|---|---|
| cds-server invoke | Prefetch Bundle, `fhirAuthorization` bearer, `context.patientId` / `encounterId` | One HTTP request |
| JVM sidecar | Same prefetch and clinical bearer from the request body | One evaluate / `$apply` / measure call |
| cr-analytics | `patientId` / `patientIds` on measure and cohort requests | One HTTP request |

The KR, HTS, and sidecar library / PlanDefinition caches hold knowledge artifacts only. They do not store patient data.

## cds-server process memory

The invocation ledger keys issued card UUIDs to tenant, service id, `hookInstance`, patient id, encounter id, practitioner `userId`, PlanDefinition `url|version`, plan action ids, and the draft-orders digest. Entries expire after 12 hours, the map is capped at 100,000 entries, and a restart drops the ledger. Feedback for a card issued before a restart is 404.

## BFF Redis

Exchanged CDS tokens live under `bff:cds-token:{tenant}:{session}:{service}` until 30 seconds before `exp`. Discovery is cached in BFF process memory for 60 seconds per tenant.

## Tenant clinical HFS

| Resource | Writer | Why |
|---|---|---|
| `GuidanceResponse` | cds-server, tenant service token | Card feedback |
| `Flag` | cds-server, tenant service token | Critical-lab subscription cards |
| `MeasureReport` | cr-analytics, tenant service token | Measure evaluate persist |
| `Group` | cr-analytics, tenant service token | Cohort materialization |

cds-server and cr-analytics never send `X-Tenant-ID`. The service token's `tenant_id` claim selects the hospital database.
