# Synchronous Acknowledgement

Acceptance is not proof of successful retrieval. Accepted response is `202 Accepted` with `requestId`, `result: true`, `data`, `message` and `timestamp`. Validation rejection is `400 Bad Request` with `requestId`, `result: false`, empty `data`, `message`, `error.code`, `error.description` and `timestamp`.

Other statuses: `401/403` authentication/authorisation; `409` conflicting duplicate request ID; `429` request limit; `500/503` internal or unavailable service. Durable acceptance is required before returning 202. Equivalent replay should return the original acknowledgement without duplicate execution.
