# Common API and Profile Catalog

- Method: `POST`
- Endpoint: `https://hesapi.integrena.com/api/v1/cmd/bulk/profile/async`
- Content-Type: `application/json`
- Authentication: to be finalised
- Accepted response: `202 Accepted`
- Asynchronous results: profile-specific Kafka topic

| Profile | Profile name / topic | Profile OBIS |
|---|---|---|
| Instant Read | `INSTANTANEOUS_PROFILE` | `1.0.94.91.0.255` |
| Daily LP | `DAILY_LOAD_PROFILE` | `1.0.99.2.0.255` |
| Delta LP | `DELTA_LOAD_PROFILE` | `1.0.99.1.0.255` |
| Billing Data | `BILLING_PROFILE` | `1.0.98.1.0.255` |
