# HES On-Demand Profile Read — Standalone Design & Flow Documents

Each file below is a self-contained technical design and execution flow document for **one** profile and **one** command destination (`Meter` or `HESDB`), matching the eight functional specifications in [../use-cases/](../use-cases/billing-profile-hesdb.md).

## Eight Design & Flow Documents

| Profile | Source | Profile OBIS | Kafka Topic | Date Window | Design & Flow Document |
|---|---|---|---|---|---|
| Instant Read | `Meter` | `1.0.94.91.0.255` | `INSTANTANEOUS_PROFILE` | **Omitted** | [instant-read-meter.md](instant-read-meter.md) |
| Instant Read | `HESDB` | `1.0.94.91.0.255` | `INSTANTANEOUS_PROFILE` | **Required** `[startDate, endDate)` | [instant-read-hesdb.md](instant-read-hesdb.md) |
| Daily Load Profile | `Meter` | `1.0.99.2.0.255` | `DAILY_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [daily-load-profile-meter.md](daily-load-profile-meter.md) |
| Daily Load Profile | `HESDB` | `1.0.99.2.0.255` | `DAILY_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [daily-load-profile-hesdb.md](daily-load-profile-hesdb.md) |
| Delta Load Profile | `Meter` | `1.0.99.1.0.255` | `DELTA_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [delta-load-profile-meter.md](delta-load-profile-meter.md) |
| Delta Load Profile | `HESDB` | `1.0.99.1.0.255` | `DELTA_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [delta-load-profile-hesdb.md](delta-load-profile-hesdb.md) |
| Billing Profile | `Meter` | `1.0.98.1.0.255` | `BILLING_PROFILE` | **Required** `[startDate, endDate)` | [billing-profile-meter.md](billing-profile-meter.md) |
| Billing Profile | `HESDB` | `1.0.98.1.0.255` | `BILLING_PROFILE` | **Required** `[startDate, endDate)` | [billing-profile-hesdb.md](billing-profile-hesdb.md) |

## Shared Energy Master-Data Design
- [OBIS Code Catalog](../../obis-code-catalog.md) — 3-tier DB-backed `obis_code_definitions` master-data table, plain-English operator descriptions, Admin CRUD/import APIs, and TTL-cached runtime lookup.
