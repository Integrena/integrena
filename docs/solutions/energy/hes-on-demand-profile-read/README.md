# HES On-Demand Profile Read — Integration Specifications

**Source specification:** Version 1.2 (Draft), 22 December 2026

## Purpose

This package contains eight standalone implementation specifications. Each file describes one profile and one data source, including the complete request, synchronous accepted/rejected responses, asynchronous success/failure responses, validation, retry/expiry, Kafka behaviour and implementation checklist.

A developer implementing one use case should not need to read another document.

## Eight use cases

| Profile | Source | Specification |
|---|---|---|
| Instant Read | Meter | [instant-read-meter.md](use-cases/instant-read-meter.md) |
| Instant Read | HESDB | [instant-read-hesdb.md](use-cases/instant-read-hesdb.md) |
| Daily Load Profile | Meter | [daily-load-profile-meter.md](use-cases/daily-load-profile-meter.md) |
| Daily Load Profile | HESDB | [daily-load-profile-hesdb.md](use-cases/daily-load-profile-hesdb.md) |
| Delta Load Profile | Meter | [delta-load-profile-meter.md](use-cases/delta-load-profile-meter.md) |
| Delta Load Profile | HESDB | [delta-load-profile-hesdb.md](use-cases/delta-load-profile-hesdb.md) |
| Billing Profile | Meter | [billing-profile-meter.md](use-cases/billing-profile-meter.md) |
| Billing Profile | HESDB | [billing-profile-hesdb.md](use-cases/billing-profile-hesdb.md) |

## Profile mapping

| Profile | Profile name / Kafka topic | Profile OBIS |
|---|---|---|
| Instant Read | `INSTANTANEOUS_PROFILE` | `1.0.94.91.0.255` |
| Daily LP | `DAILY_LOAD_PROFILE` | `1.0.99.2.0.255` |
| Delta LP | `DELTA_LOAD_PROFILE` | `1.0.99.1.0.255` |
| Billing Data | `BILLING_PROFILE` | `1.0.98.1.0.255` |

## Common references

The `common/` directory contains reference copies for cross-use-case maintenance. It is not required reading for implementing an individual use case because each use-case file includes the relevant contracts and rules.

## Important source gaps

The source specification provides a dedicated HESDB example for Instant Read only. It states that Daily LP, Delta LP and Billing Data support Meter or HESDB, but provides detailed examples only for Meter for those profiles.

The three HESDB examples added here are explicitly marked illustrative. They are based on the common contract and corresponding profile capture shape; they require HES-team confirmation before becoming normative.

Authentication, timezone, attempt timeout, retry limits/defaults, bulk/message limits, retention, OBIS/register mappings and completion mechanism remain open decisions. This reorganisation does not silently approve them.
