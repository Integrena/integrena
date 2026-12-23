# Asynchronous Response Contract

Required fields: `requestId`, `trackingId`, `deviceId`, `profile`, `profileObis`, `responseFrom`, `status`, `hesDateTime`, `profileData`. Each capture has `meterDateTime` and `values`; each value has `unit`, `capturedDateTime`, `value` and dotted-notation `register`. Include `error.code` and `error.message` for failed, expired or partial outcomes.

Statuses: `SUCCESS`, `PARTIAL_SUCCESS`, `FAILED`, `EXPIRED`, `NO_DATA`. `profileData` is `[]` when no data is returned. `SUCCESS` is batch-level and does not necessarily mean command completion.
