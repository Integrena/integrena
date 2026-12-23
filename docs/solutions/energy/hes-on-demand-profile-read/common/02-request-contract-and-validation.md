# Common Request Contract and Validation

Common request fields include `requestId`, `requestTimestamp`, `sourceSystem`, optional `keyReference`, `profileType` (`PROFILES`), `profileName`, `commandTo` (`Meter` or `HESDB`), optional priority/retry settings, optional `expiryTimestamp`, conditional `startDate`/`endDate`, and `devices[]` with `deviceId` and `trackingId`.

All timestamps use `YYYY-MM-DDTHH:mm:ss` without offset; proposed timezone is `Asia/Kolkata`. Proposed date range is start-inclusive/end-exclusive. `startDate` must precede `endDate`.
