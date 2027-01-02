# Kafka Delivery and Completion

Topics: `INSTANTANEOUS_PROFILE`, `DAILY_LOAD_PROFILE`, `DELTA_LOAD_PROFILE`, `BILLING_PROFILE`. Message key is `deviceId`. Delivery is at least once; consumers must deduplicate. Maintain device-level ordering within each profile topic.

A batch-level SUCCESS is not a terminal completion signal. A separate `PROFILE_COMMAND_STATUS` topic is proposed but pending approval. Proposed deduplication key: `requestId + trackingId + deviceId + profileObis + profileData[].meterDateTime`.
