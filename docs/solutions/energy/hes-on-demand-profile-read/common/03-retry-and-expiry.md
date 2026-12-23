# Retry and Expiry

Retry limits apply independently to each device command. `retryCount` counts additional attempts after the initial attempt. If omitted with expiry supplied, use time-based retries; if both retryCount and expiry are omitted, effective retry count is zero. Explicit `"0"` means initial attempt only. Proposed retry interval default is 15 minutes. Count exhaustion yields `FAILED`; expiry exhaustion yields `EXPIRED`. Every attempt needs a bounded timeout, to be agreed.
