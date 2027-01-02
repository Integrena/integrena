# Golden Temporal Workflow History Fixtures (Append-Only)

This directory contains immutable, sanitized Temporal `WorkflowHistory` JSON snapshots for every
built-in Energy workflow in `solutions/energy/workflows` and platform notification workflow in `platform/notification`:

- `mdm_hes_extract_v1.json` (`energy.MdmHesExtractWorkflow`)
- `mdm_hes_extract_response_v1.json` (`energy.MdmHesExtractResponseWorkflow`)
- `outage_escalation_sweep_v1.json` (`energy.OutageEscalationSweepWorkflow`)
- `connection_entity_sync.json` (`platform.ConnectionEntitySyncWorkflow`)
- `entity_initial_push_v1.json` (`platform.EntityInitialPushWorkflow`)
- `remote_disconnect_v1.json` (`energy.RemoteDisconnectWorkflow`)
- `remote_disconnect_response_v1.json` (`energy.RemoteDisconnectResponseWorkflow`)
- `instantaneous_hesdb_profile_read_v1.json` (`energy.InstantaneousHesdbProfileReadWorkflow`)
- `instantaneous_hesdb_profile_response_v1.json` (`energy.InstantaneousHesdbProfileResponseWorkflow`)
- `instantaneous_meter_profile_read_v1.json` (`energy.InstantaneousMeterProfileReadWorkflow`)
- `instantaneous_meter_profile_response_v1.json` (`energy.InstantaneousMeterProfileResponseWorkflow`)
- `daily_load_hesdb_profile_read_v1.json` (`energy.DailyLoadHesdbProfileReadWorkflow`)
- `daily_load_hesdb_profile_response_v1.json` (`energy.DailyLoadHesdbProfileResponseWorkflow`)
- `daily_load_meter_profile_read_v1.json` (`energy.DailyLoadMeterProfileReadWorkflow`)
- `daily_load_meter_profile_response_v1.json` (`energy.DailyLoadMeterProfileResponseWorkflow`)
- `delta_load_hesdb_profile_read_v1.json` (`energy.DeltaLoadHesdbProfileReadWorkflow`)
- `delta_load_hesdb_profile_response_v1.json` (`energy.DeltaLoadHesdbProfileResponseWorkflow`)
- `delta_load_meter_profile_read_v1.json` (`energy.DeltaLoadMeterProfileReadWorkflow`)
- `delta_load_meter_profile_response_v1.json` (`energy.DeltaLoadMeterProfileResponseWorkflow`)
- `billing_hesdb_profile_read_v1.json` (`energy.BillingHesdbProfileReadWorkflow`)
- `billing_hesdb_profile_response_v1.json` (`energy.BillingHesdbProfileResponseWorkflow`)
- `billing_meter_profile_read_v1.json` (`energy.BillingMeterProfileReadWorkflow`)
- `billing_meter_profile_response_v1.json` (`energy.BillingMeterProfileResponseWorkflow`)
- `replay.json` (`energy.ReplayWorkflow`)
- `correlation_expiry_sweep_v1.json` (`platform.CorrelationExpirySweepWorkflow`)
- `notification_dispatch.json` (`platform.NotificationDispatchWorkflow`)
- `critical_notification_dispatch.json` (`platform.CriticalNotificationDispatchWorkflow`)

## Policy (Non-Negotiable)

- **Never overwrite an existing `*_vN.json` history** to make a breaking workflow change pass CI.
- Wrap breaking workflow changes in `workflow.patched("<patch-id>")` (or Temporal Worker Versioning)
  so all existing archived histories continue to replay cleanly, then **append** a new `*_v{N+1}.json`
  fixture for the new execution path.
- Executed automatically on every PR by:
  ```bash
  uv run python -m gridtwin.replay_gate.cli \
    --history-dir apps/gridtwin/tests/fixtures/temporal_histories \
    --require-all-workflows
  ```
