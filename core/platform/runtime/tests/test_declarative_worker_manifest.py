"""Pure unit tests for declarative ModuleManifest worker auto-wiring."""

from __future__ import annotations

from collections.abc import Mapping

import pytest

from config import RuntimeSettings
from runtime import ActivityRegistrationSpec, CallableRef, ModuleManifest, StreamTriggerSpec
from runtime.worker import RuntimeContext, resolve_worker_modules
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue


class _SampleWorkflow:
    pass


class _SampleActivities:
    def __init__(self, label: str) -> None:
        self.label = label


def _build_sample_activities(_context: RuntimeContext) -> tuple[object, ...]:
    return (_SampleActivities("one"), _SampleActivities("two"))


def _sample_startup_validator(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None = None,
) -> None:
    if not settings.instance_id:
        raise ValueError("instance_id required")


@pytest.mark.unit
def test_stream_trigger_validates_vendor_key_path_only_for_signal_mode() -> None:
    trigger = StreamTriggerSpec(
        trigger_name="hes_cb",
        topic="hes.responses",
        consumer_group="cg-1",
        workflow_type_name="demo.Wf",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name="cb_result",
        correlation_key_path="command_id",
        vendor_key_path="hes_vendor",
    )
    assert trigger.vendor_key_path == "hes_vendor"

    with pytest.raises(ValueError, match="vendor_key_path"):
        StreamTriggerSpec(
            trigger_name="sync_trig",
            topic="events",
            consumer_group="cg-2",
            workflow_type_name="demo.Wf",
            task_queue=WorkflowTaskQueue.CRITICAL,
            dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
            vendor_key_path="hes_vendor",
        )


@pytest.mark.unit
def test_resolve_worker_modules_synthesizes_declarative_spec() -> None:
    manifest = ModuleManifest(
        name="demo",
        workflow_classes=(CallableRef(__name__, "_SampleWorkflow"),),
        activity_registrations=(
            ActivityRegistrationSpec(
                factory=CallableRef(__name__, "_build_sample_activities"),
                name="sample",
            ),
        ),
        startup_validators=(CallableRef(__name__, "_sample_startup_validator"),),
    )

    specs = resolve_worker_modules((manifest,))
    assert len(specs) == 1
    spec = specs[0]
    assert spec.name == "demo"
    assert spec.workflow_classes == (_SampleWorkflow,)
    assert spec.validate_startup_config is not None
    spec.validate_startup_config(RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), None)
