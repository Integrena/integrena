"""Unit tests for Open-Closed PipelineStageMetricKind strategy registry completeness."""

from __future__ import annotations

import pytest

from connections import PipelineStageMetricKind
from http_api.observability.pipeline_metrics import _STAGE_METRIC_HANDLERS


@pytest.mark.unit
def test_pipeline_metrics_registry_covers_every_stage_metric_kind() -> None:
    expected = set(PipelineStageMetricKind)
    registered = set(_STAGE_METRIC_HANDLERS.keys())
    assert registered == expected
