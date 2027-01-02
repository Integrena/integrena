"""Pure unit tests for seedwork wire-protocol and universal replay enumerations."""

from __future__ import annotations

import pytest

from seedwork import ConnectionProtocol, ReplayKind


@pytest.mark.unit
def test_connection_protocol_exposes_canonical_wire_protocols() -> None:
    assert {p.value for p in ConnectionProtocol} == {"REST", "SOAP", "SFTP", "WEBHOOK", "KAFKA"}


@pytest.mark.unit
def test_replay_kind_exposes_universal_replay_modes() -> None:
    assert {k.value for k in ReplayKind} == {
        "SLICE_REPLAY",
        "BRONZE_REPLAY",
        "RAW_EVENT_REPLAY",
        "QUARANTINE_REPROCESS",
        "DELIVERY_REPLAY",
    }
