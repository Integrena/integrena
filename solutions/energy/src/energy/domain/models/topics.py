"""Energy Utility Cell EventBus topic constants and module identity."""

from __future__ import annotations

from enum import StrEnum

ENERGY_MODULE_NAME = "energy"


class UtilityTopic(StrEnum):
    """Canonical EventBus topics in a dedicated Energy Utility Cell."""

    OUTAGES_REALTIME = "energy.outages.realtime"
    OUTAGES_DLQ = "energy.outages.dlq"
    COMMANDS_INBOUND = "energy.commands.inbound"
    COMMANDS_DLQ = "energy.commands.dlq"
    HES_COMMAND_RESPONSES = "energy.hes.command_responses"
    HES_COMMAND_RESPONSES_DLQ = "energy.hes.command_responses.dlq"
    AMI_INGEST_NOTIFICATIONS = "energy.ami.ingest_notifications"


__all__ = ["ENERGY_MODULE_NAME", "UtilityTopic"]
