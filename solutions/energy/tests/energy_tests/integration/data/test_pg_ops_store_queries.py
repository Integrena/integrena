"""Narrow PostgreSQL integration tests for SqlAlchemyEnergyOpsStore and workflow enricher."""

from __future__ import annotations

from datetime import timedelta

import pytest

from database import DatabaseProvider
from energy.data.read_models import SqlAlchemyEnergyOpsStore
from energy.data.read_models.record_lineage import EnergyRecordLineageResolver
from energy.data.read_models.workflow_enricher import EnergyWorkflowPipelineEnricher
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.orphan_rules import ENERGY_ORPHAN_CHECK_RULES
from http_api import (
    EntityRecordsFilterDto,
    PiiVisibilityMode,
    PlatformEntityCatalogService,
    SqlAlchemyGenericEntityStore,
)

from ._pg_ops_fixtures import seeded_ops_store_data


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_energy_ops_store_queries_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with seeded_ops_store_data(db_provider) as (sp_provider, seed):
        store = SqlAlchemyEnergyOpsStore(db_provider=sp_provider)
        enricher = EnergyWorkflowPipelineEnricher(db_provider=sp_provider)

        metrics = await store.get_24h_health_metrics(since_utc=seed.now - timedelta(hours=24))
        assert metrics.raw_rows_24h >= 10

        batches_page = await store.list_batches(correlation_id=seed.corr_id)
        assert batches_page.total_count == 1
        assert await store.get_batch_by_id(seed.batch.id) is not None

        jobs_page = await store.list_extraction_jobs(requested_by_system="oracle_mdm")
        assert jobs_page.total_count >= 1
        assert await store.get_extraction_job_by_id(seed.job.id) is not None
        job_with_slices = await store.get_extraction_job_with_slices(seed.job.id)
        assert job_with_slices is not None
        assert len(job_with_slices[1]) == 1
        assert await store.get_extraction_job_with_slices("ig_job_missing_none") is None
        assert await store.get_extraction_slice_by_id(seed.slc.id) is not None

        event_page = await store.list_meter_events(meter_serial=seed.meter_serial)
        assert event_page.total_count == 1

        ctx = await enricher.resolve_workflow_context(
            workflow_id=seed.job.temporal_workflow_id,
            workflow_type="energy.MdmHesExtractWorkflow",
            correlation_id=seed.corr_id,
        )
        assert ctx is not None
        assert ctx.correlation_id == seed.corr_id
        assert ctx.pipeline_summary is not None
        assert len(ctx.batch_records) == 1
        assert (
            await enricher.resolve_workflow_context(
                workflow_id="wf-missing-extract-none",
                workflow_type="energy.MdmHesExtractWorkflow",
                correlation_id="corr-missing-none",
            )
            is None
        )
        batch_records = enricher.extract_batch_records(
            deliveries=(seed.oms_dlv,),
            raw_event=None,
            workflow_type="energy.OutageEscalationSweepWorkflow",
        )
        assert len(batch_records) == 1
        assert batch_records[0].record_id == seed.meter_event.id


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_generic_entity_store_queries_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with seeded_ops_store_data(db_provider) as (sp_provider, seed):
        ops_store = SqlAlchemyEnergyOpsStore(db_provider=sp_provider)
        generic_store = SqlAlchemyGenericEntityStore(db_provider=sp_provider)
        svc = PlatformEntityCatalogService(
            specs=ENERGY_ENTITY_TABLE_SPECS,
            orphan_rules=ENERGY_ORPHAN_CHECK_RULES,
            entity_store=generic_store,
            lineage_resolver=EnergyRecordLineageResolver(ops_store=ops_store),
        )

        entities = (await svc.list_entities()).unwrap()
        counts = {e.spec.entity_key: e.total_count for e in entities}
        assert counts["meter_assets"] >= 1
        assert counts["meter_events"] >= 1
        assert counts["service_orders"] >= 1
        assert counts["work_orders"] >= 1
        assert counts["interval_readings"] >= 0

        meters_page = (
            await svc.list_entity_records(
                EntityRecordsFilterDto(
                    entity_key="meter_assets",
                    query=seed.meter_serial,
                ),
                operator=None,
            )
        ).unwrap()
        assert meters_page.total_count == 1
        assert meters_page.rows[0]["meter_serial"] == seed.meter_serial

        events_page = (
            await svc.list_entity_records(
                EntityRecordsFilterDto(
                    entity_key="meter_events",
                    extra_filters={"event_category": "OUTAGE", "hes_vendor": "landis_gyr"},
                ),
                operator=None,
            )
        ).unwrap()
        assert events_page.total_count >= 1

        detail = (
            await svc.get_entity_record_detail(
                entity_key="meter_assets",
                record_id=seed.meter_serial,
                visibility_mode=PiiVisibilityMode.MASKED,
                operator=None,
            )
        ).unwrap()
        assert detail.data["meter_serial"] == seed.meter_serial
        context_items = detail.lineage["context_items"]
        assert isinstance(context_items, list)
        context_by_key = {item["key"]: item for item in context_items if isinstance(item, dict)}
        assert context_by_key["service_point_code"]["value"] == seed.sp_id

        orphans = (await svc.get_orphan_quality_report()).unwrap()
        assert len(orphans.checks) == 5
        assert orphans.total_orphan_count >= 0
