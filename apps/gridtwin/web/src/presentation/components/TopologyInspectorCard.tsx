/** Tabbed Live Electrical Topology Inspector using @integrena/ui DataTable grids. */

import * as React from 'react';
import { toast } from 'sonner';
import {
  DataTable,
  FormSection,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { useTwinMutations } from '@/application/use-twin-queries';
import type { TopologySnapshot } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import {
  buildFeederColumns,
  buildMeterColumns,
  buildTransformerColumns,
} from '@/presentation/components/topology-columns';

export function TopologyInspectorCard({ topology }: { readonly topology: TopologySnapshot }) {
  const { tripTransformer, restoreTransformer, tripFeeder, restoreFeeder, updateMeterState } =
    useTwinMutations();
  const [meterSearch, setMeterSearch] = React.useState('');

  const filteredMeters = React.useMemo(() => {
    const query = meterSearch.trim().toLowerCase();
    if (!query) return topology.meters;
    return topology.meters.filter(
      (m) =>
        m.meterSerial.toLowerCase().includes(query) ||
        m.hesVendor.toLowerCase().includes(query) ||
        m.breakerState.toLowerCase().includes(query) ||
        m.commsState.toLowerCase().includes(query),
    );
  }, [meterSearch, topology.meters]);

  const transformerColumns = React.useMemo(
    () =>
      buildTransformerColumns({
        isTripPending: tripTransformer.isPending,
        isRestorePending: restoreTransformer.isPending,
        onTrip: (id) =>
          tripTransformer.mutate(id, {
            onSuccess: () => toast.warning(`Tripped ${id}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
        onRestore: (id) =>
          restoreTransformer.mutate(id, {
            onSuccess: () => toast.success(`Restored ${id}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
      }),
    [restoreTransformer, tripTransformer],
  );

  const feederColumns = React.useMemo(
    () =>
      buildFeederColumns({
        isTripPending: tripFeeder.isPending,
        isRestorePending: restoreFeeder.isPending,
        onTrip: (id) =>
          tripFeeder.mutate(id, {
            onSuccess: () => toast.warning(`Tripped ${id}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
        onRestore: (id) =>
          restoreFeeder.mutate(id, {
            onSuccess: () => toast.success(`Restored ${id}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
      }),
    [restoreFeeder, tripFeeder],
  );

  const meterColumns = React.useMemo(
    () =>
      buildMeterColumns({
        isPending: updateMeterState.isPending,
        onToggleComms: (meter) =>
          updateMeterState.mutate(
            {
              meterSerial: meter.meterSerial,
              commsState: meter.commsState === 'ONLINE' ? 'SILENT_DROP' : 'ONLINE',
            },
            {
              onSuccess: () => toast.info(`Updated comms for ${meter.meterSerial}`),
              onError: (err) => toast.error(formatTwinError(err)),
            },
          ),
        onToggleTheft: (meter) =>
          updateMeterState.mutate(
            {
              meterSerial: meter.meterSerial,
              theftBypassRatio: meter.theftBypassRatio > 0 ? 0.0 : 0.65,
            },
            {
              onSuccess: () => toast.info(`Toggled theft on ${meter.meterSerial}`),
              onError: (err) => toast.error(formatTwinError(err)),
            },
          ),
      }),
    [updateMeterState],
  );

  return (
    <FormSection title="Live Electrical Topology Inspector">
      <Tabs defaultValue="transformers">
        <TabsList variant="underline">
          <TabsTrigger variant="underline" value="transformers">
            Transformers ({topology.transformers.length})
          </TabsTrigger>
          <TabsTrigger variant="underline" value="feeders">
            Feeders ({topology.feeders.length})
          </TabsTrigger>
          <TabsTrigger variant="underline" value="meters">
            Meters ({topology.meters.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="transformers" className="pt-4">
          <DataTable
            variant="grid"
            maxHeight="none"
            data={topology.transformers}
            columns={transformerColumns}
            getRowId={(tx) => tx.transformerId}
            ariaLabel="Transformers topology table"
            emptyTitle="No transformers found"
            emptyDescription="No transformers exist in this utility namespace."
          />
        </TabsContent>

        <TabsContent value="feeders" className="pt-4">
          <DataTable
            variant="grid"
            maxHeight="none"
            data={topology.feeders}
            columns={feederColumns}
            getRowId={(fdr) => fdr.feederId}
            ariaLabel="Feeders topology table"
            emptyTitle="No feeders found"
            emptyDescription="No feeders exist in this utility namespace."
          />
        </TabsContent>

        <TabsContent value="meters" className="pt-4">
          <DataTable
            variant="grid"
            maxHeight="none"
            data={filteredMeters}
            totalUnfilteredCount={topology.meters.length}
            columns={meterColumns}
            getRowId={(m) => m.meterSerial}
            ariaLabel="Meters topology table"
            emptyTitle="No meters found"
            emptyDescription="No meters exist in this utility namespace."
            searchValue={meterSearch}
            onSearchChange={setMeterSearch}
            searchPlaceholder="Search meter serial, HES, or status..."
            searchAriaLabel="Search topology meters"
            hasActiveFilters={meterSearch.trim().length > 0}
            onClearFilters={() => setMeterSearch('')}
            filterResetKey={meterSearch}
            pageSize={15}
          />
        </TabsContent>
      </Tabs>
    </FormSection>
  );
}
