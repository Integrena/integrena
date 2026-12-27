/** TanStack DataTable column definitions for Live Electrical Topology Inspector (Transformers, Feeders, Meters). */

import {
  Badge,
  Button,
  type ColumnDef,
  CopyableIdPill,
  DataTableColumnHeader,
} from '@integrena/ui';
import {
  healthBadgeVariant,
  type TopologyFeeder,
  type TopologyMeter,
  type TopologyTransformer,
} from '@/domain/twin-models';

export interface TransformerColumnActions {
  readonly isTripPending: boolean;
  readonly isRestorePending: boolean;
  readonly onTrip: (transformerId: string) => void;
  readonly onRestore: (transformerId: string) => void;
}

export function buildTransformerColumns(
  actions: TransformerColumnActions,
): readonly ColumnDef<TopologyTransformer, unknown>[] {
  return [
    {
      accessorKey: 'transformerId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Transformer" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.transformerId} />,
    },
    {
      accessorKey: 'feederId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Feeder" />,
      cell: ({ row }) => <span className="font-mono text-xs">{row.original.feederId}</span>,
    },
    {
      accessorKey: 'status',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
      cell: ({ row }) => (
        <Badge variant={healthBadgeVariant(row.original.status)}>{row.original.status}</Badge>
      ),
    },
    {
      accessorKey: 'loadingPct',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Loading" align="right" />
      ),
      meta: { headerClassName: 'text-right', cellClassName: 'text-right tabular-nums' },
      cell: ({ row }) => `${row.original.loadingPct.toFixed(1)}%`,
    },
    {
      accessorKey: 'oilTempC',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Oil Temp" align="right" />
      ),
      meta: { headerClassName: 'text-right', cellClassName: 'text-right tabular-nums' },
      cell: ({ row }) => `${row.original.oilTempC.toFixed(1)} °C`,
    },
    {
      id: 'action',
      enableSorting: false,
      header: () => <span className="block text-right">Action</span>,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right', stopRowClick: true },
      cell: ({ row }) =>
        row.original.status === 'TRIPPED' ? (
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={actions.isRestorePending}
            onClick={() => actions.onRestore(row.original.transformerId)}
          >
            Restore
          </Button>
        ) : (
          <Button
            type="button"
            size="sm"
            variant="destructive"
            disabled={actions.isTripPending}
            onClick={() => actions.onTrip(row.original.transformerId)}
          >
            Trip
          </Button>
        ),
    },
  ];
}

export interface FeederColumnActions {
  readonly isTripPending: boolean;
  readonly isRestorePending: boolean;
  readonly onTrip: (feederId: string) => void;
  readonly onRestore: (feederId: string) => void;
}

export function buildFeederColumns(
  actions: FeederColumnActions,
): readonly ColumnDef<TopologyFeeder, unknown>[] {
  return [
    {
      accessorKey: 'feederId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Feeder" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.feederId} />,
    },
    {
      accessorKey: 'substationId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Substation" />,
      cell: ({ row }) => <span className="font-mono text-xs">{row.original.substationId}</span>,
    },
    {
      accessorKey: 'breakerState',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Breaker" />,
      cell: ({ row }) => (
        <Badge variant={healthBadgeVariant(row.original.breakerState)}>
          {row.original.breakerState}
        </Badge>
      ),
    },
    {
      accessorKey: 'weatherZone',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Weather Zone" />,
      cell: ({ row }) => (
        <span className="text-xs text-muted-foreground">{row.original.weatherZone}</span>
      ),
    },
    {
      id: 'action',
      enableSorting: false,
      header: () => <span className="block text-right">Action</span>,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right', stopRowClick: true },
      cell: ({ row }) =>
        row.original.breakerState === 'CLOSED' ? (
          <Button
            type="button"
            size="sm"
            variant="destructive"
            disabled={actions.isTripPending}
            onClick={() => actions.onTrip(row.original.feederId)}
          >
            Trip Feeder
          </Button>
        ) : (
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={actions.isRestorePending}
            onClick={() => actions.onRestore(row.original.feederId)}
          >
            Restore Feeder
          </Button>
        ),
    },
  ];
}

export interface MeterColumnActions {
  readonly isPending: boolean;
  readonly onToggleComms: (meter: TopologyMeter) => void;
  readonly onToggleTheft: (meter: TopologyMeter) => void;
}

export function buildMeterColumns(
  actions: MeterColumnActions,
): readonly ColumnDef<TopologyMeter, unknown>[] {
  return [
    {
      accessorKey: 'meterSerial',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Meter Serial" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.meterSerial} />,
    },
    {
      accessorKey: 'hesVendor',
      header: ({ column }) => <DataTableColumnHeader column={column} title="HES" />,
      cell: ({ row }) => <span className="text-xs">{row.original.hesVendor}</span>,
    },
    {
      accessorKey: 'breakerState',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Breaker" />,
      cell: ({ row }) => (
        <Badge variant={healthBadgeVariant(row.original.breakerState)}>
          {row.original.breakerState}
        </Badge>
      ),
    },
    {
      accessorKey: 'commsState',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Comms" />,
      cell: ({ row }) => (
        <Badge variant={healthBadgeVariant(row.original.commsState)}>
          {row.original.commsState}
        </Badge>
      ),
    },
    {
      accessorKey: 'kwhTrue',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="True / Reported kWh" align="right" />
      ),
      meta: {
        headerClassName: 'text-right',
        cellClassName: 'text-right font-mono text-xs tabular-nums',
      },
      cell: ({ row }) =>
        `${row.original.kwhTrue.toFixed(3)} / ${row.original.kwhPrimaryReported.toFixed(3)}`,
    },
    {
      id: 'quickFaults',
      enableSorting: false,
      header: () => <span className="block text-right">Quick Faults</span>,
      meta: {
        headerClassName: 'text-right',
        cellClassName: 'space-x-2 text-right',
        stopRowClick: true,
      },
      cell: ({ row }) => (
        <>
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={actions.isPending}
            onClick={() => actions.onToggleComms(row.original)}
          >
            {row.original.commsState === 'ONLINE' ? 'Drop Comms' : 'Restore Comms'}
          </Button>
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={actions.isPending}
            onClick={() => actions.onToggleTheft(row.original)}
          >
            {row.original.theftBypassRatio > 0 ? 'Clear Theft' : 'Plant Theft'}
          </Button>
        </>
      ),
    },
  ];
}
