/** TanStack DataTable column definitions for the 10 mounted Utility Systems matrix. */

import { Play } from 'lucide-react';
import {
  Badge,
  Button,
  type ColumnDef,
  DataTableColumnHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import {
  HEALTH_PROFILES,
  healthBadgeVariant,
  LOAD_PROFILES,
  type HealthProfile,
  type LoadProfile,
  type SystemComponentSnapshot,
} from '@/domain/twin-models';

export interface UtilitySystemColumnActions {
  readonly isTickPending: boolean;
  readonly onChangeLoad: (componentId: string, loadProfile: LoadProfile) => void;
  readonly onChangeHealth: (componentId: string, healthProfile: HealthProfile) => void;
  readonly onTick: (componentId: string) => void;
}

export function buildUtilitySystemColumns(
  actions: UtilitySystemColumnActions,
): readonly ColumnDef<SystemComponentSnapshot, unknown>[] {
  return [
    {
      accessorKey: 'componentId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="System" />,
      cell: ({ row }) => (
        <div>
          <div className="font-mono text-xs font-medium text-foreground">
            {row.original.componentId}
          </div>
          <div className="text-xs text-muted-foreground">{row.original.kind}</div>
        </div>
      ),
    },
    {
      accessorKey: 'mountPath',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Mount Path" />,
      cell: ({ row }) => (
        <span className="font-mono text-xs text-muted-foreground">{row.original.mountPath}</span>
      ),
    },
    {
      accessorKey: 'loadProfile',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Load Profile" />,
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <Select
          value={row.original.loadProfile}
          onValueChange={(value) => actions.onChangeLoad(row.original.componentId, value as LoadProfile)}
        >
          <SelectTrigger
            aria-label={`Load profile for ${row.original.componentId}`}
            className="h-8 w-32 text-xs"
          >
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {LOAD_PROFILES.map((p) => (
              <SelectItem key={p} value={p}>
                {p}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      ),
    },
    {
      accessorKey: 'healthProfile',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Health Profile" />,
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <div className="flex items-center gap-2">
          <Badge variant={healthBadgeVariant(row.original.healthProfile)}>
            {row.original.healthProfile}
          </Badge>
          <Select
            value={row.original.healthProfile}
            onValueChange={(value) =>
              actions.onChangeHealth(row.original.componentId, value as HealthProfile)
            }
          >
            <SelectTrigger
              aria-label={`Health profile for ${row.original.componentId}`}
              className="h-8 w-32 text-xs"
            >
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {HEALTH_PROFILES.map((h) => (
                <SelectItem key={h} value={h}>
                  {h}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      ),
    },
    {
      accessorKey: 'emittedTotal',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Emitted / Received" align="right" />
      ),
      meta: {
        headerClassName: 'text-right',
        cellClassName: 'text-right font-mono text-xs tabular-nums',
      },
      cell: ({ row }) => `${row.original.emittedTotal} / ${row.original.receivedTotal}`,
    },
    {
      accessorKey: 'emitErrors',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Errors" align="right" />
      ),
      meta: { headerClassName: 'text-right', cellClassName: 'text-right tabular-nums' },
      cell: ({ row }) => (
        <Badge variant={row.original.emitErrors > 0 ? 'destructive' : 'secondary'}>
          {row.original.emitErrors}
        </Badge>
      ),
    },
    {
      id: 'tick',
      enableSorting: false,
      header: () => <span className="block text-right">Tick</span>,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right', stopRowClick: true },
      cell: ({ row }) => (
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={actions.isTickPending}
          onClick={() => actions.onTick(row.original.componentId)}
        >
          <Play aria-hidden="true" className="mr-1 h-3 w-3" />
          Tick
        </Button>
      ),
    },
  ];
}
