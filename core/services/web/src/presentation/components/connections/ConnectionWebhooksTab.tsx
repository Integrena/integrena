import { Button, FormSection, Skeleton } from '@integrena/ui';
import { Plus, Webhook } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useCreateWebhookEndpoint,
  useCreateWebhookEventRoute,
  useDeleteWebhookEndpoint,
  useDeleteWebhookEventRoute,
  useRotateWebhookSecret,
  useUpdateWebhookEndpoint,
  useWebhookEndpoints,
} from '../../../application';
import type { ConnectionEntityConfig, WebhookEndpoint, WebhookEventRoute } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { AddWebhookRouteSheet } from './AddWebhookRouteSheet';
import { CreateWebhookEndpointSheet } from './CreateWebhookEndpointSheet';
import { RotateWebhookSecretDialog } from './RotateWebhookSecretDialog';
import { buildWebhookRouteColumns } from './webhook-route-columns';
import { WebhookDeleteDialogs } from './WebhookDeleteDialogs';
import { resolveFullIngressUrl, WebhookEndpointCard } from './WebhookEndpointCard';

async function runOkMutation<T>(fn: () => Promise<{ readonly ok: boolean } & T>): Promise<boolean> {
  try {
    return (await fn()).ok;
  } catch {
    return false;
  }
}

export interface ConnectionWebhooksTabProps {
  readonly connectionId: string;
  readonly connectionSlug: string;
  readonly connectionName: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
}

export function ConnectionWebhooksTab({
  connectionId,
  connectionSlug,
  connectionName,
  entities,
  canOperate,
  canAdmin,
}: ConnectionWebhooksTabProps): React.JSX.Element {
  const endpointsQuery = useWebhookEndpoints(connectionId);
  const createEndpoint = useCreateWebhookEndpoint();
  const updateEndpoint = useUpdateWebhookEndpoint();
  const deleteEndpoint = useDeleteWebhookEndpoint();
  const rotateSecret = useRotateWebhookSecret();
  const createRoute = useCreateWebhookEventRoute();
  const deleteRoute = useDeleteWebhookEventRoute();

  const [createEndpointOpen, setCreateEndpointOpen] = useState(false);
  const [rotateTarget, setRotateTarget] = useState<WebhookEndpoint | null>(null);
  const [addRouteTarget, setAddRouteTarget] = useState<WebhookEndpoint | null>(null);
  const [deleteEndpointTarget, setDeleteEndpointTarget] = useState<WebhookEndpoint | null>(null);
  const [deleteRouteTarget, setDeleteRouteTarget] = useState<WebhookEventRoute | null>(null);

  const endpoints = endpointsQuery.data ?? [];

  const routeColumns = useMemo(
    () =>
      buildWebhookRouteColumns({
        canOperate,
        isDeletePending: deleteRoute.isPending,
        onDeleteRoute: (route) => {
          deleteRoute.reset();
          setDeleteRouteTarget(route);
        },
      }),
    [canOperate, deleteRoute],
  );

  const nextDefaultSlug =
    endpoints.length === 0 ? connectionSlug : `${connectionSlug}-${endpoints.length + 1}`;
  const nextDefaultName =
    endpoints.length === 0
      ? `${connectionName} Webhook`
      : `${connectionName} Webhook ${endpoints.length + 1}`;

  return (
    <div className="space-y-5">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="min-w-0">
          <p className="text-sm text-muted-foreground">
            Create separate Data Sync or Command webhooks, or route both over a single multiplexed
            URL.
          </p>
        </div>
        {canOperate ? (
          <Button
            type="button"
            size="sm"
            className="shrink-0 gap-1.5"
            onClick={() => setCreateEndpointOpen(true)}
          >
            <Plus aria-hidden="true" className="h-3.5 w-3.5" />
            <span>New Webhook</span>
          </Button>
        ) : null}
      </div>

      <ApiProblemBanner
        problem={endpointsQuery.problem}
        onRetry={() => void endpointsQuery.refetch()}
      />

      {endpointsQuery.isLoading ? (
        <Skeleton className="h-44 w-full" />
      ) : endpoints.length === 0 ? (
        <FormSection
          title="No Webhooks Configured"
          description="Create a signed webhook URL to receive real-time Data Sync pushes or Command workflow triggers from this system."
        >
          <div className="flex items-center gap-3 rounded-md border border-dashed border-border p-4 text-sm text-muted-foreground">
            <Webhook aria-hidden="true" className="h-5 w-5 shrink-0" />
            <span>
              External systems push signed JSON payloads to{' '}
              <code className="font-mono text-xs text-foreground">
                {resolveFullIngressUrl(`/api/v1/ingress/${connectionSlug}`)}
              </code>
              .
            </span>
          </div>
        </FormSection>
      ) : (
        endpoints.map((ep) => (
          <WebhookEndpointCard
            key={ep.id}
            endpoint={ep}
            routeColumns={routeColumns}
            canOperate={canOperate}
            canAdmin={canAdmin}
            isUpdating={updateEndpoint.isPending}
            onToggleActive={(target, isActive) =>
              updateEndpoint.mutate({ endpointId: target.id, command: { isActive } })
            }
            onRotateSecret={setRotateTarget}
            onAddRoute={setAddRouteTarget}
            onDeleteEndpoint={(target) => {
              deleteEndpoint.reset();
              setDeleteEndpointTarget(target);
            }}
          />
        ))
      )}

      <CreateWebhookEndpointSheet
        open={createEndpointOpen}
        onOpenChange={setCreateEndpointOpen}
        connectionId={connectionId}
        defaultSlug={nextDefaultSlug}
        defaultName={nextDefaultName}
        isPending={createEndpoint.isPending}
        onSubmit={(cmd) => runOkMutation(() => createEndpoint.mutateAsync(cmd))}
      />

      <RotateWebhookSecretDialog
        open={rotateTarget !== null}
        onOpenChange={(open) => {
          if (!open) setRotateTarget(null);
        }}
        endpointName={rotateTarget?.name ?? ''}
        isPending={rotateSecret.isPending}
        onSubmit={(cmd) =>
          rotateTarget
            ? runOkMutation(() =>
                rotateSecret.mutateAsync({ endpointId: rotateTarget.id, command: cmd }),
              )
            : Promise.resolve(false)
        }
      />

      <AddWebhookRouteSheet
        open={addRouteTarget !== null}
        onOpenChange={(open) => {
          if (!open) setAddRouteTarget(null);
        }}
        endpointName={addRouteTarget?.name ?? ''}
        entities={entities}
        isPending={createRoute.isPending}
        onSubmit={(cmd) =>
          addRouteTarget
            ? runOkMutation(() =>
                createRoute.mutateAsync({ endpointId: addRouteTarget.id, command: cmd }),
              )
            : Promise.resolve(false)
        }
      />

      <WebhookDeleteDialogs
        deleteEndpointTarget={deleteEndpointTarget}
        isDeletingEndpoint={deleteEndpoint.isPending}
        deleteEndpointError={
          deleteEndpoint.data && !deleteEndpoint.data.ok ? deleteEndpoint.data.error.message : null
        }
        onCloseDeleteEndpoint={() => {
          setDeleteEndpointTarget(null);
          deleteEndpoint.reset();
        }}
        onConfirmDeleteEndpoint={() => {
          if (!deleteEndpointTarget) return;
          deleteEndpoint.mutate(deleteEndpointTarget.id, {
            onSuccess: (res) => {
              if (res.ok) setDeleteEndpointTarget(null);
            },
          });
        }}
        deleteRouteTarget={deleteRouteTarget}
        isDeletingRoute={deleteRoute.isPending}
        deleteRouteError={
          deleteRoute.data && !deleteRoute.data.ok ? deleteRoute.data.error.message : null
        }
        onCloseDeleteRoute={() => {
          setDeleteRouteTarget(null);
          deleteRoute.reset();
        }}
        onConfirmDeleteRoute={() => {
          if (!deleteRouteTarget) return;
          deleteRoute.mutate(
            { endpointId: deleteRouteTarget.endpointId, routeId: deleteRouteTarget.id },
            {
              onSuccess: (res) => {
                if (res.ok) setDeleteRouteTarget(null);
              },
            },
          );
        }}
      />
    </div>
  );
}
