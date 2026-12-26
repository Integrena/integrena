import { ConfirmActionDialog } from '@integrena/ui';
import React from 'react';
import type { WebhookEndpoint, WebhookEventRoute } from '../../../domain';

export interface WebhookDeleteDialogsProps {
  readonly deleteEndpointTarget: WebhookEndpoint | null;
  readonly isDeletingEndpoint: boolean;
  readonly deleteEndpointError: string | null;
  readonly onCloseDeleteEndpoint: () => void;
  readonly onConfirmDeleteEndpoint: () => void;
  readonly deleteRouteTarget: WebhookEventRoute | null;
  readonly isDeletingRoute: boolean;
  readonly deleteRouteError: string | null;
  readonly onCloseDeleteRoute: () => void;
  readonly onConfirmDeleteRoute: () => void;
}

export function WebhookDeleteDialogs({
  deleteEndpointTarget,
  isDeletingEndpoint,
  deleteEndpointError,
  onCloseDeleteEndpoint,
  onConfirmDeleteEndpoint,
  deleteRouteTarget,
  isDeletingRoute,
  deleteRouteError,
  onCloseDeleteRoute,
  onConfirmDeleteRoute,
}: WebhookDeleteDialogsProps): React.JSX.Element {
  return (
    <>
      <ConfirmActionDialog
        open={deleteEndpointTarget !== null}
        onOpenChange={(open) => {
          if (!open) onCloseDeleteEndpoint();
        }}
        title="Delete Webhook Endpoint"
        description={
          <>
            Delete endpoint{' '}
            <span className="font-semibold text-foreground">{deleteEndpointTarget?.name}</span> and
            all of its event routes? Incoming webhooks to this URL will be rejected.
          </>
        }
        confirmLabel="Delete Endpoint"
        pendingLabel="Deleting..."
        isPending={isDeletingEndpoint}
        errorMessage={deleteEndpointError}
        onConfirm={onConfirmDeleteEndpoint}
      />

      <ConfirmActionDialog
        open={deleteRouteTarget !== null}
        onOpenChange={(open) => {
          if (!open) onCloseDeleteRoute();
        }}
        title="Remove Event Route"
        description={
          <>
            Remove route{' '}
            <span className="font-mono font-semibold text-foreground">
              {deleteRouteTarget?.eventPattern}
            </span>
            ? Future matching webhooks will be rejected as unmapped.
          </>
        }
        confirmLabel="Remove Route"
        pendingLabel="Removing..."
        isPending={isDeletingRoute}
        errorMessage={deleteRouteError}
        onConfirm={onConfirmDeleteRoute}
      />
    </>
  );
}
