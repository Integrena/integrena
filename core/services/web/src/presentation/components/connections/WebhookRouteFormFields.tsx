import {
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import React from 'react';
import {
  type ConnectionEntityConfig,
  WebhookDispatchMode,
  type WebhookDispatchModeValue,
  WebhookPayloadSemantic,
  type WebhookPayloadSemanticValue,
} from '../../../domain';

export interface WebhookRouteFormFieldsProps {
  readonly idPrefix: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly eventPattern: string;
  readonly semantic: WebhookPayloadSemanticValue;
  readonly dispatchMode: WebhookDispatchModeValue;
  readonly targetRef: string;
  readonly correlationKeyPath: string;
  readonly defaultWorkflowTarget: string;
  readonly defaultSignalCorrelationPath: string;
  readonly onEventPatternChange: (value: string) => void;
  readonly onSemanticChange: (value: WebhookPayloadSemanticValue) => void;
  readonly onDispatchModeChange: (value: WebhookDispatchModeValue) => void;
  readonly onTargetRefChange: (value: string) => void;
  readonly onCorrelationKeyPathChange: (value: string) => void;
}

export function WebhookRouteFormFields({
  idPrefix,
  entities,
  eventPattern,
  semantic,
  dispatchMode,
  targetRef,
  correlationKeyPath,
  defaultWorkflowTarget,
  defaultSignalCorrelationPath,
  onEventPatternChange,
  onSemanticChange,
  onDispatchModeChange,
  onTargetRefChange,
  onCorrelationKeyPathChange,
}: WebhookRouteFormFieldsProps): React.JSX.Element {
  const patternId = `${idPrefix}-pattern`;
  const semanticId = `${idPrefix}-semantic`;
  const dispatchId = `${idPrefix}-dispatch`;
  const targetId = `${idPrefix}-target`;
  const corrId = `${idPrefix}-corr`;

  return (
    <>
      <div className="space-y-1.5">
        <Label htmlFor={patternId}>Event Pattern</Label>
        <Input
          id={patternId}
          value={eventPattern}
          placeholder="commands.batch.requested"
          className="font-mono"
          onChange={(e) => onEventPatternChange(e.target.value)}
        />
      </div>
      <div className="grid grid-cols-2 gap-3">
        <div className="space-y-1.5">
          <Label htmlFor={semanticId}>Payload Kind</Label>
          <Select
            value={semantic}
            onValueChange={(v) => onSemanticChange(v as WebhookPayloadSemanticValue)}
          >
            <SelectTrigger id={semanticId}>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={WebhookPayloadSemantic.COMMAND}>COMMAND</SelectItem>
              <SelectItem value={WebhookPayloadSemantic.DATA}>DATA</SelectItem>
            </SelectContent>
          </Select>
        </div>
        <div className="space-y-1.5">
          <Label htmlFor={dispatchId}>Dispatch Mode</Label>
          <Select
            value={dispatchMode}
            disabled={semantic === WebhookPayloadSemantic.DATA}
            onValueChange={(v) => onDispatchModeChange(v as WebhookDispatchModeValue)}
          >
            <SelectTrigger id={dispatchId}>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {semantic === WebhookPayloadSemantic.DATA ? (
                <SelectItem value={WebhookDispatchMode.SYNC_ENTITY}>Sync Entity</SelectItem>
              ) : (
                <>
                  <SelectItem value={WebhookDispatchMode.START_WORKFLOW}>Start Workflow</SelectItem>
                  <SelectItem value={WebhookDispatchMode.SIGNAL_WORKFLOW}>
                    Signal Workflow
                  </SelectItem>
                </>
              )}
            </SelectContent>
          </Select>
        </div>
      </div>
      <div className="space-y-1.5">
        <Label htmlFor={targetId}>
          {semantic === WebhookPayloadSemantic.DATA
            ? 'Target Subscribed Entity'
            : 'Target Workflow / Signal'}
        </Label>
        {semantic === WebhookPayloadSemantic.DATA && entities.length > 0 ? (
          <Select value={targetRef} onValueChange={onTargetRefChange}>
            <SelectTrigger id={targetId}>
              <SelectValue placeholder="Choose subscribed entity" />
            </SelectTrigger>
            <SelectContent>
              {entities.map((ent) => (
                <SelectItem key={ent.id} value={ent.id}>
                  {ent.sourceEntityName} ({ent.canonicalEntityType})
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        ) : (
          <Input
            id={targetId}
            value={targetRef}
            className="font-mono"
            placeholder={
              semantic === WebhookPayloadSemantic.DATA
                ? 'Enter subscribed entity ID (e.g. ent_records)'
                : defaultWorkflowTarget
            }
            onChange={(e) => onTargetRefChange(e.target.value)}
          />
        )}
      </div>
      {semantic === WebhookPayloadSemantic.COMMAND ? (
        <div className="space-y-1.5">
          <Label htmlFor={corrId}>
            Correlation Key Path{' '}
            {dispatchMode === WebhookDispatchMode.SIGNAL_WORKFLOW ? '(Required)' : '(Optional)'}
          </Label>
          <Input
            id={corrId}
            value={correlationKeyPath}
            placeholder={defaultSignalCorrelationPath}
            className="font-mono"
            onChange={(e) => onCorrelationKeyPathChange(e.target.value)}
          />
        </div>
      ) : null}
    </>
  );
}
