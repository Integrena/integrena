import { Button, Card, CardContent, CardHeader, CardTitle } from '@integrena/ui';
import { ArrowUpRight, GitBranch } from 'lucide-react';
import React from 'react';
import type { WorkflowLinkNode } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';
import { WorkflowLinkNodeRow } from '../workflows/WorkflowLinkNodeRow';

export interface LineageWorkflowLinksSectionProps {
  readonly links: readonly WorkflowLinkNode[];
  readonly onNavigate?: CockpitNavigateFn;
}

export function LineageWorkflowLinksSection({
  links,
  onNavigate,
}: LineageWorkflowLinksSectionProps): React.JSX.Element | null {
  if (links.length === 0) {
    return null;
  }
  const navigate: CockpitNavigateFn = onNavigate ?? (() => undefined);

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="flex items-center gap-2 text-base">
          <GitBranch aria-hidden="true" className="h-4 w-4 text-brand-ink" />
          <span>{`Connected Workflow Runs (${links.length})`}</span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-2 text-xs">
        {links.map((link) => (
          <div key={link.id} className="space-y-1">
            {onNavigate ? (
              <div className="flex items-center justify-between gap-2 px-1 text-[0.6875rem] text-muted-foreground">
                <span className="truncate font-mono">
                  {`${link.parentWorkflowType} · ${link.parentWorkflowId}`}
                </span>
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  className="h-6 gap-1 text-xs"
                  onClick={() =>
                    onNavigate({ to: '/workflows/$workflowId', workflowId: link.parentWorkflowId })
                  }
                >
                  <span>Open Parent Run</span>
                  <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                </Button>
              </div>
            ) : null}
            <WorkflowLinkNodeRow link={link} onNavigate={navigate} />
          </div>
        ))}
      </CardContent>
    </Card>
  );
}
