import {
  type ApiProblem,
  Button,
  DataTableFacetedFilter,
  DataTableToolbar,
  PageEmptyState,
  PageLoadingSkeleton,
} from '@integrena/ui';
import React, { useMemo, useState } from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { buildWorkflowCatalogTree } from './workflow-catalog-tree';
import { WorkflowCatalogTree } from './WorkflowCatalogTree';
import {
  collectWorkflowTagOptions,
  TRIGGER_FACET_OPTIONS,
  workflowHasTag,
} from './workflow-helpers';

export interface WorkflowCatalogTabProps {
  readonly items: readonly WorkflowCatalogItem[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onSelectWorkflow: (item: WorkflowCatalogItem) => void;
}

export function WorkflowCatalogTab({
  items,
  isLoading,
  problem,
  onRetry,
  onSelectWorkflow,
}: WorkflowCatalogTabProps): React.JSX.Element {
  const [searchValue, setSearchValue] = useState<string>('');
  const [selectedTags, setSelectedTags] = useState<Set<string>>(() => new Set());
  const [selectedTriggers, setSelectedTriggers] = useState<Set<string>>(() => new Set());
  const [includeSystem, setIncludeSystem] = useState<boolean>(false);

  const systemCount = useMemo(() => items.filter((item) => item.isSystem).length, [items]);
  const visibleItems = useMemo(
    () => (includeSystem ? items : items.filter((item) => !item.isSystem)),
    [items, includeSystem],
  );
  const tagFacetOptions = useMemo(() => collectWorkflowTagOptions(visibleItems), [visibleItems]);

  const filteredItems = useMemo(() => {
    const q = searchValue.trim().toLowerCase();
    return visibleItems.filter((item) => {
      if (selectedTags.size > 0) {
        const matchesTag = Array.from(selectedTags).some((tag) => workflowHasTag(item.tags, tag));
        if (!matchesTag) return false;
      }
      if (
        selectedTriggers.size > 0 &&
        !item.triggerKinds.some((kind) => selectedTriggers.has(kind))
      ) {
        return false;
      }
      if (!q) return true;
      return (
        item.displayName.toLowerCase().includes(q) ||
        item.workflowType.toLowerCase().includes(q) ||
        item.description.toLowerCase().includes(q) ||
        (item.flowGroupLabel?.toLowerCase().includes(q) ?? false) ||
        item.tags.some((t) => t.toLowerCase().includes(q))
      );
    });
  }, [visibleItems, searchValue, selectedTags, selectedTriggers]);

  const treeNodes = useMemo(() => buildWorkflowCatalogTree(filteredItems), [filteredItems]);

  const hasActiveFilters =
    searchValue.trim().length > 0 || selectedTags.size > 0 || selectedTriggers.size > 0;

  const clearFilters = (): void => {
    setSearchValue('');
    setSelectedTags(new Set());
    setSelectedTriggers(new Set());
  };

  const filterKey = useMemo(
    () =>
      JSON.stringify({
        q: searchValue.trim().toLowerCase(),
        tags: Array.from(selectedTags).sort(),
        triggers: Array.from(selectedTriggers).sort(),
        includeSystem,
      }),
    [searchValue, selectedTags, selectedTriggers, includeSystem],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={problem} onRetry={onRetry} />
      <DataTableToolbar
        searchValue={searchValue}
        onSearchChange={setSearchValue}
        searchPlaceholder="Search workflows, groups, tags, descriptions..."
        searchAriaLabel="Search workflows"
        hasActiveFilters={hasActiveFilters}
        onClearFilters={clearFilters}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            {tagFacetOptions.length > 0 ? (
              <DataTableFacetedFilter
                title="Tag"
                options={tagFacetOptions}
                selectedValues={selectedTags}
                onChange={(next) => setSelectedTags(new Set(next))}
              />
            ) : null}
            <DataTableFacetedFilter
              title="Trigger"
              options={TRIGGER_FACET_OPTIONS}
              selectedValues={selectedTriggers}
              onChange={(next) => setSelectedTriggers(new Set(next))}
            />
            {systemCount > 0 ? (
              <Button
                type="button"
                variant={includeSystem ? 'secondary' : 'outline'}
                size="sm"
                aria-pressed={includeSystem}
                className="h-8 gap-1.5 border-dashed px-2.5 text-xs font-normal"
                onClick={() => setIncludeSystem((prev) => !prev)}
              >
                <span>{`Include System (${systemCount})`}</span>
              </Button>
            ) : null}
          </div>
        }
      />

      {isLoading ? (
        <PageLoadingSkeleton label="Loading workflows" />
      ) : treeNodes.length === 0 ? (
        <PageEmptyState
          title={hasActiveFilters ? 'No workflows matched.' : 'No workflows registered'}
          description={
            hasActiveFilters
              ? 'Try clearing your search or tag filters.'
              : 'Deploy a solution module to register workflows.'
          }
          action={
            hasActiveFilters ? (
              <Button type="button" variant="outline" size="sm" onClick={clearFilters}>
                Clear filters
              </Button>
            ) : undefined
          }
        />
      ) : (
        <WorkflowCatalogTree
          nodes={treeNodes}
          forceExpandAll={hasActiveFilters}
          filterKey={filterKey}
          onSelectWorkflow={onSelectWorkflow}
        />
      )}
    </div>
  );
}
