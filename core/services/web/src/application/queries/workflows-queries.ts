import {
  type ApiProblem,
  type PlatformResultQueryView,
  type Result,
} from '@integrena/ui/network';
import { type InfiniteData, skipToken, useInfiniteQuery } from '@tanstack/react-query';
import {
  type WorkflowCatalogItem,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  WorkflowExecutionStatus,
  type WorkflowLinkNode,
  type WorkflowLinkStatusCounts,
  type WorkflowLinkStatusValue,
  type WorkflowRunLinkTree,
  type WorkflowSchedulePage,
} from '../../domain';
import type { ListSchedulesParams, ListWorkflowsParams } from '../../ports';
import { useOperatorSession, useOpsRepository } from '../providers';
import { opsQueryKeys } from '../query-keys';
import {
  ACTIVE_WORKFLOW_POLL_MS,
  useScopedResultQuery,
  WORKFLOW_LIST_POLL_MS,
} from './_helpers';

export function useWorkflowCatalog(): PlatformResultQueryView<readonly WorkflowCatalogItem[]> {
  return useScopedResultQuery({
    queryKey: opsQueryKeys.workflowCatalog,
    queryFn: (repo, signal) => repo.listWorkflowCatalog(signal),
    staleMs: 30_000,
  });
}

export function useWorkflows(
  params?: ListWorkflowsParams,
  options?: { readonly autoRefresh?: boolean },
): PlatformResultQueryView<WorkflowExecutionPage> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.workflows(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listWorkflows(params, signal),
    staleMs: 5_000,
    keepPrevious: true,
    refetchInterval: options?.autoRefresh ? WORKFLOW_LIST_POLL_MS : false,
  });
}

export function useWorkflowDetail(
  workflowId: string,
  runId?: string,
): PlatformResultQueryView<WorkflowExecutionDetail> {
  const trimmed = workflowId.trim();
  return useScopedResultQuery({
    enabled: trimmed.length > 0,
    queryKey: (orgUnitId, subject) =>
      opsQueryKeys.workflowDetail(orgUnitId, subject, trimmed, runId),
    queryFn: (repo, signal) => repo.getWorkflowDetail(trimmed, runId, signal),
    staleMs: 5_000,
    refetchInterval: (data) =>
      data?.ok && data.value.summary.status === WorkflowExecutionStatus.RUNNING
        ? ACTIVE_WORKFLOW_POLL_MS
        : false,
  });
}

export function useWorkflowSchedules(
  params?: ListSchedulesParams,
  options?: { readonly enabled?: boolean },
): PlatformResultQueryView<WorkflowSchedulePage> {
  return useScopedResultQuery({
    queryKey: (orgUnitId, subject) => opsQueryKeys.workflowSchedules(orgUnitId, subject, params),
    queryFn: (repo, signal) => repo.listWorkflowSchedules(params, signal),
    enabled: options?.enabled,
    staleMs: 10_000,
    keepPrevious: true,
  });
}

export interface WorkflowLinksInfiniteView {
  readonly data: {
    readonly workflowId: string;
    readonly parentLink: WorkflowLinkNode | null;
    readonly counts: WorkflowLinkStatusCounts;
    readonly items: readonly WorkflowLinkNode[];
  } | null;
  readonly problem: ApiProblem | null;
  readonly isLoading: boolean;
  readonly isFetchingNextPage: boolean;
  readonly hasNextPage: boolean;
  readonly fetchNextPage: () => Promise<unknown>;
  readonly refetch: () => Promise<unknown>;
}

export function useWorkflowLinks(params: {
  readonly workflowId: string;
  readonly status?: WorkflowLinkStatusValue;
  readonly limit?: number;
}): WorkflowLinksInfiniteView {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading: sessionLoading } = useOperatorSession();
  const trimmed = params.workflowId.trim();
  const limit = params.limit ?? 20;
  const canQuery = isAuthenticated && !sessionLoading && trimmed.length > 0;

  const query = useInfiniteQuery<
    Result<WorkflowRunLinkTree, ApiProblem>,
    Error,
    InfiniteData<Result<WorkflowRunLinkTree, ApiProblem>, string | undefined>,
    readonly unknown[],
    string | undefined
  >({
    queryKey: opsQueryKeys.workflowLinks(orgUnitId, subject, {
      workflowId: trimmed,
      status: params.status,
      limit,
    }),
    initialPageParam: undefined,
    queryFn: canQuery
      ? ({ pageParam, signal }) =>
          repo.getWorkflowLinks(
            { workflowId: trimmed, status: params.status, limit, cursor: pageParam ?? null },
            signal,
          )
      : skipToken,
    getNextPageParam: (lastPage) =>
      lastPage.ok ? (lastPage.value.nextCursor ?? undefined) : undefined,
    placeholderData: (previousData, previousQuery) => {
      if (!previousQuery) return undefined;
      if (
        previousQuery.queryKey[1] !== orgUnitId ||
        previousQuery.queryKey[2] !== subject ||
        previousQuery.queryKey[5] !== trimmed
      ) {
        return undefined;
      }
      return previousData;
    },
    staleTime: 5_000,
    refetchInterval: (q) => {
      const first = q.state.data?.pages[0];
      if (!first || !first.ok) return false;
      return first.value.counts.waiting > 0 || first.value.counts.running > 0
        ? ACTIVE_WORKFLOW_POLL_MS
        : false;
    },
    refetchIntervalInBackground: false,
  });

  const pages = query.data?.pages ?? [];
  const failedPage = pages.find((p) => !p.ok);
  const okPages = pages.filter((p): p is { readonly ok: true; readonly value: WorkflowRunLinkTree } => p.ok);
  const firstOk = okPages[0]?.value ?? null;
  const mergedItems = okPages.flatMap((p) => p.value.items);

  return {
    data: firstOk
      ? {
          workflowId: firstOk.workflowId,
          parentLink: firstOk.parentLink,
          counts: firstOk.counts,
          items: mergedItems,
        }
      : null,
    problem: failedPage && !failedPage.ok ? failedPage.error : null,
    isLoading: query.isLoading,
    isFetchingNextPage: query.isFetchingNextPage,
    hasNextPage: Boolean(query.hasNextPage),
    fetchNextPage: () => query.fetchNextPage(),
    refetch: () => query.refetch(),
  };
}
