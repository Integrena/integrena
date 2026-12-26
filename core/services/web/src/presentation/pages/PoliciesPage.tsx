import { Button, DataTable, PageHeader, Skeleton } from '@integrena/ui';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { Plus, RefreshCw, ShieldCheck } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  opsQueryKeys,
  useCreatePolicy,
  useDeletePolicy,
  useOperatorSession,
  usePolicies,
  usePolicyTypes,
  useUpdatePolicy,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  type CreatePolicyCommand,
  type PolicyRecord,
  type UpdatePolicyCommand,
} from '../../domain';
import { buildPolicyColumns } from '../components/workflows/policy-columns';
import { PolicyEditorPanel } from '../components/workflows/PolicyEditorPanel';
import { ApiProblemBanner, AuditedActionDialog } from '../shared';

export function PoliciesPage(): React.JSX.Element {
  const queryClient = useQueryClient();
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  const policyTypesQuery = usePolicyTypes();
  const policiesQuery = usePolicies();

  const createPolicy = useCreatePolicy();
  const updatePolicy = useUpdatePolicy();
  const deletePolicy = useDeletePolicy();

  const [searchQuery, setSearchQuery] = useState('');
  const [editorMode, setEditorMode] = useState<
    { readonly open: false } | { readonly open: true; readonly policy: PolicyRecord | null }
  >({ open: false });
  const [deleteTarget, setDeleteTarget] = useState<PolicyRecord | null>(null);

  const policyTypes = policyTypesQuery.data ?? [];
  const policies = policiesQuery.data ?? [];
  const isFetchingPolicies =
    useIsFetching({ queryKey: opsQueryKeys.policiesPrefix(orgUnitId, subject) }) > 0;

  const typeLabelMap = useMemo(() => {
    const map = new Map<string, string>();
    for (const desc of policyTypes) {
      map.set(desc.policyType, desc.displayName);
    }
    return map;
  }, [policyTypes]);

  const filteredPolicies = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return policies;
    return policies.filter((p) => {
      const typeLabel = (typeLabelMap.get(p.policyType) ?? p.policyType).toLowerCase();
      return (
        p.name.toLowerCase().includes(q) ||
        p.policyKey.toLowerCase().includes(q) ||
        p.description.toLowerCase().includes(q) ||
        typeLabel.includes(q)
      );
    });
  }, [policies, searchQuery, typeLabelMap]);

  const openEditor = (policy: PolicyRecord | null): void => {
    createPolicy.reset();
    updatePolicy.reset();
    setEditorMode({ open: true, policy });
  };

  const closeEditor = (): void => {
    createPolicy.reset();
    updatePolicy.reset();
    setEditorMode({ open: false });
  };

  const columns = useMemo(
    () =>
      buildPolicyColumns({
        typeLabelMap,
        canOperate,
        canAdmin,
        isDeletePending: deletePolicy.isPending,
        onEdit: (policy) => {
          createPolicy.reset();
          updatePolicy.reset();
          setEditorMode({ open: true, policy });
        },
        onDelete: (policy) => {
          deletePolicy.reset();
          setDeleteTarget(policy);
        },
      }),
    [canAdmin, canOperate, createPolicy, deletePolicy, typeLabelMap, updatePolicy],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Policies"
        description="Named, versioned business and operational rules evaluated dynamically across workflows."
        actions={
          !editorMode.open ? (
            <>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={isFetchingPolicies}
                className="h-8 gap-1.5 text-xs"
                onClick={() => {
                  void queryClient.invalidateQueries({
                    queryKey: opsQueryKeys.policiesPrefix(orgUnitId, subject),
                  });
                }}
              >
                <RefreshCw
                  aria-hidden="true"
                  className={`h-3.5 w-3.5 ${isFetchingPolicies ? 'animate-spin' : ''}`}
                />
                <span>Refresh</span>
              </Button>
              {canOperate ? (
                <Button
                  type="button"
                  size="sm"
                  className="h-8 gap-1.5 text-xs"
                  disabled={policyTypes.length === 0}
                  onClick={() => openEditor(null)}
                >
                  <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Create Policy</span>
                </Button>
              ) : null}
            </>
          ) : null
        }
      />

      {editorMode.open ? (
        <PolicyEditorPanel
          key={editorMode.policy?.id ?? 'new'}
          policyTypes={policyTypes}
          existingPolicy={editorMode.policy}
          canOperate={canOperate}
          isSaving={createPolicy.isPending || updatePolicy.isPending}
          problem={
            editorMode.policy !== null
              ? updatePolicy.data && !updatePolicy.data.ok
                ? updatePolicy.data.error
                : null
              : createPolicy.data && !createPolicy.data.ok
                ? createPolicy.data.error
                : null
          }
          onCancel={closeEditor}
          onCreate={async (cmd: CreatePolicyCommand) => {
            try {
              return (await createPolicy.mutateAsync(cmd)).ok;
            } catch {
              return false;
            }
          }}
          onUpdate={async (cmd: UpdatePolicyCommand) => {
            try {
              return (await updatePolicy.mutateAsync(cmd)).ok;
            } catch {
              return false;
            }
          }}
        />
      ) : (
        <>
          <ApiProblemBanner
            problem={policyTypesQuery.problem ?? policiesQuery.problem}
            onRetry={() => {
              void policyTypesQuery.refetch();
              void policiesQuery.refetch();
            }}
          />

          {policiesQuery.isLoading || policyTypesQuery.isLoading ? (
            <Skeleton className="h-44 w-full" />
          ) : (
            <DataTable
              variant="grid"
              density="comfortable"
              enableRowSelection
              columns={columns}
              data={filteredPolicies}
              getRowId={(p) => p.id}
              onRowClick={(policy) => openEditor(policy)}
              ariaLabel="Registered operational policies"
              searchValue={searchQuery}
              onSearchChange={setSearchQuery}
              searchPlaceholder="Search policies by name, type, or key..."
              searchAriaLabel="Search policies"
              hasActiveFilters={searchQuery.trim().length > 0}
              onClearFilters={() => setSearchQuery('')}
              emptyIcon={<ShieldCheck aria-hidden="true" className="h-6 w-6" />}
              emptyTitle="No policies configured yet"
              noMatchesTitle="No policies match your search."
            />
          )}
        </>
      )}

      <AuditedActionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
            deletePolicy.reset();
          }
        }}
        title="Delete Policy"
        description="Deleting a policy removes it permanently. Running workflows referencing its key will fail closed."
        targetLabel="Policy"
        targetId={deleteTarget?.name ?? ''}
        confirmLabel="Confirm Delete"
        confirmVariant="destructive"
        reasonPlaceholder="e.g. CHG-19204: Retired seasonal rule"
        isPending={deletePolicy.isPending}
        problem={deletePolicy.data && !deletePolicy.data.ok ? deletePolicy.data.error : null}
        onConfirm={async ({ reason }) => {
          if (!deleteTarget) return false;
          try {
            const res = await deletePolicy.mutateAsync({ policyId: deleteTarget.id, reason });
            return res.ok;
          } catch {
            return false;
          }
        }}
      />
    </div>
  );
}
