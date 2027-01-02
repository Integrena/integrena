import { type DataEntityCatalogItem, DataEntityStorageTier } from '../../domain';

/**
 * Resolve the primary lakehouse (Parquet) entity key dynamically from the active entity catalog.
 */
export function findLakehouseEntityKey(
  entities: readonly DataEntityCatalogItem[] | undefined,
): string | undefined {
  return entities?.find((entity) => entity.storageTier === DataEntityStorageTier.LAKEHOUSE_PARQUET)
    ?.entityKey;
}

/**
 * Resolve an entity key dynamically by its declared primary key column name, preferring
 * relational (non-lakehouse) entities when multiple entities share a primary key column.
 */
export function findEntityKeyByPrimaryKey(
  entities: readonly DataEntityCatalogItem[] | undefined,
  primaryKey: string,
): string | undefined {
  return (
    entities?.find(
      (entity) =>
        entity.storageTier !== DataEntityStorageTier.LAKEHOUSE_PARQUET &&
        entity.primaryKey === primaryKey,
    )?.entityKey ?? entities?.find((entity) => entity.primaryKey === primaryKey)?.entityKey
  );
}
