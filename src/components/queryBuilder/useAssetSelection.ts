import { useCallback, useEffect, useMemo, useReducer, useRef, useState } from 'react';
import { isDatasetQuery, type NominalQuery } from '../../types';
import {
  fetchAnyAssetByRid,
  getSupportedScopeNames,
  resolveDataSourceRids,
  searchAssets,
  type Asset,
  type ResourceClient,
  type TagSource,
} from '../../utils/api';
import { buildAssetOptions, buildDataScopeOptions, getAssetSelectValue, resolvedRidError } from './queryBuilderOptions';
import { ridType } from '../../utils/rid';
import { changeAssetRidQuery, changeSelectedDataScopeQuery } from './queryMutations';
import { ASSET_RID_FALLBACK_LABEL, decideAssetReconcile } from './assetReconcile';
import {
  assetIdentityReducer,
  createEmptyAssetIdentityState,
  getVisibleAssetIdentity,
  isAssetFullyResolved,
} from './assetIdentity';
import { notifyError } from './notifyError';
import { dashboardVariableOptions } from './variableOptions';
import { AssetResolutionCoordinator } from './assetResolution';
import { useResolutionSnapshot, type TemplateValueResolution } from './templateResolution';
import type { AssetOption, PickerOptionsLoader, ChannelSource, DataScopeOption } from './queryBuilderTypes';

interface UseAssetSelectionArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  datasource: ResourceClient;
  assetRidResolution: TemplateValueResolution;
  dataScopeResolution: TemplateValueResolution;
  resolveTemplateText: (value: string) => TemplateValueResolution;
  /** The asset the run picks, when the query saves none or a multi-value asset. It is never written to the query. */
  impliedAssetRid: string;
  /** Set when the run does not pick one asset. */
  runAssetError: string | undefined;
  hasUserInteracted: boolean;
  markInteracted: () => void;
  /** Whether the asset picker is shown. */
  active: boolean;
}

export interface AssetSelectionModel {
  selectedAsset: Asset | null;
  assetOptions: PickerOptionsLoader;
  assetSelectValue: AssetOption | null;
  /** Set instead of a value while the asset shown is the implied one. */
  assetPlaceholder: string | undefined;
  /** The asset RID in use, the query's or the implied one. */
  assetResolution: TemplateValueResolution;
  assetError: string | undefined;
  channelSource: ChannelSource;
  /** The asset and data scope for a tag search. Undefined while either is unresolved. */
  tagSource: TagSource | undefined;
  dataScopeOptions: DataScopeOption[];
  selectAsset: (assetRid: string) => void;
  selectDataScope: (dataScopeName: string) => void;
}

export function useAssetSelection({
  query,
  onChange,
  datasource,
  assetRidResolution: queryAssetRidResolution,
  dataScopeResolution,
  resolveTemplateText,
  impliedAssetRid,
  runAssetError,
  hasUserInteracted,
  markInteracted,
  active,
}: UseAssetSelectionArgs): AssetSelectionModel {
  const [assetIdentity, dispatchAssetIdentity] = useReducer(
    assetIdentityReducer,
    undefined,
    createEmptyAssetIdentityState
  );
  const queryRef = useRef(query);
  queryRef.current = query;
  const latestAssetOptionsAssetsRef = useRef<Asset[]>([]);
  // A typed value that was not an asset RID; the query keeps its previous asset.
  const [inputError, setInputError] = useState<string>();

  const resolutionCoordinatorRef = useRef<AssetResolutionCoordinator | null>(null);
  if (!resolutionCoordinatorRef.current) {
    resolutionCoordinatorRef.current = new AssetResolutionCoordinator();
  }
  const resolutionCoordinator = resolutionCoordinatorRef.current;

  const applyAssetFromRid = useCallback(
    async (resolvedRid: string, displayLabel: string, signal?: AbortSignal) => {
      if (ridType(resolvedRid) !== 'asset') {
        // selectAsset may already have marked this value pending.
        dispatchAssetIdentity({ type: 'cancelResolving', rid: resolvedRid });
        return;
      }
      dispatchAssetIdentity({ type: 'beginResolving', rid: resolvedRid });
      const cancelResolving = () => {
        if (resolutionCoordinator.isMounted) {
          dispatchAssetIdentity({ type: 'cancelResolving', rid: resolvedRid });
        }
      };

      if (signal?.aborted) {
        cancelResolving();
        return;
      }
      signal?.addEventListener('abort', cancelResolving, { once: true });

      const resolveWith = (asset: Asset | null, notFound = false) => {
        dispatchAssetIdentity({
          type: 'resolveAsset',
          rid: resolvedRid,
          asset,
          fallbackLabel: displayLabel,
          notFound,
        });
      };

      try {
        const foundAsset = await fetchAnyAssetByRid(datasource, resolvedRid);
        if (signal?.aborted) {
          return;
        }
        // An asset without data scopes keeps the placeholder, so re-picking it retries the lookup.
        resolveWith(foundAsset?.dataScopes?.length ? foundAsset : null, foundAsset === null);
      } catch {
        if (signal?.aborted) {
          return;
        }
        notifyError(
          'Unable to load Nominal asset',
          'The RID was kept, but data scopes could not be loaded automatically.'
        );
        resolveWith(null);
      } finally {
        signal?.removeEventListener('abort', cancelResolving);
      }
    },
    [datasource, resolutionCoordinator]
  );

  // A multi-value asset with a run resolves to the one asset the run picks, keeping its variable.
  const assetRidResolution = !impliedAssetRid
    ? queryAssetRidResolution
    : query.assetRid
    ? { ...queryAssetRidResolution, resolved: impliedAssetRid }
    : resolveTemplateText(impliedAssetRid);
  const assetRidResolved = assetRidResolution.resolved;
  const assetRidIsResolved = assetRidResolution.isResolved;
  const assetRidSnapshot = useResolutionSnapshot(assetRidResolution);
  const dataScopeResolutionSnapshot = useResolutionSnapshot(dataScopeResolution);

  const selectedAsset = assetIdentity.selectedAsset;
  const visibleAssetIdentity = useMemo(() => getVisibleAssetIdentity(assetIdentity), [assetIdentity]);
  const visibleAssetIdentityRef = useRef(visibleAssetIdentity);
  visibleAssetIdentityRef.current = visibleAssetIdentity;
  const assetRidSnapshotRef = useRef(assetRidSnapshot);
  assetRidSnapshotRef.current = assetRidSnapshot;
  const clearAssetSelection = useCallback(() => {
    resolutionCoordinator.cancelFetch();
    dispatchAssetIdentity({ type: 'clear' });
  }, [resolutionCoordinator]);

  // The asset card a run implied goes with the run, unless the query saved an asset of its own.
  const lastImpliedAssetRid = useRef('');
  useEffect(() => {
    if (lastImpliedAssetRid.current && !impliedAssetRid && !query.assetRid) {
      clearAssetSelection();
    }
    lastImpliedAssetRid.current = impliedAssetRid;
  }, [impliedAssetRid, query.assetRid, clearAssetSelection]);

  const assetOptions = useCallback<PickerOptionsLoader>(
    async (searchText: string): Promise<AssetOption[]> => {
      const requestId = resolutionCoordinator.startAssetOptionsRequest();
      if (searchText.startsWith('$')) {
        return dashboardVariableOptions(searchText);
      }
      try {
        const found = await searchAssets(datasource, searchText);
        if (resolutionCoordinator.isCurrentAssetOptionsRequest(requestId)) {
          latestAssetOptionsAssetsRef.current = found;
        }
        return buildAssetOptions({
          assets: found,
          selectedAsset: visibleAssetIdentityRef.current.selectedAsset,
          assetRid: assetRidSnapshotRef.current,
        });
      } catch {
        // Only the request id gates the alert: each new search bumps it (and so
        // does unmount), so a superseded search stays quiet while a genuine
        // failure of the latest request always surfaces.
        if (resolutionCoordinator.isCurrentAssetOptionsRequest(requestId)) {
          latestAssetOptionsAssetsRef.current = [];
          notifyError('Unable to load Nominal assets', 'Check the data source configuration and try again.');
        }
        return [];
      }
    },
    [datasource, resolutionCoordinator]
  );

  // A dataset query keeps no asset, so the one picked before it is cleared like a removed RID.
  const shownAssetRid = isDatasetQuery(query) ? '' : impliedAssetRid || query?.assetRid;
  useEffect(() => {
    let reconcileSignal: AbortSignal | undefined;

    const action = decideAssetReconcile({
      assetRid: shownAssetRid,
      selectedAssetRid: selectedAsset?.rid,
      assetRidResolution: assetRidSnapshot,
    });

    if (action?.kind === 'fetchByRid') {
      reconcileSignal = resolutionCoordinator.beginFetch();
      applyAssetFromRid(action.rid, action.label, reconcileSignal);
    } else if (action?.kind === 'clearIdentity') {
      dispatchAssetIdentity({ type: 'clear' });
    }

    return reconcileSignal ? () => resolutionCoordinator.cancelFetch(reconcileSignal) : undefined;
  }, [shownAssetRid, selectedAsset?.rid, assetRidSnapshot, applyAssetFromRid, resolutionCoordinator]);

  useEffect(() => {
    if (selectedAsset) {
      if (!assetRidIsResolved || selectedAsset.rid !== assetRidResolved) {
        return;
      }

      // Derive scopes from the raw selected asset, not the visible view: the
      // visible view masks to [] while a different asset's resolution is
      // pending, which would misclassify the saved scope as invalid and clear
      // it even though the guard above confirmed this asset is current.
      const scopeNames = getSupportedScopeNames(selectedAsset);

      if (hasUserInteracted) {
        const q = queryRef.current;
        const resolvedCurrentScope = dataScopeResolution.resolved;
        const scopeIsValid = scopeNames.includes(resolvedCurrentScope);

        if (q?.dataScopeName?.includes('$')) {
          // skip - variable will be resolved at query time
        } else if (scopeNames.length === 1 && q?.dataScopeName !== scopeNames[0]) {
          onChange(changeSelectedDataScopeQuery(q, scopeNames[0]));
        } else if (!scopeIsValid && q?.dataScopeName) {
          onChange(changeSelectedDataScopeQuery(q, ''));
        }
      }
    }
    // Intentionally omit data-scope resolution deps here. This effect mutates
    // dataScopeName in response to a selected asset becoming current after user
    // interaction; the latest query is read through queryRef.current. Template
    // scopes are preserved for query time, so running on each resolved $scope
    // change would broaden when concrete dataScopeName can be auto-cleared or
    // rewritten.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedAsset, onChange, hasUserInteracted, assetRidResolved, assetRidIsResolved]);

  const selectAsset = useCallback(
    (value: string) => {
      const trimmedValue = value.trim();
      const isVariable = trimmedValue.includes('$');
      if (trimmedValue && !isVariable && ridType(trimmedValue) !== 'asset') {
        setInputError('Not an asset RID');
        return;
      }
      setInputError(undefined);
      markInteracted();

      if (!trimmedValue) {
        // A blank/whitespace selection clears the asset rather than committing
        // whitespace as the assetRid and firing a doomed by-RID fetch.
        clearAssetSelection();
        onChange(changeAssetRidQuery(query, ''));
        return;
      }

      const selectedRidResolution = resolveTemplateText(trimmedValue);
      const ridToFind = isVariable ? selectedRidResolution.resolved : trimmedValue;
      const isConcreteRid = Boolean(ridToFind) && !ridToFind.includes('$');

      if (!isVariable && isAssetFullyResolved(assetIdentity, ridToFind)) {
        // Re-picking the fully resolved current asset: nothing to fetch. A fallback
        // asset (empty dataScopes) still refetches so a failed lookup stays retryable.
        onChange(changeAssetRidQuery(query, ridToFind));
        return;
      }

      const displayedAsset = !isVariable
        ? latestAssetOptionsAssetsRef.current.find((asset) => asset.rid === ridToFind)
        : undefined;
      if (isConcreteRid && !isVariable) {
        if (displayedAsset) {
          // Displayed option: resolve immediately from the loaded asset, no fetch.
          resolutionCoordinator.cancelFetch();
          dispatchAssetIdentity({ type: 'beginResolving', rid: ridToFind });
          dispatchAssetIdentity({
            type: 'resolveAsset',
            rid: ridToFind,
            asset: displayedAsset,
            fallbackLabel: ASSET_RID_FALLBACK_LABEL,
          });
        } else if (ridToFind === (query?.assetRid || impliedAssetRid)) {
          // Same-RID retry of a fallback asset: the saved RID is unchanged and
          // beginResolving does not change the raw selectedAsset, so neither
          // reconcile trigger fires. Fetch directly through the single
          // controller; this cannot race reconcile.
          applyAssetFromRid(ridToFind, ASSET_RID_FALLBACK_LABEL, resolutionCoordinator.beginFetch());
        } else {
          // New/changed RID: mask stale controls now; the onChange below changes
          // assetRid and the reconcile effect performs the by-RID fetch.
          dispatchAssetIdentity({ type: 'beginResolving', rid: ridToFind });
        }
      } else if (isVariable && selectedRidResolution.isResolved) {
        resolutionCoordinator.cancelFetch();
        dispatchAssetIdentity({ type: 'beginResolving', rid: selectedRidResolution.resolved });
      } else {
        clearAssetSelection();
      }

      if (isVariable) {
        onChange(changeAssetRidQuery(query, trimmedValue));
      } else if (isConcreteRid) {
        onChange(changeAssetRidQuery(query, ridToFind));
      }
    },
    [
      applyAssetFromRid,
      assetIdentity,
      clearAssetSelection,
      impliedAssetRid,
      markInteracted,
      onChange,
      query,
      resolutionCoordinator,
      resolveTemplateText,
    ]
  );

  const selectDataScope = useCallback(
    (dataScopeName: string) => {
      markInteracted();
      onChange(changeSelectedDataScopeQuery(query, dataScopeName));
    },
    [markInteracted, onChange, query]
  );

  // A search still in flight when the picker is hidden stays quiet, and a rejected entry is forgotten.
  useEffect(
    () => () => {
      resolutionCoordinator.startAssetOptionsRequest();
      setInputError(undefined);
    },
    [active, resolutionCoordinator]
  );

  useEffect(() => {
    resolutionCoordinator.markMounted();
    return () => {
      resolutionCoordinator.markUnmounted();
      resolutionCoordinator.cancelFetch();
    };
  }, [resolutionCoordinator]);

  const assetNotFound = assetIdentity.notFound && selectedAsset?.rid === assetRidResolved;
  const assetError = assetRidIsResolved
    ? runAssetError ?? resolvedRidError(assetRidResolved, 'asset') ?? (assetNotFound ? 'Asset not found' : undefined)
    : undefined;
  // An invalid value must not keep showing the asset that was loaded for the previous value.
  const shownAsset = assetError ? null : visibleAssetIdentity.selectedAsset;

  // A run alone shows its asset as a placeholder, not as a value.
  const isImplied = !query.assetRid && impliedAssetRid !== '';
  const assetSelectValue = useMemo(
    () => (isImplied ? null : getAssetSelectValue({ assetRid: assetRidSnapshot, selectedAsset: shownAsset })),
    [isImplied, assetRidSnapshot, shownAsset]
  );
  const assetPlaceholder = isImplied && shownAsset ? `From run: ${shownAsset.title}` : undefined;

  const dataScopeOptions = useMemo(
    () =>
      buildDataScopeOptions({
        dataScopes: visibleAssetIdentity.dataScopes,
        dataScopeName: dataScopeResolutionSnapshot,
      }),
    [visibleAssetIdentity.dataScopes, dataScopeResolutionSnapshot]
  );

  const assetComplete = assetRidResolved !== '' && assetRidIsResolved && !assetError;
  const resolvedScopeName = dataScopeResolution.resolved;
  const channelSource = useMemo<ChannelSource>(
    () => ({
      complete: assetComplete,
      dataSourceRids: shownAsset ? resolveDataSourceRids(shownAsset, resolvedScopeName || undefined) : [],
      canSearchChannels: shownAsset !== null,
      channelPickerKey: `${assetRidResolved || 'no-asset'}-${resolvedScopeName}`,
    }),
    [assetComplete, shownAsset, assetRidResolved, resolvedScopeName]
  );
  const sourceIsResolved = assetRidIsResolved && dataScopeResolution.isResolved;
  const tagSource = useMemo<TagSource | undefined>(
    () => (sourceIsResolved ? { assetRid: assetRidResolved, dataScopeName: resolvedScopeName } : undefined),
    [sourceIsResolved, assetRidResolved, resolvedScopeName]
  );

  return {
    selectedAsset: shownAsset,
    assetOptions,
    assetSelectValue,
    assetPlaceholder,
    assetResolution: assetRidResolution,
    assetError: inputError ?? assetError,
    channelSource,
    tagSource,
    dataScopeOptions,
    selectAsset,
    selectDataScope,
  };
}
