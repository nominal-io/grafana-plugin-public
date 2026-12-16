import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { NominalQuery } from '../../types';
import {
  badRequestMessage,
  fetchAssetsByRid,
  fetchRunsByRid,
  formatRunLabel,
  searchRuns,
  type ResourceClient,
  type RunItem,
} from '../../utils/api';
import { multiValueRids, ridType } from '../../utils/rid';
import { changeRunRidQuery } from './queryMutations';
import { assetToOption, resolvedRidError } from './queryBuilderOptions';
import { notifyError } from './notifyError';
import { dashboardVariableOptions } from './variableOptions';
import { templateDisplayLabel, useResolutionSnapshot, type TemplateValueResolution } from './templateResolution';
import type { PickerOption, PickerOptionsLoader } from './queryBuilderTypes';

interface UseRunSelectionArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  datasource: ResourceClient;
  runRidResolution: TemplateValueResolution;
  /** The run variable is set to All, which means no run. */
  runOnAll: boolean;
  assetRidResolution: TemplateValueResolution;
  markInteracted: () => void;
  /** Whether the run picker is shown. */
  active: boolean;
  timeZone?: string;
}

export interface RunSelectionModel {
  /** The run RID when the field resolves to one run, or empty. */
  rid: string;
  run: RunItem | null;
  runOptions: PickerOptionsLoader;
  runSelectValue: PickerOption | null;
  runError: string | undefined;
  /** The one asset of the run, or the one selected asset of a multi-value asset that is in the run. It is
   *  never saved. */
  impliedAssetRid: string;
  /** Set when the run alone, or the run with a multi-value asset, does not name one asset. */
  runAssetError: string | undefined;
  /** Loads the run's assets on first call, to lead the Asset menu. */
  runAssets: () => Promise<PickerOption[]>;
  selectRun: (value: string) => void;
}

const isRejectedRequest = (error: unknown) => {
  const { status } = (error ?? {}) as { status?: number };
  return status !== undefined && status >= 400 && status < 500 && ![401, 408, 429].includes(status);
};

/** `multiValue` names the asset field as written and its current value, for a multi-value asset. */
function runAssetError(
  inRun: string[],
  multiValue: { raw: string; resolved: string } | undefined,
  runLabel: string
): string | undefined {
  if (inRun.length === 1) {
    return undefined;
  }
  if (!multiValue) {
    return inRun.length ? `This run has ${inRun.length} assets. Pick one.` : undefined;
  }
  return inRun.length
    ? `Has ${inRun.length} values in this run. Pick one.`
    : `Asset ${multiValue.raw}, currently ${multiValue.resolved}, is not part of run ${runLabel}.`;
}

export function useRunSelection({
  query,
  onChange,
  datasource,
  runRidResolution,
  runOnAll,
  assetRidResolution,
  markInteracted,
  active,
  timeZone,
}: UseRunSelectionArgs): RunSelectionModel {
  const snapshot = useResolutionSnapshot(runRidResolution);
  const rid = runOnAll || !snapshot.isResolved ? '' : snapshot.resolved.trim();
  const ridError = rid ? resolvedRidError(rid, 'run') : undefined;
  // A multi-value asset variable resolves to several values, so the run search then covers all assets.
  const assetRid =
    assetRidResolution.isResolved && ridType(assetRidResolution.resolved) === 'asset'
      ? assetRidResolution.resolved
      : '';
  // `run: null` is a lookup that found nothing, or failed; no entry means loading.
  const [lookup, setLookup] = useState<{ rid: string; run: RunItem | null; failed?: { error: unknown } }>();
  // Each pick looks the run up again, so picking it again retries a failed lookup.
  const [pickCount, setPickCount] = useState(0);
  // A typed value that was not a run RID; the query keeps its previous run.
  const [inputError, setInputError] = useState<string>();

  useEffect(() => {
    if (!rid || ridError) {
      return;
    }
    let cancelled = false;
    fetchRunsByRid(datasource, [rid])
      .then(([found]) => !cancelled && setLookup({ rid, run: found ?? null }))
      .catch((error) => !cancelled && setLookup({ rid, run: null, failed: { error } }));
    return () => {
      cancelled = true;
    };
  }, [datasource, rid, ridError, pickCount]);

  const current = lookup?.rid === rid ? lookup : undefined;
  const run = current?.run ?? null;

  const searchRequestId = useRef(0);
  // A search still in flight when the picker is hidden or unmounted stays quiet, and a rejected entry is forgotten.
  useEffect(
    () => () => {
      searchRequestId.current += 1;
      setInputError(undefined);
    },
    [active]
  );

  const runOptions = useCallback<PickerOptionsLoader>(
    async (searchText) => {
      const requestId = ++searchRequestId.current;
      if (searchText.startsWith('$')) {
        return dashboardVariableOptions(searchText);
      }
      try {
        const runs = await searchRuns(datasource, { searchText, ...(assetRid && { assetRids: [assetRid] }) });
        return runs.map((found) => ({
          label: formatRunLabel(found, timeZone),
          value: found.rid,
          description: `#${found.runNumber}${found.assetRids.length > 1 ? ` · ${found.assetRids.length} assets` : ''}`,
        }));
      } catch (error) {
        if (searchRequestId.current === requestId) {
          notifyError(
            'Unable to load Nominal runs',
            badRequestMessage(error, 'Check the data source configuration and try again.')
          );
        }
        return [];
      }
    },
    [datasource, assetRid, timeZone]
  );

  const runAssets = useMemo(() => {
    let loaded: Promise<PickerOption[]> | undefined;
    return () => {
      if (!run?.assetRids.length) {
        return Promise.resolve([]);
      }
      return (loaded ??= fetchAssetsByRid(datasource, run.assetRids).then(
        (assets) => assets.map(assetToOption),
        (error) => {
          // A request the server rejects fails the same way again, so only other failures are retried.
          if (!isRejectedRequest(error)) {
            loaded = undefined;
          }
          return [];
        }
      ));
    };
  }, [datasource, run]);

  const runSelectValue = useMemo<PickerOption | null>(() => {
    if (!snapshot.raw) {
      return null;
    }
    const name = run ? formatRunLabel(run, timeZone) : undefined;
    const label = runOnAll
      ? `${snapshot.raw} \u2192 All runs`
      : snapshot.hasTemplate
      ? templateDisplayLabel(snapshot, name)
      : name ?? snapshot.raw;
    return { label, value: snapshot.raw };
  }, [snapshot, run, runOnAll, timeZone]);

  const selectRun = useCallback(
    (value: string) => {
      const trimmed = value.trim();
      if (trimmed && !trimmed.includes('$') && ridType(trimmed) !== 'run') {
        setInputError('Not a run RID');
        return;
      }
      setInputError(undefined);
      markInteracted();
      setPickCount((count) => count + 1);
      onChange(changeRunRidQuery(query, trimmed));
    },
    [markInteracted, onChange, query]
  );

  // A run picks the asset from a multi-value asset, as the backend does.
  const selectedAssets = assetRidResolution.isResolved
    ? multiValueRids(assetRidResolution.resolved, 'asset')
    : undefined;
  const candidates = run && (query.assetRid ? selectedAssets : run.assetRids);
  const inRun = candidates?.filter((rid) => run?.assetRids.includes(rid)) ?? [];
  const impliedAssetRid = inRun.length === 1 ? inRun[0] : '';
  return {
    rid: ridError ? '' : rid,
    run,
    runOptions,
    runSelectValue,
    runError:
      inputError ??
      ridError ??
      (runOnAll && !query.assetRid ? 'Pick an asset to use All runs' : undefined) ??
      (current?.failed
        ? badRequestMessage(current.failed.error, 'Unable to load the run. Pick it again to retry.')
        : current && !run
        ? 'Run not found'
        : run && assetRid && !run.assetRids.includes(assetRid)
        ? 'Not a run of the selected asset'
        : undefined),
    impliedAssetRid,
    runAssetError: candidates
      ? runAssetError(
          inRun,
          query.assetRid ? { raw: query.assetRid, resolved: assetRidResolution.resolved } : undefined,
          formatRunLabel(run, timeZone)
        )
      : undefined,
    runAssets,
    selectRun,
  };
}
