import { useCallback, useMemo, useState } from 'react';
import type { DataFrame, ScopedVars, TimeRange } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { isCompleteComputeQuery, type NominalQuery } from '../../types';
import type { PickerOptionsLoader, SourceMode } from './queryBuilderTypes';
import { useAssetSelection } from './useAssetSelection';
import { useDatasetSelection } from './useDatasetSelection';
import { useRunSelection } from './useRunSelection';
import { isAllSelected } from '../../utils/templateValues';
import { useChannelOptions } from './useChannelOptions';
import { useAggregationRun } from './useAggregationRun';
import { useTagFilters } from './useTagFilters';
import { resolveQueryTemplateValues, resolveTemplateValue } from './templateResolution';

export { AGGREGATION_RUN_DELAY_MS } from './useAggregationRun';

interface UseNominalQueryBuilderArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  onRunQuery: () => void;
  datasourceUrl: string;
  mode: SourceMode;
  timeZone?: string;
  scopedVars?: ScopedVars;
  range?: TimeRange;
  series?: DataFrame[];
}

export function useNominalQueryBuilder({
  query,
  onChange,
  onRunQuery,
  datasourceUrl,
  mode,
  timeZone,
  scopedVars,
  range,
  series,
}: UseNominalQueryBuilderArgs) {
  // Whether the user has edited the source or channel, so loading a saved query does not rewrite it.
  // Set by the asset, run, dataset and channel commands; read by the asset and channel hooks.
  const [hasUserInteracted, setHasUserInteracted] = useState(false);
  const markInteracted = useCallback(() => setHasUserInteracted(true), []);

  // Compute resolved values on every render - these change when template variables change.
  // Child hooks memoize work from the primitive fields, not these object identities.
  // The last run's scopedVars carry a repeated panel's own value of the repeat variable.
  const replaceTemplateValue = useCallback(
    (value: string) => getTemplateSrv().replace(value, scopedVars),
    [scopedVars]
  );
  const queryResolution = resolveQueryTemplateValues({ query, replace: replaceTemplateValue });
  const resolveTemplateText = useCallback(
    (value: string) => resolveTemplateValue(value, replaceTemplateValue),
    [replaceTemplateValue]
  );

  const run = useRunSelection({
    query,
    onChange,
    datasourceUrl,
    runRidResolution: queryResolution.runRid,
    runOnAll: isAllSelected(query.runRid ?? '', scopedVars),
    assetRidResolution: queryResolution.assetRid,
    markInteracted,
    active: mode === 'asset',
    timeZone,
  });

  const asset = useAssetSelection({
    query,
    onChange,
    datasourceUrl,
    assetRidResolution: queryResolution.assetRid,
    dataScopeResolution: queryResolution.dataScopeName,
    resolveTemplateText,
    impliedAssetRid: run.impliedAssetRid,
    runAssetError: run.runAssetError,
    // The asset hook fills in data scopes only while Asset is the chosen source, so a lookup that
    // finishes after a switch to Dataset does not write to the query.
    hasUserInteracted: hasUserInteracted && mode === 'asset',
    markInteracted,
    active: mode === 'asset',
  });

  const dataset = useDatasetSelection({
    query,
    onChange,
    datasourceUrl,
    datasetRidResolution: queryResolution.datasetRid,
    markInteracted,
    active: mode === 'dataset',
    timeZone,
  });

  const { channelSource: source, tagSource: sourceTags } = mode === 'dataset' ? dataset : asset;
  // A run query reads the run's part of the asset, so its tags are searched there.
  const runRid = mode === 'asset' ? run.rid : '';
  const tagSource = useMemo(
    () => (sourceTags && runRid ? { ...sourceTags, runRid } : sourceTags),
    [sourceTags, runRid]
  );
  // The source tag searches and samples read, undefined while the source or channel holds a variable that did
  // not resolve.
  const searchSource = queryResolution.channel.isResolved ? tagSource : undefined;

  const channel = useChannelOptions({
    query,
    onChange,
    dataSourceRids: source.dataSourceRids,
    channelResolution: queryResolution.channel,
    datasourceUrl,
    hasUserInteracted,
    markInteracted,
  });

  const aggregation = useAggregationRun({
    query,
    onChange,
    onRunQuery,
    channelDataType: channel.channelDataType,
  });

  const tagFilters = useTagFilters({
    query,
    onChange,
    datasourceUrl,
    range,
    scopedVars,
    series,
    isLog: channel.channelDataType === 'log',
    seriesPerGroup:
      aggregation.aggregationState.kind === 'numeric' ? new Set(aggregation.aggregationState.value).size : 1,
    source: searchSource,
    channel: queryResolution.channel.resolved,
  });

  // The run's assets lead the Asset menu, above the usual search results.
  const { runAssets } = run;
  const loadAssetOptions = asset.assetOptions;
  const assetOptions = useCallback<PickerOptionsLoader>(
    async (searchText) => {
      const [found, inRunAll] = await Promise.all([loadAssetOptions(searchText), runAssets()]);
      if (searchText.startsWith('$')) {
        return found;
      }
      const needle = searchText.toLowerCase();
      const inRun = inRunAll.filter((option) => option.label?.toLowerCase().includes(needle));
      const rest = found.filter((option) => !inRun.some((o) => o.value === option.value));
      return inRun.length
        ? [...inRun.map((o) => ({ ...o, group: 'In this run' })), ...rest.map((o) => ({ ...o, group: 'Assets' }))]
        : found;
    },
    [loadAssetOptions, runAssets]
  );

  const configComplete = source.complete && isCompleteComputeQuery(query);

  return {
    asset: { ...asset, assetOptions },
    run,
    dataset,
    channel,
    aggregation,
    tagFilters,
    source,
    search: { source: searchSource, channel: queryResolution.channel.resolved },
    configComplete,
  };
}
