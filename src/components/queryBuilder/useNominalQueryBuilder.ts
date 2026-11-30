import { useCallback, useState } from 'react';
import type { DataFrame, ScopedVars, TimeRange } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { isCompleteComputeQuery, type NominalQuery } from '../../types';
import type { SourceMode } from './queryBuilderTypes';
import { useAssetSelection } from './useAssetSelection';
import { useDatasetSelection } from './useDatasetSelection';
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
  // Set by the asset, dataset and channel commands; read by the asset and channel hooks.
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

  const asset = useAssetSelection({
    query,
    onChange,
    datasourceUrl,
    assetRidResolution: queryResolution.assetRid,
    dataScopeResolution: queryResolution.dataScopeName,
    resolveTemplateText,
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

  const { channelSource: source, tagSource } = mode === 'dataset' ? dataset : asset;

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
    source: queryResolution.channel.isResolved ? tagSource : undefined,
    channel: queryResolution.channel.resolved,
  });

  const configComplete = source.complete && isCompleteComputeQuery(query);

  return { asset, dataset, channel, aggregation, tagFilters, source, configComplete };
}
