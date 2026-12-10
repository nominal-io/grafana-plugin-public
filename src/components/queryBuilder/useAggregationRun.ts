import { useCallback, useEffect, useMemo, useRef } from 'react';
import type { SelectableValue } from '@grafana/data';
import { isCompleteComputeQuery, usedTagFilters, type NominalQuery } from '../../types';
import { getAggregationValue, NUMERIC_AGG_OPTIONS } from './queryBuilderOptions';
import { changeAggregationsQuery } from './queryMutations';
import type { AggregationState } from './queryBuilderTypes';

export const AGGREGATION_RUN_DELAY_MS = 400;

// A row with values but no key fails the query, so the editor waits until it has a key or is removed.
const isRunnable = (query: NominalQuery) =>
  isCompleteComputeQuery(query) && usedTagFilters(query.tagFilters).every((f) => f.key);

interface UseAggregationRunArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  onRunQuery: () => void;
  /** The channel type to show controls for, which can differ from the saved channelDataType. */
  channelDataType?: string;
}

export interface AggregationRunModel {
  aggregationState: AggregationState;
  changeAggregations: (selected: Array<SelectableValue<string>>) => void;
}

export function useAggregationRun({
  query,
  onChange,
  onRunQuery,
  channelDataType,
}: UseAggregationRunArgs): AggregationRunModel {
  const queryRef = useRef(query);
  queryRef.current = query;
  const onRunQueryRef = useRef(onRunQuery);
  onRunQueryRef.current = onRunQuery;

  // Track aggregations, tag filters and the log search by normalized value (not array identity) so a
  // content-identical array arriving as a new reference (e.g. Grafana re-cloning query targets) doesn't
  // schedule a redundant rerun. Empty aggregations normalize to DEFAULT_AGGREGATIONS; empty filter
  // rows do not count.
  const runKey = JSON.stringify([
    getAggregationValue(query?.aggregations),
    usedTagFilters(query?.tagFilters),
    // The mode alone changes nothing while the search is empty.
    query?.logSearch ? [query.logSearch, query.logSearchMode] : null,
  ]);
  const lastDebouncedRunKeyRef = useRef(runKey);

  // Trigger graph update when query is complete. onRunQuery is read through the ref:
  // the alert rule editor passes a new one every render, and rerunning on that loops.
  useEffect(() => {
    if (isRunnable(queryRef.current)) {
      onRunQueryRef.current();
    }
  }, [query?.datasetRid, query?.assetRid, query?.channel, query?.dataScopeName]);

  // Debounced re-run on aggregation and tag filter changes - coalesces rapid edits into a single requery.
  useEffect(() => {
    if (runKey === lastDebouncedRunKeyRef.current) {
      return;
    }
    lastDebouncedRunKeyRef.current = runKey;

    if (!isRunnable(queryRef.current)) {
      return;
    }
    const timer = setTimeout(() => onRunQueryRef.current(), AGGREGATION_RUN_DELAY_MS);
    return () => clearTimeout(timer);
  }, [runKey]);

  const changeAggregations = useCallback(
    (selected: Array<SelectableValue<string>>) => {
      const values = selected.map((selection) => selection.value).filter((value): value is string => value != null);
      onChange(changeAggregationsQuery(query, values));
    },
    [onChange, query]
  );

  const aggregationState = useMemo<AggregationState>(() => {
    if (channelDataType === 'string') {
      return {
        kind: 'string',
        tooltip: 'String channels only support Mode (most frequent value per time bucket)',
        value: ['Mode'],
        options: NUMERIC_AGG_OPTIONS,
      };
    }
    if (channelDataType === 'log') {
      return {
        kind: 'log',
        tooltip: 'Log channels return raw entries without aggregation',
        value: ['Logs (raw)'],
        options: NUMERIC_AGG_OPTIONS,
      };
    }
    return {
      kind: 'numeric',
      tooltip: 'Select bucket aggregations or LTTB raw points',
      value: getAggregationValue(query?.aggregations),
      options: NUMERIC_AGG_OPTIONS,
    };
  }, [query?.aggregations, channelDataType]);

  return { aggregationState, changeAggregations };
}
