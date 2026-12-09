import { useCallback, useEffect, useMemo, useRef } from 'react';
import type { SelectableValue } from '@grafana/data';
import type { NominalQuery } from '../../types';
import { getAggregationValue, NUMERIC_AGG_OPTIONS } from './queryBuilderOptions';
import { changeAggregationsQuery } from './queryMutations';
import type { AggregationState } from './queryBuilderTypes';

export const AGGREGATION_RUN_DELAY_MS = 400;

type QueryCompletenessInput = Pick<NominalQuery, 'assetRid' | 'channel' | 'dataScopeName'> | undefined;

export function shouldRunCompleteQuery(query: QueryCompletenessInput): boolean {
  return Boolean(query?.assetRid && query.channel && query.dataScopeName);
}

interface UseAggregationRunArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  onRunQuery: () => void;
}

export interface AggregationRunModel {
  aggregationState: AggregationState;
  changeAggregations: (selected: Array<SelectableValue<string>>) => void;
}

export function useAggregationRun({ query, onChange, onRunQuery }: UseAggregationRunArgs): AggregationRunModel {
  const queryRef = useRef(query);
  queryRef.current = query;
  const onRunQueryRef = useRef(onRunQuery);
  onRunQueryRef.current = onRunQuery;

  // Track aggregations by normalized value (not array identity) so a content-identical
  // array arriving as a new reference (e.g. Grafana re-cloning query targets) doesn't
  // schedule a redundant rerun. Empty/undefined normalizes to DEFAULT_AGGREGATIONS.
  const aggregationsKey = getAggregationValue(query?.aggregations).join('|');
  const lastDebouncedAggregationsKeyRef = useRef(aggregationsKey);

  // Run when the user completes or changes the query, not on mount: Grafana already runs a
  // saved query when the editor opens, and Grafana 13.4 mounts the editor twice. onRunQuery is
  // read through the ref: the alert rule editor passes a new one every render.
  const runKey = JSON.stringify([query?.assetRid, query?.channel, query?.dataScopeName]);
  const lastRunKeyRef = useRef(runKey);
  useEffect(() => {
    if (runKey === lastRunKeyRef.current) {
      return;
    }
    lastRunKeyRef.current = runKey;
    if (shouldRunCompleteQuery(queryRef.current)) {
      onRunQueryRef.current();
    }
  }, [runKey]);

  // Debounced re-run on aggregation changes - coalesces rapid toggles into a single requery.
  // Compared by normalized value so logically identical aggregations in a new array
  // reference don't schedule a redundant rerun.
  useEffect(() => {
    if (aggregationsKey === lastDebouncedAggregationsKeyRef.current) {
      return;
    }
    lastDebouncedAggregationsKeyRef.current = aggregationsKey;

    if (!shouldRunCompleteQuery(queryRef.current)) {
      return;
    }
    const timer = setTimeout(() => onRunQueryRef.current(), AGGREGATION_RUN_DELAY_MS);
    return () => clearTimeout(timer);
  }, [aggregationsKey]);

  const changeAggregations = useCallback(
    (selected: Array<SelectableValue<string>>) => {
      const values = selected.map((selection) => selection.value).filter((value): value is string => value != null);
      onChange(changeAggregationsQuery(query, values));
    },
    [onChange, query]
  );

  const aggregationState = useMemo<AggregationState>(() => {
    if (query?.channelDataType === 'string') {
      return {
        kind: 'string',
        tooltip: 'String channels only support Mode (most frequent value per time bucket)',
        value: ['Mode'],
        options: NUMERIC_AGG_OPTIONS,
      };
    }
    if (query?.channelDataType === 'log') {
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
  }, [query?.aggregations, query?.channelDataType]);

  return { aggregationState, changeAggregations };
}
