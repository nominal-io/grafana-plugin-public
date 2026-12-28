import { useCallback, useEffect, useMemo, useRef } from 'react';
import type { SelectableValue } from '@grafana/data';
import {
  isArrayChannelType,
  isCompleteComputeQuery,
  usedTagFilters,
  valueDataType,
  type NominalQuery,
} from '../../types';
import { getAggregationValue, NUMERIC_AGG_OPTIONS } from './queryBuilderOptions';
import { changeAggregationsQuery } from './queryMutations';
import type { AggregationState } from './queryBuilderTypes';

export const AGGREGATION_RUN_DELAY_MS = 400;

// A row with values but no key fails the query, and so does a struct channel without a field, so the editor waits
// until the query has them. channelDataType is the channel's type when known, which for a templated channel can
// differ from the saved one.
export const isRunnable = (query: NominalQuery, channelDataType = query.channelDataType) =>
  isCompleteComputeQuery(query) &&
  usedTagFilters(query.tagFilters).every((f) => f.key) &&
  (channelDataType !== 'struct' || Boolean(query.structFieldPath?.trim()));

interface UseAggregationRunArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  onRunQuery: () => void;
  /** The channel's type, which can differ from the saved channelDataType. */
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
  const channelDataTypeRef = useRef(channelDataType);
  channelDataTypeRef.current = channelDataType;
  const valueType = valueDataType({ channelDataType, structFieldType: query?.structFieldType });
  const allElements = isArrayChannelType(channelDataType) && Boolean(query?.arrayAllElements);

  // The fields a debounced rerun follows, compared by value so a content-identical copy (Grafana
  // re-clones query targets) does not rerun. Rows without values and blank split keys do not count.
  const runKey = JSON.stringify([
    getAggregationValue(query?.aggregations),
    usedTagFilters(query?.tagFilters),
    (query?.splitByTags ?? []).filter((key) => key.trim()),
    // The mode alone changes nothing while the search is empty.
    query?.logSearch ? [query.logSearch, query.logSearchMode] : null,
    query?.structFieldPath ? [query.structFieldPath, query.structFieldType] : null,
    // An empty index reads element 0.
    query?.arrayAllElements ? 'all' : query?.arrayIndex || '0',
  ]);
  const lastDebouncedRunKeyRef = useRef(runKey);

  // Run when the user completes or changes the query, not on mount: Grafana already runs a
  // saved query when the editor opens, and Grafana 13.4 mounts the editor twice. onRunQuery is
  // read through the ref: the alert rule editor passes a new one every render.
  const selectionKey = JSON.stringify([
    query?.datasetRid,
    query?.assetRid,
    query?.runRid,
    query?.channel,
    query?.dataScopeName,
  ]);
  const lastSelectionKeyRef = useRef(selectionKey);
  useEffect(() => {
    if (selectionKey === lastSelectionKeyRef.current) {
      return;
    }
    lastSelectionKeyRef.current = selectionKey;
    if (isRunnable(queryRef.current, channelDataTypeRef.current)) {
      onRunQueryRef.current();
    }
  }, [selectionKey]);

  // Debounced rerun when the run key changes; coalesces rapid edits into one query.
  useEffect(() => {
    if (runKey === lastDebouncedRunKeyRef.current) {
      return;
    }
    lastDebouncedRunKeyRef.current = runKey;

    if (!isRunnable(queryRef.current, channelDataTypeRef.current)) {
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
    if (allElements) {
      return {
        kind: 'array',
        tooltip:
          'All reads the last array in each time bucket, so each element shows its last value rather than a Mean, Min or Max. To aggregate an element, choose Index, or add one query per index.',
        value: ['Last'],
        options: NUMERIC_AGG_OPTIONS,
      };
    }
    if (valueType === 'string') {
      return {
        kind: 'string',
        tooltip: 'String channels only support Mode (most frequent value per time bucket)',
        value: ['Mode'],
        options: NUMERIC_AGG_OPTIONS,
      };
    }
    if (valueType === 'log') {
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
  }, [allElements, query?.aggregations, valueType]);

  return { aggregationState, changeAggregations };
}
