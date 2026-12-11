import {
  AggregationType,
  DEFAULT_AGGREGATIONS,
  isArrayChannelType,
  isDatasetQuery,
  QUERY_TYPE_COMPUTE,
  type LogSearchMode,
  type NominalQuery,
  type StructFieldType,
  type TagFilter,
} from '../../types';

// A blank RID removes the key rather than saving an empty one.
export function changeAssetRidQuery(query: NominalQuery, assetRid: string): NominalQuery {
  const { datasetRid: _datasetRid, assetRid: _assetRid, ...rest } = query;
  return assetRid ? { ...rest, assetRid } : rest;
}

export function changeRunRidQuery(query: NominalQuery, runRid: string): NominalQuery {
  const { datasetRid: _datasetRid, runRid: _runRid, ...rest } = query;
  return runRid ? { ...rest, runRid } : rest;
}

export function changeDatasetRidQuery(query: NominalQuery, datasetRid: string): NominalQuery {
  const { assetRid: _assetRid, runRid: _runRid, dataScopeName: _dataScopeName, ...rest } = query;
  return { ...rest, datasetRid };
}

export function changeSelectedDataScopeQuery(query: NominalQuery, dataScopeName: string): NominalQuery {
  return {
    ...query,
    dataScopeName,
    queryType: QUERY_TYPE_COMPUTE,
  };
}

// Tag filters, Split by and the log search mean different things on log and other channels. A struct field
// applies only to a struct channel, and an index only to an array channel. A templated channel keeps them, since
// the variable can pick such a channel again and the backend ignores them on other channels.
function clearedWhenKindChanges(query: NominalQuery, newType: string, channel = query.channel): NominalQuery {
  const oldType = query.channelDataType;
  const keepAll = !newType || channel?.includes('$');
  const { structFieldPath: _p, structFieldType: _t, ...unstructured } = query;
  const withField = keepAll || newType === 'struct' ? query : unstructured;
  const { arrayIndex: _i, arrayAllElements: _a, ...unindexed } = withField;
  const kept = keepAll || isArrayChannelType(newType) ? withField : unindexed;
  if (!oldType || !newType || (oldType === 'log') === (newType === 'log')) {
    return kept;
  }
  const { tagFilters: _f, splitByTags: _s, logSearch: _l, logSearchMode: _m, ...rest } = kept;
  return rest;
}

export function changeSelectedChannelQuery(
  query: NominalQuery,
  {
    channel,
    dataType,
  }: {
    channel: string;
    dataType: string;
  }
): NominalQuery {
  const kept = clearedWhenKindChanges(query, dataType, channel);
  return {
    ...kept,
    // An array query without an index reads element 0 with a notice asking for one, so a picked array channel
    // starts at 0 explicitly.
    ...(isArrayChannelType(dataType) && !kept.arrayIndex && { arrayIndex: '0' }),
    channel,
    channelDataType: dataType,
    // A dataset query has no data scope; do not add an empty one.
    ...(!isDatasetQuery(query) && { dataScopeName: query?.dataScopeName || '' }),
    queryType: QUERY_TYPE_COMPUTE,
  };
}

export function inferChannelDataTypeQuery(query: NominalQuery, channelDataType: string): NominalQuery {
  return { ...clearedWhenKindChanges(query, channelDataType), channelDataType };
}

export function changeAggregationsQuery(query: NominalQuery, aggregations: string[]): NominalQuery {
  let selected = aggregations;
  if (aggregations.includes(AggregationType.Lttb)) {
    selected =
      aggregations.length > 1 && query.aggregations?.includes(AggregationType.Lttb)
        ? aggregations.filter((aggregation) => aggregation !== AggregationType.Lttb)
        : [AggregationType.Lttb];
  }
  return {
    ...query,
    aggregations: selected.length > 0 ? selected : [...DEFAULT_AGGREGATIONS],
  };
}

const withTagFilters = (query: NominalQuery, tagFilters: TagFilter[]): NominalQuery => {
  const { tagFilters: _previous, ...rest } = query;
  return tagFilters.length > 0 ? { ...rest, tagFilters } : rest;
};

export function addTagFilterQuery(query: NominalQuery): NominalQuery {
  return withTagFilters(query, [...(query.tagFilters ?? []), { key: '', operator: '=', values: [] }]);
}

export function removeTagFilterQuery(query: NominalQuery, index: number): NominalQuery {
  return withTagFilters(
    query,
    (query.tagFilters ?? []).filter((_, i) => i !== index)
  );
}

/** Changing a row's key clears its values, which belong to the old key. */
export function changeTagFilterQuery(query: NominalQuery, index: number, patch: Partial<TagFilter>): NominalQuery {
  return withTagFilters(
    query,
    (query.tagFilters ?? []).map((filter, i) => {
      if (i !== index) {
        return filter;
      }
      const keyChanged = patch.key !== undefined && patch.key !== filter.key;
      return { ...filter, ...patch, ...(keyChanged && { values: [] }) };
    })
  );
}

export function changeSplitByQuery(query: NominalQuery, splitByTags: string[]): NominalQuery {
  const { splitByTags: _previous, ...rest } = query;
  return splitByTags.length > 0 ? { ...rest, splitByTags } : rest;
}

export function changeStructFieldQuery(
  query: NominalQuery,
  patch: { structFieldPath?: string; structFieldType?: StructFieldType }
): NominalQuery {
  const { structFieldPath, ...rest } = { ...query, ...patch };
  return structFieldPath ? { ...rest, structFieldPath } : rest;
}

// All elements reads the last array in each bucket and returns its own series per element, so aggregations and
// Split by do not apply. The index is kept for a switch back, and Index without one reads 0.
export function changeArrayAllElementsQuery(query: NominalQuery, all: boolean): NominalQuery {
  const { arrayAllElements: _a, ...indexed } = query;
  const { aggregations: _g, splitByTags: _s, ...rest } = indexed;
  return all ? { ...rest, arrayAllElements: true } : { ...indexed, arrayIndex: indexed.arrayIndex || '0' };
}

// A cleared index is saved as 0, which it reads, so the query does not get the notice for a missing index.
export function changeArrayIndexQuery(query: NominalQuery, arrayIndex: string): NominalQuery {
  return { ...query, arrayIndex: arrayIndex.trim() || '0' };
}

export function changeLogSearchQuery(
  query: NominalQuery,
  patch: { logSearch?: string; logSearchMode?: LogSearchMode }
): NominalQuery {
  const { logSearch, ...rest } = { ...query, ...patch };
  return logSearch ? { ...rest, logSearch } : rest;
}
