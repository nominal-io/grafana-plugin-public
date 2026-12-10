import {
  AggregationType,
  DEFAULT_AGGREGATIONS,
  isDatasetQuery,
  QUERY_TYPE_COMPUTE,
  type LogSearchMode,
  type NominalQuery,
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

// Tag filters, Split by and the log search mean different things on log and other channels.
function clearedWhenKindChanges(query: NominalQuery, newType: string): NominalQuery {
  const oldType = query.channelDataType;
  if (!oldType || !newType || (oldType === 'log') === (newType === 'log')) {
    return query;
  }
  const { tagFilters: _f, splitByTags: _s, logSearch: _l, logSearchMode: _m, ...rest } = query;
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
  return {
    ...clearedWhenKindChanges(query, dataType),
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

export function changeLogSearchQuery(
  query: NominalQuery,
  patch: { logSearch?: string; logSearchMode?: LogSearchMode }
): NominalQuery {
  const { logSearch, ...rest } = { ...query, ...patch };
  return logSearch ? { ...rest, logSearch } : rest;
}
