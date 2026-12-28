import { AggregationType, DEFAULT_AGGREGATIONS, type NominalQuery } from '../../types';
import {
  addTagFilterQuery,
  changeAggregationsQuery,
  changeAssetRidQuery,
  changeDatasetRidQuery,
  changeSelectedChannelQuery,
  changeSelectedDataScopeQuery,
  changeSplitByQuery,
  changeStructFieldQuery,
  changeTagFilterQuery,
  inferChannelDataTypeQuery,
  removeTagFilterQuery,
} from './queryMutations';

const baseQuery: NominalQuery = {
  refId: 'A',
  assetRid: 'asset-a',
  dataScopeName: 'scope-a',
  channel: 'temp',
};

describe('queryMutations', () => {
  it('persists selected data scope and channel with query-builder defaults', () => {
    expect(changeSelectedDataScopeQuery(baseQuery, 'scope-b')).toEqual(
      expect.objectContaining({
        dataScopeName: 'scope-b',
        queryType: 'compute',
      })
    );
    expect(
      changeSelectedChannelQuery(baseQuery, {
        channel: 'pressure',
        dataType: 'numeric',
      })
    ).toEqual(
      expect.objectContaining({
        channel: 'pressure',
        channelDataType: 'numeric',
        dataScopeName: 'scope-a',
        queryType: 'compute',
      })
    );
  });

  it('updates the asset RID without unrelated defaults', () => {
    expect(changeAssetRidQuery(baseQuery, 'asset-b')).toEqual(expect.objectContaining({ assetRid: 'asset-b' }));
    expect(changeAssetRidQuery(baseQuery, 'asset-b').queryType).toBeUndefined();
  });

  it('drops the source keys a dataset pick replaces', () => {
    expect(changeDatasetRidQuery({ ...baseQuery, runRid: 'run-a' }, 'dataset-a')).toEqual({
      refId: 'A',
      channel: 'temp',
      datasetRid: 'dataset-a',
    });
  });

  it('normalizes aggregation changes through one mutation helper', () => {
    expect(changeAggregationsQuery(baseQuery, [])).toEqual(
      expect.objectContaining({ aggregations: [...DEFAULT_AGGREGATIONS] })
    );
    expect(changeAggregationsQuery(baseQuery, [AggregationType.Min])).toEqual(
      expect.objectContaining({ aggregations: [AggregationType.Min] })
    );
  });

  it.each([
    { current: [AggregationType.Mean], selected: [AggregationType.Mean, AggregationType.Lttb], want: [AggregationType.Lttb] },
    { current: [AggregationType.Lttb], selected: [AggregationType.Lttb, AggregationType.Min], want: [AggregationType.Min] },
  ])('keeps LTTB exclusive when selection changes from $current to $selected', ({ current, selected, want }) => {
    expect(changeAggregationsQuery({ ...baseQuery, aggregations: current }, selected).aggregations).toEqual(want);
  });

  describe('channel type change', () => {
    const filtered: NominalQuery = {
      ...baseQuery,
      tagFilters: [{ key: 'host', operator: '=', values: ['a'] }],
      splitByTags: ['host'],
      logSearch: 'boom',
      logSearchMode: 'regex',
    };
    const pick = (q: NominalQuery) => ({ f: q.tagFilters, s: q.splitByTags, l: q.logSearch, m: q.logSearchMode });
    it.each([
      { from: 'log', to: 'numeric', kept: false },
      { from: 'string', to: 'log', kept: false },
      { from: 'numeric', to: 'string', kept: true },
      { from: 'log', to: 'log', kept: true },
    ])('$from to $to keeps filters: $kept', ({ from, to, kept }) => {
      const start = { ...filtered, channelDataType: from };
      const expected = kept ? pick(start) : { f: undefined, s: undefined, l: undefined, m: undefined };
      expect(pick(changeSelectedChannelQuery(start, { channel: 'x', dataType: to }))).toEqual(expected);
      expect(pick(inferChannelDataTypeQuery(start, to))).toEqual(expected);
    });

    const structQuery: NominalQuery = {
      ...baseQuery,
      channelDataType: 'struct',
      structFieldPath: 'meta.site',
      structFieldType: 'string',
    };
    const pickField = (q: NominalQuery) => ({ p: q.structFieldPath, t: q.structFieldType });
    it.each([
      { to: 'struct', kept: true },
      { to: '', kept: true },
      { to: 'numeric', kept: false },
      { to: 'log', kept: false },
    ])('struct to "$to" keeps the field: $kept', ({ to, kept }) => {
      const expected = kept ? pickField(structQuery) : { p: undefined, t: undefined };
      expect(pickField(changeSelectedChannelQuery(structQuery, { channel: 'x', dataType: to }))).toEqual(expected);
      expect(pickField(inferChannelDataTypeQuery(structQuery, to))).toEqual(expected);
    });

    it('keeps the struct field of a templated channel', () => {
      const templated = { ...structQuery, channel: '$chan' };
      expect(pickField(inferChannelDataTypeQuery(templated, 'numeric'))).toEqual(pickField(structQuery));
      expect(pickField(changeSelectedChannelQuery(structQuery, { channel: '$chan', dataType: 'numeric' }))).toEqual(
        pickField(structQuery)
      );
    });

    it('keeps filters while the old type is unknown', () => {
      expect(pick(inferChannelDataTypeQuery({ ...filtered, channelDataType: undefined }, 'log'))).toEqual(
        pick(filtered)
      );
    });
  });

  it('updates inferred channel data type without changing other query fields', () => {
    expect(inferChannelDataTypeQuery(baseQuery, 'string')).toEqual(
      expect.objectContaining({ assetRid: 'asset-a', channel: 'temp', channelDataType: 'string' })
    );
  });

  describe('struct field', () => {
    it('sets the path and type, and drops a cleared path', () => {
      const set = changeStructFieldQuery(baseQuery, { structFieldPath: 'meta.span.max', structFieldType: 'numeric' });
      expect(set).toEqual(expect.objectContaining({ structFieldPath: 'meta.span.max', structFieldType: 'numeric' }));
      expect(changeStructFieldQuery(set, { structFieldPath: '' })).not.toHaveProperty('structFieldPath');
    });
  });

  describe('split by', () => {
    it('sets the keys and drops the field when none are left', () => {
      const split = changeSplitByQuery(baseQuery, ['vehicle']);
      expect(split.splitByTags).toEqual(['vehicle']);
      expect(changeSplitByQuery(split, [])).not.toHaveProperty('splitByTags');
    });
  });

  describe('tag filters', () => {
    const withRows = { ...baseQuery, tagFilters: [{ key: 'unit', operator: '=' as const, values: ['a'] }] };

    it('adds an empty row', () => {
      expect(addTagFilterQuery(baseQuery).tagFilters).toEqual([{ key: '', operator: '=', values: [] }]);
      expect(addTagFilterQuery(withRows).tagFilters).toHaveLength(2);
    });

    it('removes a row and drops the field when none are left', () => {
      expect(removeTagFilterQuery(withRows, 0)).not.toHaveProperty('tagFilters');
    });

    it('clears the values when the key changes, not when only the operator does', () => {
      expect(changeTagFilterQuery(withRows, 0, { key: 'stage' }).tagFilters).toEqual([
        { key: 'stage', operator: '=', values: [] },
      ]);
      expect(changeTagFilterQuery(withRows, 0, { operator: '!=' }).tagFilters).toEqual([
        { key: 'unit', operator: '!=', values: ['a'] },
      ]);
    });
  });
});
