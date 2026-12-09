// eslint-disable-next-line @typescript-eslint/no-deprecated
import { act, renderHook } from '@testing-library/react';
import { AggregationType, DEFAULT_AGGREGATIONS, type NominalQuery } from '../../types';
import { AGGREGATION_RUN_DELAY_MS, useAggregationRun } from './useAggregationRun';

function makeQuery(overrides: Partial<NominalQuery> = {}): NominalQuery {
  return {
    refId: 'A',
    assetRid: 'ri.scout.main.asset.abc',
    dataScopeName: 'default',
    channel: 'temp',
    queryType: 'compute',
    ...overrides,
  } as NominalQuery;
}

describe('useAggregationRun', () => {
  afterEach(() => jest.useRealTimers());

  const dataset = (datasetRid: string) => makeQuery({ assetRid: undefined, dataScopeName: undefined, datasetRid });
  const run = (runRid: string) => makeQuery({ assetRid: undefined, runRid });

  it.each([
    { name: 'the channel of an asset query', from: makeQuery(), to: makeQuery({ channel: 'pressure' }) },
    { name: 'the data scope of an asset query', from: makeQuery(), to: makeQuery({ dataScopeName: 'other' }) },
    { name: 'the dataset of a dataset query', from: dataset('ri.dataset.1'), to: dataset('ri.dataset.2') },
    { name: 'the run of a run query', from: run('ri.run.1'), to: run('ri.run.2') },
  ])('runs when $name changes, not on mount or a same-valued copy', ({ from, to }) => {
    const onRunQuery = jest.fn();
    const { rerender } = renderHook(({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }), {
      initialProps: { query: from },
    });
    expect(onRunQuery).not.toHaveBeenCalled();
    rerender({ query: { ...from } });
    expect(onRunQuery).not.toHaveBeenCalled();
    rerender({ query: to });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not run an incomplete query', () => {
    const onRunQuery = jest.fn();
    const { rerender } = renderHook(({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }), {
      initialProps: { query: makeQuery() },
    });
    rerender({ query: makeQuery({ channel: '' }) });
    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('runs once when only the onRunQuery identity changes after a change', () => {
    // Grafana's alert rule editor passes a new onRunQuery arrow on every render.
    const run = jest.fn();
    const { rerender } = renderHook(
      ({ query, onRunQuery }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }),
      { initialProps: { query: makeQuery({ channel: '' }), onRunQuery: () => run() } }
    );
    const complete = makeQuery();
    rerender({ query: complete, onRunQuery: () => run() });
    rerender({ query: complete, onRunQuery: () => run() });
    expect(run).toHaveBeenCalledTimes(1);
  });

  it('changeAggregations normalizes empty selection to the default and calls onChange', () => {
    const onChange = jest.fn();
    const { result } = renderHook(() => useAggregationRun({ query: makeQuery(), onChange, onRunQuery: jest.fn() }));
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    act(() => {
      result.current.changeAggregations([]);
    });
    expect(onChange).toHaveBeenCalledWith(expect.objectContaining({ aggregations: [...DEFAULT_AGGREGATIONS] }));
  });

  it('debounces a rerun when the aggregations value changes', () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();
    const { rerender } = renderHook(
      ({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }),
      { initialProps: { query: makeQuery({ aggregations: [AggregationType.Mean] }) } }
    );
    onRunQuery.mockClear();

    rerender({ query: makeQuery({ aggregations: [AggregationType.Min, AggregationType.Max] }) });
    expect(onRunQuery).not.toHaveBeenCalled();

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    act(() => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
    });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not reschedule when aggregations arrive as a new array with identical values', () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();
    const { rerender } = renderHook(
      ({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }),
      { initialProps: { query: makeQuery({ aggregations: [AggregationType.Min, AggregationType.Max] }) } }
    );
    onRunQuery.mockClear();

    rerender({ query: makeQuery({ aggregations: [AggregationType.Min, AggregationType.Max] }) });
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    act(() => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
    });
    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('exposes numeric aggregation state by default', () => {
    const { result } = renderHook(() =>
      useAggregationRun({
        query: makeQuery({ aggregations: [AggregationType.Min] }),
        onChange: jest.fn(),
        onRunQuery: jest.fn(),
      })
    );
    expect(result.current.aggregationState.kind).toBe('numeric');
    expect(result.current.aggregationState.value).toEqual([AggregationType.Min]);
  });

  it('exposes string aggregation state for string channels', () => {
    const { result } = renderHook(() =>
      useAggregationRun({ query: makeQuery(), onChange: jest.fn(), onRunQuery: jest.fn(), channelDataType: 'string' })
    );
    expect(result.current.aggregationState.kind).toBe('string');
    expect(result.current.aggregationState.value).toEqual(['Mode']);
  });

  describe('tag filters', () => {
    const row = { key: 'unit', operator: '=' as const, values: ['a'] };

    const runsAfter = (from: Partial<NominalQuery>, to: Partial<NominalQuery>) => {
      jest.useFakeTimers();
      const onRunQuery = jest.fn();
      const { rerender } = renderHook(({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }), {
        initialProps: { query: makeQuery(from) },
      });
      onRunQuery.mockClear();
      rerender({ query: makeQuery(to) });
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      return onRunQuery.mock.calls.length;
    };

    it.each([
      { name: 'a complete row', from: {}, to: { tagFilters: [row] }, runs: 1 },
      { name: 'a row without values', from: {}, to: { tagFilters: [{ ...row, values: [] }] }, runs: 0 },
      { name: 'a row without a key', from: {}, to: { tagFilters: [{ ...row, key: '' }] }, runs: 0 },
      {
        name: 'an empty row next to a complete one',
        from: { tagFilters: [row] },
        to: { tagFilters: [row, { key: '', operator: '=' as const, values: [] }] },
        runs: 0,
      },
      {
        name: 'a row losing its values',
        from: { tagFilters: [row] },
        to: { tagFilters: [{ ...row, values: [] }] },
        runs: 1,
      },
      {
        name: 'a channel change beside a row without values',
        from: { tagFilters: [{ ...row, values: [] }] },
        to: { channel: 'speed', tagFilters: [{ ...row, values: [] }] },
        runs: 1,
      },
      { name: 'removing a row without values', from: { tagFilters: [{ ...row, values: [] }] }, to: {}, runs: 0 },
      { name: 'a split key', from: {}, to: { splitByTags: ['vehicle'] }, runs: 1 },
      { name: 'only blank split keys', from: {}, to: { splitByTags: [' '] }, runs: 0 },
      { name: 'a new log search', from: {}, to: { logSearch: 'x' }, runs: 1 },
      { name: 'a log search mode change with no search', from: {}, to: { logSearchMode: 'regex' as const }, runs: 0 },
    ])('reruns after the debounce for $name: $runs', ({ from, to, runs }) => {
      expect(runsAfter(from, to)).toBe(runs);
    });
  });
});
