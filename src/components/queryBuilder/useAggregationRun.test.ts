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

  it('runs when the asset, data scope or channel changes on a complete query, not on mount', () => {
    const onRunQuery = jest.fn();
    const { rerender } = renderHook(({ query }) => useAggregationRun({ query, onChange: jest.fn(), onRunQuery }), {
      initialProps: { query: makeQuery() },
    });
    expect(onRunQuery).not.toHaveBeenCalled();
    rerender({ query: makeQuery() });
    expect(onRunQuery).not.toHaveBeenCalled();
    rerender({ query: makeQuery({ channel: 'pressure' }) });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
    rerender({ query: makeQuery({ channel: '' }) });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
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
      useAggregationRun({ query: makeQuery({ channelDataType: 'string' }), onChange: jest.fn(), onRunQuery: jest.fn() })
    );
    expect(result.current.aggregationState.kind).toBe('string');
    expect(result.current.aggregationState.value).toEqual(['Mode']);
  });
});
