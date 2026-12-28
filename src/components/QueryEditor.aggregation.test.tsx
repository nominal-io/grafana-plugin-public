import React from 'react';
// eslint-disable-next-line @typescript-eslint/no-deprecated
import { act, render, screen, fireEvent, within, waitFor } from '@testing-library/react';
import { QueryEditor } from './QueryEditor';
import { NominalQuery, AggregationType, DEFAULT_AGGREGATIONS } from '../types';
import { getDefaultTimeRange, LoadingState } from '@grafana/data';
import { DataSource } from '../datasource';
import { setupComboboxEnv } from '../test/comboboxEnv';
import { AGGREGATION_RUN_DELAY_MS } from './queryBuilder/useNominalQueryBuilder';
import { structFieldPathError } from './StructField';
import { arrayIndexError } from './ArrayIndex';
import { isRunnable } from './queryBuilder/useAggregationRun';

// Mock Grafana runtime
const post = jest.fn();
const publish = jest.fn();

jest.mock('@grafana/runtime', () => ({
  DataSourceWithBackend: class {},
  getBackendSrv: jest.fn(() => ({ post })),
  getAppEvents: jest.fn(() => ({ publish })),
  getTemplateSrv: jest.fn(() => ({ replace: (v: string) => v })),
}));

const signedOutState = { signedIn: undefined, signIns: 0 };
const mockDatasource = {
  url: '/api/datasources/uid/test/resources',
  subscribeOAuthState: () => () => {},
  getOAuthState: () => signedOutState,
} as unknown as DataSource;

const ASSET_RID = 'ri.scout.main.asset.abc123';
const ASSET = {
  rid: ASSET_RID,
  title: 'Test Asset',
  labels: [],
  dataScopes: [{ dataScopeName: 'default', dataSource: { type: 'dataset', dataset: 'ri.catalog.main.dataset.1' } }],
};

const BASE_QUERY: Partial<NominalQuery> = {
  refId: 'A',
  assetRid: ASSET_RID,
  dataScopeName: 'default',
  queryType: 'compute',
};

function makeQuery(overrides: Partial<NominalQuery> = {}): NominalQuery {
  return { ...BASE_QUERY, ...overrides } as NominalQuery;
}

function getAggregationSection() {
  const label = screen.getByText('Aggregation(s)');
  return label.closest('label')!.parentElement!;
}

async function settleInitialEffects() {
  await waitFor(() => {
    expect(post.mock.calls.length).toBeGreaterThan(0);
  });
}

describe('Aggregation widget', () => {
  beforeAll(setupComboboxEnv);

  beforeEach(() => {
    post.mockReset();
    publish.mockReset();
    post.mockImplementation(async (url: string) => (url.endsWith('/assets-by-rid') ? { [ASSET_RID]: ASSET } : {}));
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('shows LTTB under Raw points and bucket functions in separate menu groups', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [AggregationType.Lttb] })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    const combobox = within(getAggregationSection()).getByRole('combobox');
    fireEvent.click(combobox);

    expect(await screen.findByText('Raw points')).toBeInTheDocument();
    expect(screen.getByText('Bucket aggregations')).toBeInTheDocument();
    expect(within(getAggregationSection()).getAllByText('LTTB').length).toBeGreaterThan(0);
  });

  it('renders disabled Mode input for string channels', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'state', channelDataType: 'string' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    // String channels render a read-only "Mode" input instead of a multi-value picker.
    const modeInput = screen.getByDisplayValue('Mode');
    expect(modeInput).toBeInTheDocument();
    // The Grafana Input component with disabled prop renders as a visually
    // disabled field. Verify there's no combobox in the aggregation section.
    const aggSection = getAggregationSection();
    expect(within(aggSection).queryByRole('combobox')).not.toBeInTheDocument();
  });

  it('aggregation query changes trigger the current rerun path', async () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();
    const onChange = jest.fn();

    const { rerender } = render(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric' })}
        onChange={onChange}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();
    onRunQuery.mockClear();

    // Rerender with changed aggregations (simulating user selection via onChange callback)
    rerender(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [AggregationType.Min, AggregationType.Max] })}
        onChange={onChange}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );

    // Blur the aggregation combobox (not the channel Select's)
    const aggSection = getAggregationSection();
    const combobox = within(aggSection).getByRole('combobox');
    fireEvent.blur(combobox);

    expect(onRunQuery).not.toHaveBeenCalled();

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });

    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not run a complete query on mount, including after the aggregation delay', async () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({
          channel: 'temp',
          channelDataType: 'numeric',
          aggregations: [AggregationType.Mean],
        })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    expect(onRunQuery).not.toHaveBeenCalled();

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });

    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('aggregation blur without a query change does not add a rerun', async () => {
    const onRunQuery = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({
          channel: 'temp',
          channelDataType: 'numeric',
          aggregations: [...DEFAULT_AGGREGATIONS],
        })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    // Clear calls from the "query complete" auto-run effect
    onRunQuery.mockClear();

    // Blur the aggregation combobox (same value as initial -> no additional onRunQuery)
    const aggSection = getAggregationSection();
    const combobox = within(aggSection).getByRole('combobox');
    fireEvent.blur(combobox);

    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('renders disabled Logs (raw) input for log channels', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'app.logs', channelDataType: 'log' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    const logsInput = screen.getByDisplayValue('Logs (raw)');
    expect(logsInput).toBeInTheDocument();
    const aggSection = getAggregationSection();
    expect(within(aggSection).queryByRole('combobox')).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Args' })).toBeInTheDocument();
  });

  it('empty aggregations falls back to MEAN', async () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();

    const { rerender } = render(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [] })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();

    // Empty aggregations should display Mean (the DEFAULT_AGGREGATIONS fallback)
    expect(screen.getByText('Mean')).toBeInTheDocument();

    onRunQuery.mockClear();

    // Rerender with explicit ['MEAN'] — the component should treat this as identical
    // to the empty-fallback state (both normalize to DEFAULT_AGGREGATIONS), so even
    // after the debounce window no rerun should be scheduled.
    rerender(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [AggregationType.Mean] })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );

    const aggSection = getAggregationSection();
    const combobox = within(aggSection).getByRole('combobox');
    fireEvent.blur(combobox);

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });

    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('does not reschedule a rerun when aggregations arrive as a new array with identical values', async () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();

    const { rerender } = render(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [AggregationType.Min, AggregationType.Max] })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();
    onRunQuery.mockClear();

    // Simulate Grafana re-cloning the query target: same values, brand-new array reference.
    rerender(
      <QueryEditor
        query={makeQuery({ channel: 'temp', channelDataType: 'numeric', aggregations: [AggregationType.Min, AggregationType.Max] })}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });

    expect(onRunQuery).not.toHaveBeenCalled();
  });
});

describe('Struct field', () => {
  beforeAll(setupComboboxEnv);

  beforeEach(() => {
    post.mockReset();
    post.mockImplementation(async (url: string) => (url.endsWith('/assets-by-rid') ? { [ASSET_RID]: ASSET } : {}));
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  function StatefulEditor({
    initial,
    onChange,
    onRunQuery,
  }: {
    initial: NominalQuery;
    onChange: jest.Mock;
    onRunQuery: jest.Mock;
  }) {
    const [query, setQuery] = React.useState(initial);
    return (
      <QueryEditor
        query={query}
        onChange={(next) => {
          setQuery(next);
          onChange(next);
        }}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
  }

  const fieldInput = () => screen.queryByRole('textbox', { name: 'Struct field path' });

  it.each([
    { channelDataType: 'numeric', shown: false },
    { channelDataType: 'string', shown: false },
    { channelDataType: 'struct', shown: true },
  ])('shows the field row for a $channelDataType channel: $shown', async ({ channelDataType, shown }) => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'pose', channelDataType })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();
    expect(Boolean(fieldInput())).toBe(shown);
    expect(Boolean(screen.queryByRole('radiogroup', { name: 'Struct field type' }))).toBe(shown);
  });

  it('shows a missing path as an error only after an edit or a failed run', async () => {
    const struct = makeQuery({ channel: 'pose', channelDataType: 'struct' });
    const { rerender } = render(<StatefulEditor initial={struct} onChange={jest.fn()} onRunQuery={jest.fn()} />);
    await settleInitialEffects();
    expect(screen.queryByText('Set a field path.')).not.toBeInTheDocument();

    const input = fieldInput()!;
    fireEvent.change(input, { target: { value: 'a' } });
    fireEvent.keyDown(input, { key: 'Enter' });
    fireEvent.change(input, { target: { value: '' } });
    fireEvent.keyDown(input, { key: 'Enter' });
    expect(screen.getByText('Set a field path.')).toBeInTheDocument();

    rerender(
      <QueryEditor
        query={struct}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
        data={{
          state: LoadingState.Error,
          series: [],
          errors: [{ refId: 'A', message: 'x' }],
          timeRange: getDefaultTimeRange(),
        }}
      />
    );
    expect(screen.getByText('Set a field path.')).toBeInTheDocument();
  });

  it('shows the aggregations of the field type', async () => {
    const { rerender } = render(
      <QueryEditor
        query={makeQuery({
          channel: 'pose',
          channelDataType: 'struct',
          structFieldPath: 'meta.site',
          structFieldType: 'string',
        })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();
    expect(screen.getByDisplayValue('Mode')).toBeInTheDocument();

    rerender(
      <QueryEditor
        query={makeQuery({ channel: 'pose', channelDataType: 'struct', structFieldPath: 'meta.span.max' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    expect(screen.queryByDisplayValue('Mode')).not.toBeInTheDocument();
    expect(within(getAggregationSection()).getByRole('combobox')).toBeInTheDocument();
  });

  it('saves the field path and type, and runs once the query has a field', async () => {
    jest.useFakeTimers();
    const onChange = jest.fn();
    const onRunQuery = jest.fn();
    render(
      <StatefulEditor
        initial={makeQuery({ channel: 'pose', channelDataType: 'struct' })}
        onChange={onChange}
        onRunQuery={onRunQuery}
      />
    );
    await settleInitialEffects();

    fireEvent.click(screen.getByRole('radio', { name: 'String' }));
    expect(onChange).toHaveBeenLastCalledWith(expect.objectContaining({ structFieldType: 'string' }));
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });
    expect(onRunQuery).not.toHaveBeenCalled();

    const input = fieldInput()!;
    fireEvent.change(input, { target: { value: '$field' } });
    fireEvent.keyDown(input, { key: 'Enter' });
    expect(onChange).toHaveBeenLastCalledWith(
      expect.objectContaining({ structFieldPath: '$field', structFieldType: 'string' })
    );
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });
});

describe('Array index', () => {
  beforeAll(setupComboboxEnv);

  beforeEach(() => {
    post.mockReset();
    post.mockImplementation(async (url: string) => (url.endsWith('/assets-by-rid') ? { [ASSET_RID]: ASSET } : {}));
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  const indexInput = () => screen.queryByRole('textbox', { name: 'Array index' });

  it.each([
    { channelDataType: 'numeric', shown: false, mode: false },
    { channelDataType: 'struct', shown: false, mode: false },
    { channelDataType: 'double_array', shown: true, mode: false },
    { channelDataType: 'string_array', shown: true, mode: true },
  ])('a $channelDataType channel shows the index: $shown, Mode: $mode', async ({ channelDataType, shown, mode }) => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'joints', channelDataType })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await settleInitialEffects();
    expect(Boolean(indexInput())).toBe(shown);
    expect(Boolean(screen.queryByDisplayValue('Mode'))).toBe(mode);
  });

  it('saves the index and reruns the query', async () => {
    jest.useFakeTimers();
    const onChange = jest.fn();
    const onRunQuery = jest.fn();
    const query = makeQuery({ channel: 'joints', channelDataType: 'double_array' });
    const { rerender } = render(
      <QueryEditor query={query} onChange={onChange} onRunQuery={onRunQuery} datasource={mockDatasource} />
    );
    await settleInitialEffects();

    const input = indexInput()!;
    fireEvent.change(input, { target: { value: '$index' } });
    fireEvent.keyDown(input, { key: 'Enter' });
    expect(onChange).toHaveBeenLastCalledWith(expect.objectContaining({ arrayIndex: '$index' }));

    rerender(
      <QueryEditor
        query={{ ...query, arrayIndex: '$index' }}
        onChange={onChange}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not rerun when an empty index becomes 0, since both read element 0', async () => {
    jest.useFakeTimers();
    const onRunQuery = jest.fn();
    const query = makeQuery({ channel: 'joints', channelDataType: 'double_array' });
    const { rerender } = render(
      <QueryEditor query={query} onChange={jest.fn()} onRunQuery={onRunQuery} datasource={mockDatasource} />
    );
    await settleInitialEffects();

    rerender(
      <QueryEditor
        query={{ ...query, arrayIndex: '0' }}
        onChange={jest.fn()}
        onRunQuery={onRunQuery}
        datasource={mockDatasource}
      />
    );
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      jest.advanceTimersByTime(AGGREGATION_RUN_DELAY_MS);
      await Promise.resolve();
    });
    expect(onRunQuery).not.toHaveBeenCalled();
  });
});

describe('arrayIndexError', () => {
  it.each([
    ['', undefined],
    ['0', undefined],
    ['12', undefined],
    ['$index', undefined],
    ['-1', 'Use a whole number, 0 or more, or a $variable.'],
    ['1.5', 'Use a whole number, 0 or more, or a $variable.'],
    ['a', 'Use a whole number, 0 or more, or a $variable.'],
  ])('%j gives %j', (index, want) => {
    expect(arrayIndexError(index)).toBe(want);
  });
});

describe('isRunnable', () => {
  const query = makeQuery({ channel: '$chan', channelDataType: 'numeric' });
  it.each([
    { name: 'the saved type', type: undefined, path: undefined, want: true },
    {
      name: 'a struct type found for a templated channel, without a path',
      type: 'struct',
      path: undefined,
      want: false,
    },
    { name: 'a struct type found for a templated channel, with a path', type: 'struct', path: 'a.b', want: true },
  ])('follows $name', ({ type, path, want }) => {
    expect(isRunnable({ ...query, structFieldPath: path }, type)).toBe(want);
  });
});

describe('structFieldPathError', () => {
  it.each([
    ['', 'Set a field path.'],
    ['meta.span.max', undefined],
    ['items[0].value', undefined],
    ['0.value', undefined],
    ['meta.$field', undefined],
    ['.meta', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['meta.', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['meta..span', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['items[]', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['items[-1]', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['items]', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['items[0', 'Use keys separated by dots and [n] for array elements, for example items[0].value.'],
    ['[0][1]', undefined],
  ])('%j gives %j', (path, want) => {
    expect(structFieldPathError(path)).toBe(want);
  });
});
