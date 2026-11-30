import React from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import type { NominalQuery } from '../types';
import { setupComboboxEnv, silenceVirtualizerWarning } from '../test/comboboxEnv';
import { TagSection } from './TagFilterRows';
import {
  addTagFilterQuery,
  changeSplitByQuery,
  changeTagFilterQuery,
  removeTagFilterQuery,
} from './queryBuilder/queryMutations';
import type { TagFilterModel } from './queryBuilder/useTagFilters';

const loadKeys = jest.fn(async () => [{ value: 'stage' }, { value: 'zone' }]);
const loadValues = jest.fn(async () => [{ value: 'one' }]);
const countSplitValues = jest.fn(async (_key: string) => 3);

function Harness({
  initial,
  onQuery,
  isLog = false,
  seriesPerGroup = 1,
}: {
  initial: NominalQuery;
  onQuery: (q: NominalQuery) => void;
  isLog?: boolean;
  seriesPerGroup?: number;
}) {
  const [query, setQuery] = React.useState(initial);
  const update = (next: NominalQuery) => {
    setQuery(next);
    onQuery(next);
  };
  const model: TagFilterModel = {
    isLog,
    seriesPerGroup,
    loadKeys,
    loadValues,
    loadSplitKeys: loadKeys,
    countSplitValues,
    changeSplitBy: (keys) => update(changeSplitByQuery(query, keys)),
    addRow: () => update(addTagFilterQuery(query)),
    removeRow: (row) => update(removeTagFilterQuery(query, row)),
    changeRow: (row, patch) => update(changeTagFilterQuery(query, row, patch)),
  };
  return <TagSection filters={query.tagFilters ?? []} splitKeys={query.splitByTags ?? []} model={model} />;
}

const base = { refId: 'A' } as NominalQuery;

const choose = async (trigger: HTMLElement, option: string, alsoOffered?: string) => {
  const warn = silenceVirtualizerWarning();
  fireEvent.click(trigger);
  await waitFor(() => expect(screen.getByRole('option', { name: option })).toBeInTheDocument());
  if (alsoOffered) {
    expect(screen.getByRole('option', { name: alsoOffered })).toBeInTheDocument();
  }
  fireEvent.click(screen.getByRole('option', { name: option }));
  warn.mockRestore();
};

describe('TagFilterRows', () => {
  beforeAll(setupComboboxEnv);

  it('adds a row with values disabled until a key is set, and removes it', () => {
    const onQuery = jest.fn();
    render(<Harness initial={base} onQuery={onQuery} />);
    fireEvent.click(screen.getByRole('button', { name: 'Tags' }));
    fireEvent.click(screen.getByRole('button', { name: 'Add tag filter' }));
    expect(onQuery).toHaveBeenLastCalledWith({ refId: 'A', tagFilters: [{ key: '', operator: '=', values: [] }] });
    expect(screen.getAllByTestId('tag-filter-row')).toHaveLength(1);
    expect(screen.getByPlaceholderText('Tag values')).toBeDisabled();

    fireEvent.click(screen.getByRole('button', { name: 'Remove tag filter' }));
    expect(screen.queryAllByTestId('tag-filter-row')).toHaveLength(0);
  });

  it('clears the values when the key changes', async () => {
    const onQuery = jest.fn();
    const initial = { ...base, tagFilters: [{ key: 'stage', operator: '=' as const, values: ['one'] }] };
    render(<Harness initial={initial} onQuery={onQuery} />);
    await choose(screen.getByRole('combobox', { name: 'Tag key' }), 'zone');
    expect(onQuery).toHaveBeenLastCalledWith({
      refId: 'A',
      tagFilters: [{ key: 'zone', operator: '=', values: [] }],
    });
  });

  it('adds a split key from the picker', async () => {
    const onQuery = jest.fn();
    render(<Harness initial={base} onQuery={onQuery} />);
    fireEvent.click(screen.getByRole('button', { name: 'Tags' }));
    await choose(screen.getByPlaceholderText('Tag keys'), 'zone');
    expect(onQuery).toHaveBeenLastCalledWith({ refId: 'A', splitByTags: ['zone'] });
  });

  it('offers regex operators on a log channel and turns the values into one pattern', async () => {
    const onQuery = jest.fn();
    const initial = { ...base, tagFilters: [{ key: 'site', operator: '=' as const, values: ['a', 'b'] }] };
    render(<Harness initial={initial} onQuery={onQuery} isLog />);
    expect(screen.getByRole('button', { name: 'Add arg filter' })).toBeInTheDocument();
    expect(screen.getByRole('combobox', { name: 'Arg key' })).toBeInTheDocument();
    await choose(screen.getByRole('combobox', { name: 'Arg operator' }), '=~', '!~');
    expect(onQuery).toHaveBeenLastCalledWith({
      refId: 'A',
      tagFilters: [{ key: 'site', operator: '=~', values: ['a'] }],
    });

    const pattern = screen.getByRole('textbox', { name: 'Arg value pattern' });
    fireEvent.change(pattern, { target: { value: 'a.*' } });
    expect(onQuery).toHaveBeenCalledTimes(1);
    fireEvent.keyDown(pattern, { key: 'Enter' });
    expect(onQuery).toHaveBeenLastCalledWith({
      refId: 'A',
      tagFilters: [{ key: 'site', operator: '=~', values: ['a.*'] }],
    });
  });

  it('offers only equality operators off a log channel', async () => {
    render(
      <Harness initial={{ ...base, tagFilters: [{ key: 'k', operator: '=', values: [] }] }} onQuery={jest.fn()} />
    );
    fireEvent.click(screen.getByRole('button', { name: 'Tags' }));
    const warn = silenceVirtualizerWarning();
    fireEvent.click(screen.getByRole('combobox', { name: 'Tag operator' }));
    await waitFor(() => expect(screen.getByRole('option', { name: '!=' })).toBeInTheDocument());
    warn.mockRestore();
    expect(screen.queryByRole('option', { name: '=~' })).not.toBeInTheDocument();
  });
});

describe('TagSection', () => {
  const used = { ...base, tagFilters: [{ key: 'stage', operator: '=' as const, values: ['one', 'two'] }] };

  it.each([
    ['a new query', base],
    ['a row without values', { ...base, tagFilters: [{ key: 'stage', operator: '=' as const, values: [] }] }],
  ])('starts collapsed for %s and expands on click', (_, initial) => {
    render(<Harness initial={initial} onQuery={jest.fn()} />);
    expect(screen.getByRole('button', { name: 'Tags' })).toHaveAttribute('aria-expanded', 'false');
    expect(screen.getByText('Filter by · Split by')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Add tag filter' })).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Tags' }));
    expect(screen.getByRole('button', { name: /Filter by/ })).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByRole('button', { name: 'Add tag filter' })).toBeInTheDocument();
  });

  it('starts expanded for a query that only splits, and lists the split keys collapsed', () => {
    render(<Harness initial={{ ...base, splitByTags: ['site'] }} onQuery={jest.fn()} />);
    expect(screen.getByText('Split by')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /Filter by/ }));
    expect(screen.getByText('split by site')).toBeInTheDocument();
  });

  it('starts expanded for a query that filters, and collapses to a summary', () => {
    render(<Harness initial={used} onQuery={jest.fn()} />);
    expect(screen.getAllByTestId('tag-filter-row')).toHaveLength(1);

    fireEvent.click(screen.getByRole('button', { name: /Filter by/ }));
    expect(screen.queryAllByTestId('tag-filter-row')).toHaveLength(0);
    expect(screen.getByText('stage = one, two')).toBeInTheDocument();
  });

  it.each([
    [1, 501, 'serial has more than 500 values. The split shows the first 500; add a filter to narrow it.'],
    [1, 500, undefined],
    [
      3,
      167,
      'serial has more than 166 values. With 3 aggregations the split shows the first 166; add a filter to narrow it.',
    ],
    [3, 166, undefined],
  ])('with %i series per group and %i values for the split key, the warning is %s', async (per, count, warning) => {
    countSplitValues.mockImplementation(async (key) => (key === 'serial' ? count : 3));
    render(<Harness initial={{ ...base, splitByTags: ['serial', 'zone'] }} onQuery={jest.fn()} seriesPerGroup={per} />);
    await waitFor(() => expect(countSplitValues).toHaveBeenCalledWith('serial'));
    if (warning) {
      expect(await screen.findByText(warning)).toBeInTheDocument();
    } else {
      await waitFor(() => expect(countSplitValues).toHaveBeenCalledWith('zone'));
      expect(screen.queryByText(/has more than/)).not.toBeInTheDocument();
    }
    expect(screen.queryByText(/zone has more than/)).not.toBeInTheDocument();
  });
});
