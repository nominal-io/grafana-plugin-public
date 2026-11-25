import React from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import type { NominalQuery } from '../types';
import { setupComboboxEnv, silenceVirtualizerWarning } from '../test/comboboxEnv';
import { TagSection } from './TagFilterRows';
import { addTagFilterQuery, changeTagFilterQuery, removeTagFilterQuery } from './queryBuilder/queryMutations';
import type { TagFilterModel } from './queryBuilder/useTagFilters';

const loadKeys = jest.fn(async () => [{ value: 'stage' }, { value: 'zone' }]);
const loadValues = jest.fn(async () => [{ value: 'one' }]);

function Harness({ initial, onQuery }: { initial: NominalQuery; onQuery: (q: NominalQuery) => void }) {
  const [query, setQuery] = React.useState(initial);
  const update = (next: NominalQuery) => {
    setQuery(next);
    onQuery(next);
  };
  const model: TagFilterModel = {
    loadKeys,
    loadValues,
    addRow: () => update(addTagFilterQuery(query)),
    removeRow: (row) => update(removeTagFilterQuery(query, row)),
    changeRow: (row, patch) => update(changeTagFilterQuery(query, row, patch)),
  };
  return <TagSection filters={query.tagFilters ?? []} model={model} />;
}

const base = { refId: 'A' } as NominalQuery;

const choose = async (trigger: HTMLElement, option: string) => {
  const warn = silenceVirtualizerWarning();
  fireEvent.click(trigger);
  await waitFor(() => expect(screen.getByRole('option', { name: option })).toBeInTheDocument());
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
});

describe('TagSection', () => {
  const used = { ...base, tagFilters: [{ key: 'stage', operator: '=' as const, values: ['one', 'two'] }] };

  it.each([
    ['a new query', base],
    ['a row without values', { ...base, tagFilters: [{ key: 'stage', operator: '=' as const, values: [] }] }],
  ])('starts collapsed for %s and expands on click', (_, initial) => {
    render(<Harness initial={initial} onQuery={jest.fn()} />);
    expect(screen.getByRole('button', { name: 'Tags' })).toHaveAttribute('aria-expanded', 'false');
    expect(screen.getByText('Filter by')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Add tag filter' })).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Tags' }));
    expect(screen.getByRole('button', { name: /Filter by/ })).toHaveAttribute('aria-expanded', 'true');
    expect(screen.getByRole('button', { name: 'Add tag filter' })).toBeInTheDocument();
  });

  it('starts expanded for a query that filters, and collapses to a summary', () => {
    render(<Harness initial={used} onQuery={jest.fn()} />);
    expect(screen.getAllByTestId('tag-filter-row')).toHaveLength(1);

    fireEvent.click(screen.getByRole('button', { name: /Filter by/ }));
    expect(screen.queryAllByTestId('tag-filter-row')).toHaveLength(0);
    expect(screen.getByText('stage = one, two')).toBeInTheDocument();
  });
});
