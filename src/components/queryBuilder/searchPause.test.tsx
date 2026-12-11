import React from 'react';
// eslint-disable-next-line @typescript-eslint/no-deprecated
import { act, fireEvent, render, screen } from '@testing-library/react';
import { Combobox } from '@grafana/ui';
import { useSearchPause } from './searchPause';
import { setupComboboxEnv, silenceVirtualizerWarning } from '../../test/comboboxEnv';

const search = jest.fn(async (searchText: string) => [{ value: searchText || 'any' }]);
const text = 'vehicle-al';

function Picker() {
  const { options, wrapper } = useSearchPause(search);
  return (
    <div {...wrapper}>
      <Combobox data-testid="picker" value={null} options={options} onChange={() => undefined} />
    </div>
  );
}

const advance = async (ms: number) => {
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  await act(async () => {
    await jest.advanceTimersByTimeAsync(ms);
  });
};
const searched = () => search.mock.calls.map(([searchText]) => searchText);

describe('useSearchPause in a Combobox', () => {
  beforeAll(setupComboboxEnv);
  beforeEach(() => {
    jest.useFakeTimers();
    search.mockClear();
  });
  afterEach(() => jest.useRealTimers());

  it.each([
    [220, [text]],
    [350, Array.from(text, (_, i) => text.slice(0, i + 1))],
  ])('typing 10 characters %i ms apart searches for %j, 300 ms after the last key', async (msPerKey, typed) => {
    const warning = silenceVirtualizerWarning();
    render(<Picker />);
    const input = screen.getByTestId('picker');
    fireEvent.click(input);
    await advance(500);
    expect(searched()).toEqual(['']);

    for (let i = 1; i <= text.length; i++) {
      fireEvent.input(input, { target: { value: text.slice(0, i) } });
      await advance(i < text.length ? msPerKey : 299);
      // A search a newer key replaced leaves the last results in the menu.
      expect(screen.queryByText(/No options found/)).not.toBeInTheDocument();
    }
    expect(searched()).not.toContain(text);
    await advance(1);

    expect(searched()).toEqual(['', ...typed]);
    expect(await screen.findByRole('option', { name: text })).toBeInTheDocument();
    warning.mockRestore();
  });
});
