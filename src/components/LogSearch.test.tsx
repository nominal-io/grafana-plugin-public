import React from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import type { NominalQuery } from '../types';
import { LogSearch } from './LogSearch';

const base = { refId: 'A' } as NominalQuery;

describe('LogSearch', () => {
  it('commits the text on Enter and on blur, not per keystroke', () => {
    const onChange = jest.fn();
    render(<LogSearch query={base} onChange={onChange} />);
    const input = screen.getByRole('textbox', { name: 'Log message search' });
    fireEvent.change(input, { target: { value: 'timeout' } });
    expect(onChange).not.toHaveBeenCalled();
    fireEvent.keyDown(input, { key: 'Enter' });
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', logSearch: 'timeout' });
    fireEvent.change(input, { target: { value: 'timeout!' } });
    fireEvent.blur(input);
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', logSearch: 'timeout!' });
  });

  it('switches the mode and removes the search when it is cleared', () => {
    const onChange = jest.fn();
    render(<LogSearch query={{ ...base, logSearch: 'a.*' }} onChange={onChange} />);
    fireEvent.click(screen.getByLabelText('Regex'));
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', logSearch: 'a.*', logSearchMode: 'regex' });
    const input = screen.getByRole('textbox', { name: 'Log message search' });
    fireEvent.change(input, { target: { value: '' } });
    fireEvent.blur(input);
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A' });
  });
});
