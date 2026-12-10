import { formatRegexValue } from './templateValues';

describe('formatRegexValue', () => {
  it.each([['a one-element array as one escaped literal', ['a.b'], 'a\\.b']])('formats %s', (_, value, want) => {
    expect(formatRegexValue(value)).toBe(want);
  });
});
