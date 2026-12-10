import { sampleFields } from './ChannelSample';

describe('sampleFields', () => {
  it.each([
    {
      name: 'a flat struct',
      value: { count: 21, site: 'D2' },
      want: [
        ['count', 21, 'number'],
        ['site', 'D2', 'string'],
      ],
    },
    {
      name: 'nested keys join with dots',
      value: { meta: { extra: { span: { max: 73 } }, ok: true } },
      want: [
        ['meta.extra.span.max', 73, 'number'],
        ['meta.ok', true, 'boolean'],
      ],
    },
    {
      name: 'array elements take [n]',
      value: { values: [19, 19.1], items: [{ id: '007' }] },
      want: [
        ['values[0]', 19, 'number'],
        ['values[1]', 19.1, 'number'],
        ['items[0].id', '007', 'string'],
      ],
    },
    { name: 'null is a string', value: { gap: null }, want: [['gap', null, 'string']] },
    { name: 'empty objects and arrays have no fields', value: { a: {}, b: [] }, want: [] },
  ])('$name', ({ value, want }) => {
    expect(sampleFields(value).map((f) => [f.path, f.value, f.type])).toEqual(want);
  });
});
