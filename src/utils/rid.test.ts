import { ridType, ridValueCount } from './rid';

describe('ridType', () => {
  it.each([
    ['ri.scout.main.asset.a1', 'asset'],
    ['ri.catalog..dataset.x-1.y', 'dataset'],
    ['  ri.scout.main.asset.a1  ', 'asset'],
    ['ri.Scout.main.asset.a1', undefined],
    ['ri.scout.main.data_set.a1', undefined],
    ['ri.scout.main.asset.', undefined],
    ['ri.scout.main.asset.a 1', undefined],
    ['$asset', undefined],
  ])('ridType(%j) is %s', (value, want) => {
    expect(ridType(value)).toBe(want);
  });
});

describe('ridValueCount', () => {
  const a = 'ri.catalog.main.dataset.1';
  const b = 'ri.catalog.main.dataset.2';
  it.each([
    [a, 1],
    ['ri.scout.cerebri.asset.1', 1],
    [`{${a},${b}}`, 2],
    [`${a}&${b}`, 2],
    [`(ri\\.catalog\\.main\\.dataset\\.1|ri\\.catalog\\.main\\.dataset\\.2)`, 2],
    [`%7B${a}%2C${b}%7D`, 2],
    ['flight_log.csv', 0],
  ])('ridValueCount(%j) is %d', (value, want) => {
    expect(ridValueCount(value)).toBe(want);
  });
});
