// Same grammar the backend parses RIDs with.
const RID_PATTERN = /^ri\.[a-z][a-z0-9-]*\.(?:[a-z0-9][a-z0-9-]*)?\.([a-z][a-z0-9-]*)\.[\w.-]+$/;

/** The type segment of `ri.<service>.<instance>.<type>.<locator>`, or undefined for other text. */
export function ridType(value: string): string | undefined {
  return RID_PATTERN.exec(value.trim())?.[1];
}

/**
 * Counts the RIDs in an interpolated field by their `ri.<service>.<instance>.<type>.` head (also after
 * regex escaping), so a multi-value variable is counted in any Grafana format. Matching the whole head
 * keeps an instance name ending in "ri" from counting as a second RID.
 */
export const ridValueCount = (value: string): number =>
  value.match(/ri\\?\.[a-z][a-z0-9-]*\\?\.(?:[a-z0-9][a-z0-9-]*)?\\?\.[a-z][a-z0-9-]*\\?\./g)?.length ?? 0;

/**
 * Splits a multi-value field, interpolated in the default `{a,b}` or the regex `(a|b)` format, into its RIDs.
 * Returns undefined unless every value is a RID of the given type.
 */
export function multiValueRids(value: string, type: string): string[] | undefined {
  const values = /^\{.*\}$/.test(value)
    ? value.slice(1, -1).split(',')
    : /^\(.*\)$/.test(value)
    ? value.slice(1, -1).replaceAll('\\.', '.').split('|')
    : [];
  return values.length && values.every((v) => ridType(v) === type) ? values : undefined;
}
