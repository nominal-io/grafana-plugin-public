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
