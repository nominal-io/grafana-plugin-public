// Hoisted: localeCompare with an options object builds a fresh collator per call,
// which dominates the sort at the 1000-channel page size.
const collator = new Intl.Collator(undefined, { sensitivity: 'base', numeric: true });
export const naturalCompare = collator.compare;
