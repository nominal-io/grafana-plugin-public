import React from 'react';
import type { NominalQuery } from '../types';
import { CommitInput } from './CommitInput';
import { InputRow } from './InputRow';
import { SampleButton } from './ChannelSample';
import type { ChannelSampleModel } from './useChannelSample';
import { changeArrayIndexQuery } from './queryBuilder/queryMutations';

export function arrayIndexError(index = ''): string | undefined {
  const trimmed = index.trim();
  if (!trimmed || trimmed.includes('$') || /^\d+$/.test(trimmed)) {
    return undefined;
  }
  return 'Use a whole number, 0 or more, or a $variable.';
}

/** The element of an array channel a query reads. */
export function ArrayIndex({
  query,
  onChange,
  sample,
}: {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  sample: ChannelSampleModel;
}) {
  const error = arrayIndexError(query.arrayIndex);
  return (
    <InputRow
      label="Index"
      error={error}
      controls={<SampleButton sample={sample} show="Show length" hide="Hide length" />}
      tooltip="The element to read, counted from 0, or a $variable. Empty reads element 0. An index past the end of the array returns no data rather than an error. Applied on Enter or when the field loses focus."
    >
      <CommitInput
        value={query.arrayIndex ?? ''}
        onCommit={(arrayIndex) => onChange(changeArrayIndexQuery(query, arrayIndex))}
        placeholder="0"
        aria-label="Array index"
        width={12}
      />
    </InputRow>
  );
}
