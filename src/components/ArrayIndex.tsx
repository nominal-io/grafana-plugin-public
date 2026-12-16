import React from 'react';
import { RadioButtonGroup } from '@grafana/ui';
import { MAX_ARRAY_ELEMENTS, type NominalQuery } from '../types';
import { CommitInput } from './CommitInput';
import { InputRow } from './InputRow';
import { SampleButton } from './ChannelSample';
import type { ChannelSampleModel } from './useChannelSample';
import { changeArrayAllElementsQuery, changeArrayIndexQuery } from './queryBuilder/queryMutations';

export function arrayIndexError(index = ''): string | undefined {
  const trimmed = index.trim();
  if (!trimmed || trimmed.includes('$') || /^\d+$/.test(trimmed)) {
    return undefined;
  }
  return 'Use a whole number, 0 or more, or a $variable.';
}

const ELEMENT_OPTIONS = [
  { label: 'Index', value: false },
  { label: 'All', value: true },
];

/** The element of an array channel a query reads, or all of them. */
export function ArrayIndex({
  query,
  onChange,
  sample,
}: {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  sample: ChannelSampleModel;
}) {
  const all = Boolean(query.arrayAllElements);
  const error = all ? undefined : arrayIndexError(query.arrayIndex);
  return (
    <InputRow
      label="Elements"
      error={error}
      controls={
        <>
          {!all && (
            <CommitInput
              value={query.arrayIndex ?? ''}
              onCommit={(arrayIndex) => onChange(changeArrayIndexQuery(query, arrayIndex))}
              placeholder="0"
              aria-label="Array index"
              width={12}
            />
          )}
          <SampleButton sample={sample} show="Show length" hide="Hide length" />
        </>
      }
      tooltip={`Index reads one element, counted from 0, or a $variable. Empty reads element 0, and an index past the end of the array returns no data rather than an error. The index is applied on Enter or when the field loses focus. All reads every element as its own series from the last array in each time bucket, for arrays of up to ${MAX_ARRAY_ELEMENTS} elements.`}
    >
      <RadioButtonGroup
        aria-label="Array elements"
        options={ELEMENT_OPTIONS}
        value={all}
        onChange={(value) => onChange(changeArrayAllElementsQuery(query, value))}
      />
    </InputRow>
  );
}
