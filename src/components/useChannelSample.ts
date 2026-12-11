import { useCallback, useEffect, useRef, useState } from 'react';
import type { Subscription } from 'rxjs';
import type { TimeRange } from '@grafana/data';
import type { TagFilter } from '../types';
import { fetchChannelSample, tagSearchRange, type ChannelSample, type TagSource } from '../utils/api';

export type SampleState =
  | { status: 'loading' }
  | { status: 'done'; sample: ChannelSample }
  | { status: 'error'; message: string };

export interface ChannelSampleModel {
  /** Undefined while no sample is shown. */
  state?: SampleState;
  /** False while the source or channel holds a variable that did not resolve. */
  canLoad: boolean;
  load: () => void;
  close: () => void;
}

const sampleErrorMessage = (error: unknown): string => {
  const data = (error as { data?: { error?: unknown } } | undefined)?.data;
  return typeof data?.error === 'string' ? data.error : 'Unable to load a sample.';
};

/** Loads the latest value of a struct or array channel when asked, never on render. A shown sample closes when the
 *  source, channel or filters change, and stays when only the time range moves. */
export function useChannelSample({
  datasourceUrl,
  source,
  channel,
  channelDataType = '',
  tagFilters,
  range,
}: {
  datasourceUrl: string;
  source?: TagSource;
  channel: string;
  channelDataType?: string;
  tagFilters: TagFilter[];
  range?: TimeRange;
}): ChannelSampleModel {
  const key = JSON.stringify([datasourceUrl, source, channel, channelDataType, tagFilters]);
  const [shown, setShown] = useState<{ key: string; state: SampleState }>();
  const request = useRef<Subscription>(undefined);

  const cancel = useCallback(() => {
    request.current?.unsubscribe();
    request.current = undefined;
  }, []);
  // A change of source, channel or filters closes the sample and cancels a load in flight, so going back to an
  // earlier channel does not bring back its sample or a load that will never finish.
  useEffect(
    () => () => {
      cancel();
      setShown(undefined);
    },
    [cancel, key]
  );

  const load = () => {
    if (!source) {
      return;
    }
    cancel();
    const show = (state: SampleState) => setShown({ key, state });
    show({ status: 'loading' });
    request.current = fetchChannelSample(datasourceUrl, {
      source,
      channel,
      channelDataType,
      tagFilters,
      ...tagSearchRange(range),
    }).subscribe({
      next: ({ data }) => show({ status: 'done', sample: data }),
      error: (error) => show({ status: 'error', message: sampleErrorMessage(error) }),
    });
  };

  const close = () => {
    cancel();
    setShown(undefined);
  };

  return { state: shown?.key === key ? shown.state : undefined, canLoad: Boolean(source), load, close };
}
