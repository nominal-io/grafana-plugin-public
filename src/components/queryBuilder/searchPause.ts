import { useCallback, useMemo, useRef } from 'react';

/** How long after the last keystroke a picker searches. */
export const searchPauseMs = 300;

const wrapperStyle = { display: 'contents' };

/**
 * Makes a picker search typed text only once typing pauses. Spread `wrapper` on an element around the picker so it
 * sees each keystroke; Combobox calls the loader 200 ms after a keystroke, and the loader waits out the rest of the
 * pause. A search that a newer keystroke replaces sends no request and never settles, so the menu keeps the last
 * results until the next search answers. Opening the menu, with no text, loads at once.
 */
export function useSearchPause<T>(load: (searchText: string) => Promise<T[]>) {
  const lastKeyAt = useRef(0);
  const onInput = useCallback(() => {
    lastKeyAt.current = Date.now();
  }, []);
  const options = useMemo(
    () =>
      async (searchText: string): Promise<T[]> => {
        const keyAt = lastKeyAt.current;
        const wait = keyAt + searchPauseMs - Date.now();
        if (searchText && wait > 0) {
          await new Promise((resolve) => setTimeout(resolve, wait));
          if (lastKeyAt.current !== keyAt) {
            return new Promise<T[]>(() => undefined);
          }
        }
        return load(searchText);
      },
    [load]
  );
  return { options, wrapper: { onInput, style: wrapperStyle } };
}
