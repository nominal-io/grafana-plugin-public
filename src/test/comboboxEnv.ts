class IntersectionObserverMock {
  disconnect() {}
  observe() {}
  unobserve() {}
}

/** Gives JSDOM the layout and observer support Grafana's Combobox virtualizer needs. Call in beforeAll. */
export function setupComboboxEnv() {
  Object.defineProperty(globalThis, 'IntersectionObserver', {
    configurable: true,
    value: IntersectionObserverMock,
  });
  Object.defineProperties(HTMLElement.prototype, {
    offsetHeight: { configurable: true, get: () => 234 },
    offsetWidth: { configurable: true, get: () => 384 },
  });
}

/** JSDOM cannot provide item offsets to the virtualizer while a menu opens, so it warns. */
export const silenceVirtualizerWarning = () => jest.spyOn(console, 'warn').mockImplementation(() => undefined);
