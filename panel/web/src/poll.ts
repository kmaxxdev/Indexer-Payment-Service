import { type Accessor, createEffect, createSignal, on, onCleanup } from 'solid-js';
import { ApiError } from './api';
import { errMsg } from './ui';

export type Poll<T> = {
  data: Accessor<T | undefined>;
  error: Accessor<string | null>;
  /** HTTP status of the last failure (0 = network) */
  errorStatus: Accessor<number | null>;
  loading: Accessor<boolean>;
  /** true while the tab is hidden (polling paused) */
  paused: Accessor<boolean>;
  refresh: () => Promise<void>;
  mutate: (v: T) => void;
};

/**
 * Fetch now and then every `interval()` ms (false/0 = no polling). Pauses while the tab is hidden and
 * refreshes when it becomes visible again. Out-of-order answers are dropped.
 */
export function createPoll<T>(fetcher: () => Promise<T>, interval: Accessor<number | false> = () => false): Poll<T> {
  const [data, setData] = createSignal<T>();
  const [error, setError] = createSignal<string | null>(null);
  const [errorStatus, setErrorStatus] = createSignal<number | null>(null);
  const [loading, setLoading] = createSignal(false);
  const [paused, setPaused] = createSignal(typeof document !== 'undefined' && document.hidden);
  let seq = 0;
  let timer: ReturnType<typeof setInterval> | undefined;
  let alive = true;

  const refresh = async () => {
    const my = ++seq;
    setLoading(true);
    try {
      const v = await fetcher();
      if (alive && my === seq) {
        setData(() => v);
        setError(null);
        setErrorStatus(null);
      }
    } catch (e) {
      if (alive && my === seq) {
        setError(errMsg(e));
        setErrorStatus(e instanceof ApiError ? e.status : null);
      }
    } finally {
      if (alive && my === seq) setLoading(false);
    }
  };

  const stop = () => {
    if (timer) clearInterval(timer);
    timer = undefined;
  };
  const start = () => {
    stop();
    const ms = interval();
    if (ms && !document.hidden) timer = setInterval(() => void refresh(), ms);
  };

  const onVis = () => {
    setPaused(document.hidden);
    if (document.hidden) stop();
    else if (interval()) {
      void refresh();
      start();
    }
  };
  document.addEventListener('visibilitychange', onVis);

  createEffect(on(interval, () => start()));
  void refresh();

  onCleanup(() => {
    alive = false;
    stop();
    document.removeEventListener('visibilitychange', onVis);
  });

  return { data, error, errorStatus, loading, paused, refresh, mutate: (v) => setData(() => v) };
}
