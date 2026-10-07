import { createSignal } from 'solid-js';

export type Theme = 'dark' | 'light';
const LS_KEY = 'hub.theme';

function initial(): Theme {
  try {
    const v = localStorage.getItem(LS_KEY);
    if (v === 'light' || v === 'dark') return v;
  } catch {
    /* storage blocked */
  }
  return 'dark';
}

const [theme, setThemeSignal] = createSignal<Theme>(initial());
export { theme };

export function applyTheme() {
  document.documentElement.classList.toggle('dark', theme() === 'dark');
}

export function setTheme(v: Theme) {
  setThemeSignal(v);
  try {
    localStorage.setItem(LS_KEY, v);
  } catch {
    /* storage blocked */
  }
  applyTheme();
}
