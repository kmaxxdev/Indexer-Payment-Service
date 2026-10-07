import { api } from './api';
import { t } from './i18n';
import { confirmAction, toast, toastErr } from './ui';

type C = { id: string; label: string };

export const isTronNode = (c: C) => c.id === 'tron-node';

/** start / stop / restart with the confirmations the UI promises. Returns true when the call succeeded. */
export async function runAction(c: C, action: 'start' | 'stop' | 'restart'): Promise<boolean> {
  if (action === 'stop') {
    const ok = await confirmAction({ title: t('cf_stop_title', { name: c.label }), body: t('cf_stop_body'), confirmLabel: t('stop') });
    if (!ok) return false;
  }
  if (action === 'restart' && isTronNode(c)) {
    const ok = await confirmAction({ title: t('cf_restart_node_title'), body: t('cf_restart_node_body'), confirmLabel: t('restart') });
    if (!ok) return false;
  }
  try {
    await api.action(c.id, action);
    toast(`${c.label}: ${t(action)} · ${t('done')}`);
    return true;
  } catch (e) {
    toastErr(e);
    return false;
  }
}

export async function runSetEnabled(c: C, enabled: boolean): Promise<boolean> {
  if (!enabled) {
    const ok = await confirmAction({ title: t('cf_disable_title', { name: c.label }), body: t('cf_disable_body'), confirmLabel: t('disable') });
    if (!ok) return false;
  }
  try {
    await api.setEnabled(c.id, enabled);
    toast(`${c.label}: ${enabled ? t('enabled') : t('disabled')}`);
    return true;
  } catch (e) {
    toastErr(e);
    return false;
  }
}

/** Asked before any "Save & restart": only the TRON node restart is disruptive enough to confirm. */
export async function confirmSaveRestart(c: C): Promise<boolean> {
  if (!isTronNode(c)) return true;
  return confirmAction({ title: t('cf_restart_node_title'), body: t('cf_restart_node_body'), confirmLabel: t('save_restart') });
}
