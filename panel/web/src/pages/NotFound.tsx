import { A } from '@solidjs/router';
import { t } from '../i18n';
import { Empty } from '../ui';

export default function NotFound() {
  return (
    <Empty>
      404 · <A href="/" class="underline">{t('nav_overview')}</A>
    </Empty>
  );
}
