/* @refresh reload */
import { render } from 'solid-js/web';
import { Route, Router } from '@solidjs/router';
import './styles.css';
import { ROUTER_BASE } from './base';
import { lang } from './i18n';
import { applyTheme } from './theme';
import { App, Shell } from './Layout';
import Login from './pages/Login';
import Overview from './pages/Overview';
import ComponentPage from './pages/Component';
import TronNodePage from './pages/TronNode';
import RoutesPage from './pages/Routes';
import TokensPage from './pages/Tokens';
import UsersPage from './pages/Users';
import ProjectsPage from './pages/Projects';
import ProjectPage from './pages/Project';
import NotFound from './pages/NotFound';

applyTheme();
document.documentElement.lang = lang();

render(
  () => (
    <Router root={App} base={ROUTER_BASE}>
      <Route path="/login" component={Login} />
      <Route path="/" component={Shell}>
        <Route path="/" component={Overview} />
        <Route path="/c/:id" component={ComponentPage} />
        <Route path="/projects" component={ProjectsPage} />
        <Route path="/projects/:slug" component={ProjectPage} />
        <Route path="/node/tron" component={TronNodePage} />
        <Route path="/routes" component={RoutesPage} />
        <Route path="/tokens" component={TokensPage} />
        <Route path="/users" component={UsersPage} />
        <Route path="*404" component={NotFound} />
      </Route>
    </Router>
  ),
  document.getElementById('root')!,
);
