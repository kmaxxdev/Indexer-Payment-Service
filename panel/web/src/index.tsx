/* @refresh reload */
import { render } from 'solid-js/web';
import { Navigate, Route, Router, useParams } from '@solidjs/router';
import './styles.css';
import { ROUTER_BASE } from './base';
import { lang } from './i18n';
import { App, Shell } from './Layout';
import Login from './pages/Login';
import Home from './pages/Home';
import Overview from './pages/Overview';
import ComponentPage from './pages/Component';
import TronNodePage from './pages/TronNode';
import RoutesPage from './pages/Routes';
import TokensPage from './pages/Tokens';
import UsersPage from './pages/Users';
import ProjectsPage from './pages/Projects';
import ProjectPage from './pages/Project';
import NewProjectPage from './pages/NewProject';
import SearchPage from './pages/Search';
import ChainsPage from './pages/Chains';
import ChainPage from './pages/Chain';
import NodesPage from './pages/Nodes';
import SystemPage from './pages/System';
import NotFound from './pages/NotFound';

// Dark only (R-Spec): the `dark:` variants of older pages key off this class.
document.documentElement.classList.add('dark');
document.documentElement.lang = lang();

render(
  () => (
    <Router root={App} base={ROUTER_BASE}>
      <Route path="/login" component={Login} />
      <Route path="/" component={Shell}>
        <Route path="/" component={Home} />
        <Route path="/search" component={SearchPage} />
        <Route path="/projects" component={ProjectsPage} />
        <Route path="/projects/new" component={NewProjectPage} />
        <Route path="/projects/:slug" component={ProjectPage} />
        <Route path="/chains" component={ChainsPage} />
        <Route path="/chains/:id" component={ChainPage} />
        <Route path="/nodes" component={NodesPage} />
        <Route path="/system" component={SystemPage} />
        {/* older pages, still reachable until their replacements land */}
        <Route path="/components" component={Overview} />
        <Route path="/overview" component={() => <Navigate href="/components" />} />
        <Route path="/c/:id" component={ComponentPage} />
        <Route path="/deposits/:chain/:txid" component={() => { const p = useParams(); return <Navigate href={`/search?chain=${encodeURIComponent(p.chain ?? '')}&txid=${encodeURIComponent(p.txid ?? '')}`} />; }} />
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
