import { useCallback, useEffect, useRef, useState } from 'react';
import { onBrokerSwitch } from './api.js';
import { useCluster } from './useCluster.js';
import Events from './components/Events.jsx';
import Groups from './components/Groups.jsx';
import Messages from './components/Messages.jsx';
import Overview from './components/Overview.jsx';
import Topics from './components/Topics.jsx';

const VIEWS = [
  ['overview', 'Overview'],
  ['topics', 'Topics'],
  ['messages', 'Messages'],
  ['groups', 'Consumer groups'],
  ['events', 'Events'],
];

/** "#view" or "#view/argument", e.g. "#messages/orders" opens the browser on that topic. */
function useHashView() {
  const read = () => {
    const [view, ...rest] = location.hash.slice(1).split('/');
    const arg = rest.length ? decodeURIComponent(rest.join('/')) : null;
    return VIEWS.some(([id]) => id === view) ? { view, arg } : { view: 'overview', arg: null };
  };
  const [route, setRoute] = useState(read);
  useEffect(() => {
    const onHash = () => setRoute(read());
    window.addEventListener('hashchange', onHash);
    return () => window.removeEventListener('hashchange', onHash);
  }, []);
  const go = (view, arg = null) => {
    history.replaceState(null, '', `#${view}${arg ? `/${encodeURIComponent(arg)}` : ''}`);
    setRoute({ view, arg });
  };
  return [route, go];
}

function useTheme() {
  const [theme, setTheme] = useState(() => localStorage.getItem('blackbox-theme'));
  useEffect(() => {
    if (theme) document.documentElement.dataset.theme = theme;
  }, [theme]);
  const toggle = () => {
    const dark = theme ? theme === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
    const next = dark ? 'light' : 'dark';
    localStorage.setItem('blackbox-theme', next);
    setTheme(next);
  };
  return toggle;
}

function useToast() {
  const [message, setMessage] = useState(null);
  const timer = useRef();
  const show = useCallback(text => {
    setMessage(text);
    clearTimeout(timer.current);
    timer.current = setTimeout(() => setMessage(null), 3500);
  }, []);
  return [message, show];
}

export default function App() {
  const data = useCluster();
  const [{ view, arg }, go] = useHashView();
  const toggleTheme = useTheme();
  const [toast, showToast] = useToast();

  useEffect(() => {
    onBrokerSwitch(base => showToast(`Switched to ${base.replace(/^https?:\/\//, '')}: the previous broker is not answering`));
  }, [showToast]);

  const { cluster, connected, error, paused } = data;
  const connClass = paused ? 'paused' : connected ? 'ok' : 'bad';
  const connText = paused
    ? 'Paused'
    : connected ? `Live via ${cluster?.servedBy}` : `Disconnected${error ? ` (${error})` : ''}`;

  return (
    <>
      <header className="topbar">
        <div className="brand">
          <img src="./favicon.svg" alt="" width="22" height="22" />
          <span className="brand-name">BLACKBOX</span>
          <span className="cluster-name">{cluster?.clusterName || '—'}</span>
        </div>
        <nav className="tabs" role="tablist">
          {VIEWS.map(([id, label]) => (
            <button key={id} role="tab" aria-selected={view === id} className={`tab ${view === id ? 'active' : ''}`}
              onClick={() => go(id)}>
              {label}
            </button>
          ))}
        </nav>
        <div className="topbar-right">
          <span className={`conn ${connClass}`}><span className="dot" />{connText}</span>
          <button className="icon-btn" aria-pressed={paused} onClick={() => data.setPaused(p => !p)}>
            {paused ? 'Resume' : 'Pause'}
          </button>
          <button className="icon-btn" onClick={toggleTheme} title="Toggle light / dark">Theme</button>
        </div>
      </header>

      <main>
        {!cluster ? (
          <div className="empty">
            {error ? `Cannot reach the broker: ${error}. Retrying every 2 seconds…` : 'Connecting to the cluster…'}
          </div>
        ) : (
          <>
            {view === 'overview' && <Overview data={data} />}
            {view === 'topics' && (
              <Topics data={data} toast={showToast}
                onBrowse={topic => go('messages', topic)} />
            )}
            {view === 'messages' && <Messages data={data} browseTopic={arg} />}
            {view === 'groups' && <Groups data={data} />}
            {view === 'events' && <Events data={data} />}
          </>
        )}
      </main>

      {toast && <div className="toast" role="status">{toast}</div>}
    </>
  );
}
