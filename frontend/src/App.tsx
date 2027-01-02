import { useEffect, useMemo, useState } from 'react';
import { apiRequest } from './api';
import { ErrorNotice } from './components';
import { nextTheme, saveTheme, storedTheme, type Theme } from './theme';
import type { Dashboard, OutboxEvent, Session } from './types';
import { ComposerView } from './views/ComposerView';
import { DashboardView } from './views/DashboardView';
import { DeadLetterView } from './views/DeadLetterView';
import { InspectorView } from './views/InspectorView';
import { ObservabilityView } from './views/ObservabilityView';
import { ScenarioView } from './views/ScenarioView';
import packageJson from '../package.json';

type Section =
  | 'home'
  | 'dashboard'
  | 'composer'
  | 'inspector'
  | 'scenarios'
  | 'dlq'
  | 'observability';

type RightPanel = 'docs' | 'code' | 'vars' | 'comments';

const NAV: Array<{ id: Section; label: string; short: string; icon: string }> = [
  { id: 'home', label: 'Home', short: 'Home', icon: '⌂' },
  { id: 'dashboard', label: 'Dashboard', short: 'Dash', icon: '◈' },
  { id: 'composer', label: 'Event Composer', short: 'Compose', icon: '✎' },
  { id: 'inspector', label: 'Event Inspector', short: 'Inspector', icon: '⌕' },
  { id: 'scenarios', label: 'Scenario Runner', short: 'Scenarios', icon: '⚡' },
  { id: 'dlq', label: 'Dead Letter Queue', short: 'DLQ', icon: '⚑' },
  { id: 'observability', label: 'Observability', short: 'Observe', icon: '◎' },
];

const RIGHT_RAIL: Array<{ id: RightPanel; label: string; icon: string }> = [
  { id: 'docs', label: 'Documentation', icon: '▤' },
  { id: 'code', label: 'Code snippets', icon: '</>' },
  { id: 'vars', label: 'Variables', icon: '{}' },
  { id: 'comments', label: 'Comments', icon: '❞' },
];

const SESSION_TOKEN_KEY = 'lyapunov.api.token';
const SESSION_URL_KEY = 'lyapunov.api.baseUrl';
const REPO = 'https://github.com/bagichethan-decode/LYAPUNOV/blob/main';

export function App() {
  const [section, setSection] = useState<Section>('home');
  const [baseUrl, setBaseUrl] = useState(
    () => sessionStorage.getItem(SESSION_URL_KEY) || window.location.origin
  );
  const [tokenDraft, setTokenDraft] = useState(
    () => sessionStorage.getItem(SESSION_TOKEN_KEY)
      || import.meta.env.VITE_LYAPUNOV_API_TOKEN
      || ''
  );
  const [token, setToken] = useState(
    () => sessionStorage.getItem(SESSION_TOKEN_KEY)
      || import.meta.env.VITE_LYAPUNOV_API_TOKEN
      || ''
  );
  const [connection, setConnection] = useState<'unknown' | 'ok' | 'error'>('unknown');
  const [authError, setAuthError] = useState<string | null>(null);
  const [inspectEventId, setInspectEventId] = useState<string | null>(null);
  const [theme, setTheme] = useState<Theme>(() => storedTheme(localStorage));
  const [drawerOpen, setDrawerOpen] = useState(true);
  const [consoleOpen, setConsoleOpen] = useState(false);
  const [rightPanel, setRightPanel] = useState<RightPanel | null>(null);
  const [drawerQuery, setDrawerQuery] = useState('');
  const [recentEvents, setRecentEvents] = useState<OutboxEvent[]>([]);

  const session: Session = { baseUrl, token };

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    saveTheme(localStorage, theme);
  }, [theme]);

  useEffect(() => {
    if (!token) {
      setRecentEvents([]);
      return;
    }
    let cancelled = false;
    apiRequest<Dashboard>({
      baseUrl,
      token,
      path: '/api/v1/workbench/dashboard',
    })
      .then((result) => {
        if (!cancelled) {
          setRecentEvents(result.data.recentEvents ?? []);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setRecentEvents([]);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [baseUrl, token]);

  const filteredRecent = useMemo(() => {
    const needle = drawerQuery.trim().toLowerCase();
    if (!needle) {
      return recentEvents;
    }
    return recentEvents.filter((event) =>
      [event.id, event.aggregateId, event.aggregateType, event.eventType]
        .join(' ')
        .toLowerCase()
        .includes(needle)
    );
  }, [drawerQuery, recentEvents]);

  async function connect(nextToken = tokenDraft, nextBaseUrl = baseUrl) {
    setAuthError(null);
    try {
      await apiRequest<Dashboard>({
        baseUrl: nextBaseUrl,
        token: nextToken,
        path: '/api/v1/workbench/dashboard',
      });
      sessionStorage.setItem(SESSION_TOKEN_KEY, nextToken);
      sessionStorage.setItem(SESSION_URL_KEY, nextBaseUrl);
      setToken(nextToken);
      setBaseUrl(nextBaseUrl);
      setConnection('ok');
    } catch (cause) {
      setConnection('error');
      setAuthError(
        cause instanceof Error
          ? `Connection failed: ${cause.message}`
          : 'Connection failed'
      );
    }
  }

  function navigateToInspector(eventId: string) {
    setInspectEventId(eventId);
    setSection('inspector');
  }

  const currentLabel = NAV.find((item) => item.id === section)?.label ?? 'Home';
  const statusText = connection === 'ok' ? 'Online' : connection === 'error' ? 'Offline' : 'Not connected';

  function recentEventRows(emptyText: string) {
    if (!token) {
      return <div className="muted" style={{ padding: '6px 8px' }}>{emptyText}</div>;
    }
    if (filteredRecent.length === 0) {
      return <div className="muted" style={{ padding: '6px 8px' }}>No events match.</div>;
    }
    return filteredRecent.slice(0, 12).map((event) => (
      <button
        key={event.id}
        className="tree-row"
        title={`${event.eventType} · ${event.id}`}
        onClick={() => navigateToInspector(event.id)}
      >
        <span className="method-badge method-POST">POST</span>
        <span className="tree-name">{event.aggregateId}</span>
        <span className="tree-meta">#{event.sequenceNumber}</span>
      </button>
    ));
  }

  return (
    <div className="app-shell">
      <header className="top-header">
        <button
          className="footer-btn"
          title="Home"
          onClick={() => setSection('home')}
        >
          ⌂
        </button>
        <div className="brand-mark">L</div>
        <span className="brand-title">LYAPUNOV</span>
        <span className="workspace-name">/ Local Demo Workspace</span>
        <span className="header-spacer" />
        <span className="connection">
          <span className={`dot ${connection === 'ok' ? 'ok' : connection === 'error' ? 'bad' : ''}`} />
          <span>{statusText}</span>
        </span>
        <span className="version-badge">v{packageJson.version}</span>
      </header>

      <div className="workspace-row">
        <nav className="icon-rail" aria-label="Main navigation">
          {NAV.map((item) => (
            <button
              key={item.id}
              className={section === item.id ? 'active' : ''}
              title={item.label}
              onClick={() => setSection(item.id)}
            >
              <span className="rail-icon">{item.icon}</span>
              <span>{item.short}</span>
            </button>
          ))}
        </nav>

        {drawerOpen && (
          <aside className="explorer-drawer" aria-label="Explorer">
            <div className="explorer-head">
              <div className="explorer-title">Explorer</div>
              <div className="row" style={{ marginBottom: 8 }}>
                <button className="btn small grow" onClick={() => setSection('composer')}>
                  + New Event
                </button>
                <button className="btn small grow" onClick={() => setSection('scenarios')}>
                  Import
                </button>
              </div>
              <input
                className="explorer-search"
                placeholder="Filter events…"
                value={drawerQuery}
                onChange={(e) => setDrawerQuery(e.target.value)}
              />
            </div>
            <div className="explorer-body">
              <div className="explorer-label">Recent Events</div>
              {recentEventRows('Connect with Local demo to load recent events.')}
              <div className="explorer-label" style={{ marginTop: 14 }}>Delivery model</div>
              <div className="muted" style={{ padding: '2px 8px' }}>
                At-least-once delivery · transactional inbox deduplication
              </div>
            </div>
          </aside>
        )}

        <div className="main-column">
          <div className="tab-bar" aria-label="Open view">
            <button className="workbench-tab active" onClick={() => setSection('home')}>
              {currentLabel}
              {section !== 'home' && (
                <span
                  className="tab-close"
                  title="Close to Home"
                  onClick={(e) => {
                    e.stopPropagation();
                    setSection('home');
                  }}
                >
                  ×
                </span>
              )}
            </button>
          </div>

          <div className="action-bar">
            <span className="action-label">API</span>
            <input
              type="text"
              aria-label="API base URL"
              value={baseUrl}
              onChange={(e) => setBaseUrl(e.target.value)}
              style={{ width: 220 }}
            />
            <input
              type="password"
              aria-label="API token"
              placeholder="API token (session only)"
              value={tokenDraft}
              onChange={(e) => setTokenDraft(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') void connect();
              }}
            />
            <button className="btn primary small" onClick={() => void connect()}>
              Connect
            </button>
            <button
              className="btn small"
              title="Fill the local Compose demo token (local-demo-token)"
              onClick={() => {
                setTokenDraft('local-demo-token');
                void connect('local-demo-token');
              }}
            >
              Local demo
            </button>
            <span className="header-spacer" />
            <span className="muted small">Java 21 + PostgreSQL + Kafka</span>
          </div>

          <main className="content">
            <div className="content-inner">
              {authError && <ErrorNotice message={authError} />}
              {!token && (
                <div className="notice info">
                  Enter an API token (or click <strong>Local demo</strong> for the loopback Compose stack),
                  then click <strong>Connect</strong>. Tokens are kept in sessionStorage only and never
                  sent to any third party.
                </div>
              )}
              {section === 'home' && (
                <>
                  <div className="home-hero">
                    <div>
                      <h2>Event Reliability Workbench</h2>
                      <p>
                        Postman for events: compose events, inject bounded chaos, and watch
                        outbox → Kafka → inbox delivery in a browser.
                      </p>
                    </div>
                    <span className="header-spacer" />
                    <button className="btn primary" onClick={() => setSection('dashboard')}>
                      Open Workbench
                    </button>
                  </div>
                  <div className="action-cards">
                    <div className="action-card">
                      <h3>New Event</h3>
                      <p>Compose a new outbox event and watch it flow through Kafka to the inbox.</p>
                      <button className="btn primary small" onClick={() => setSection('composer')}>
                        New Event
                      </button>
                    </div>
                    <div className="action-card">
                      <h3>Import Suite / Spec</h3>
                      <p>Load a version-controllable lyapunov-suite.yaml in the Scenario Runner.</p>
                      <button className="btn small" onClick={() => setSection('scenarios')}>
                        Import Suite
                      </button>
                    </div>
                    <div className="action-card">
                      <h3>Explore Sample Collection</h3>
                      <p>Start from the sample order payload and click through the full pipeline.</p>
                      <button className="btn small" onClick={() => setSection('composer')}>
                        Explore Samples
                      </button>
                    </div>
                  </div>
                  <div className="grid cols-2">
                    <div className="card">
                      <h3>Recent Events</h3>
                      {recentEventRows('Connect with Local demo to load recent events.')}
                    </div>
                    <div className="card">
                      <h3>Workspace</h3>
                      <dl className="kv">
                        <dt>Version</dt>
                        <dd className="mono">v{packageJson.version}</dd>
                        <dt>API base URL</dt>
                        <dd className="mono">{baseUrl}</dd>
                        <dt>Connection</dt>
                        <dd>{statusText}</dd>
                        <dt>Delivery model</dt>
                        <dd>At-least-once + transactional inbox deduplication</dd>
                      </dl>
                    </div>
                  </div>
                </>
              )}
              {section === 'dashboard' && (
                <DashboardView session={session} onInspect={navigateToInspector} />
              )}
              {section === 'composer' && (
                <ComposerView session={session} onInspect={navigateToInspector} />
              )}
              {section === 'inspector' && (
                <InspectorView
                  session={session}
                  eventId={inspectEventId}
                  onSelectEvent={setInspectEventId}
                />
              )}
              {section === 'scenarios' && <ScenarioView session={session} />}
              {section === 'dlq' && <DeadLetterView session={session} />}
              {section === 'observability' && <ObservabilityView session={session} />}
            </div>
          </main>

          {consoleOpen && (
            <div className="console-drawer" aria-label="Console">
              {`$ lyapunov workbench session
api_base_url = ${baseUrl}
api_token = ${token ? 'configured (session only)' : 'not configured'}
connection = ${statusText}
theme = ${theme}
version = v${packageJson.version}
${authError ? `last_error = ${authError}\n` : ''}tip: Local demo fills the loopback Compose token; everything stays on your machine.`}
            </div>
          )}
        </div>

        {rightPanel && (
          <aside className="right-drawer" aria-label="Context panel">
            {rightPanel === 'docs' && (
              <>
                <h3>Documentation</h3>
                <div className="grid" style={{ gap: 6 }}>
                  <a href={`${REPO}/docs/WORKBENCH.md`} target="_blank" rel="noreferrer">Workbench guide</a>
                  <a href={`${REPO}/docs/RELIABILITY_EVIDENCE.md`} target="_blank" rel="noreferrer">Reliability evidence</a>
                  <a href={`${REPO}/docs/REST_API.md`} target="_blank" rel="noreferrer">REST API</a>
                  <a href={`${REPO}/docs/INSTALLATION.md`} target="_blank" rel="noreferrer">Installation</a>
                  <a href={`${REPO}/docs/INTEGRATING_YOUR_APPLICATION.md`} target="_blank" rel="noreferrer">Integrating your application</a>
                </div>
                <p className="muted" style={{ marginTop: 12 }}>
                  LYAPUNOV is a local/demo reliability platform: at-least-once delivery
                  with transactional inbox deduplication.
                </p>
              </>
            )}
            {rightPanel === 'code' && (
              <>
                <h3>Code Snippets</h3>
                <div className="muted" style={{ marginBottom: 6 }}>Create event (curl)</div>
                <pre className="pre">{`curl -X POST ${baseUrl}/api/v1/events \\
  -H "Authorization: Bearer <token>" \\
  -H "Idempotency-Key: order-1-created" \\
  -H "Content-Type: application/json" \\
  -d '{"aggregateType":"ORDER","aggregateId":"order-1","eventType":"ORDER_CREATED","payload":{"orderId":"order-1","amount":1250}}'`}</pre>
                <div className="muted" style={{ margin: '10px 0 6px' }}>Run a suite (CLI)</div>
                <pre className="pre">{`lyapunov verify -f examples/lyapunov-suite.yaml`}</pre>
              </>
            )}
            {rightPanel === 'vars' && (
              <>
                <h3>Variables</h3>
                <dl className="kv" style={{ gridTemplateColumns: '110px 1fr' }}>
                  <dt>base_url</dt>
                  <dd className="mono">{baseUrl}</dd>
                  <dt>api_token</dt>
                  <dd className="mono">{token ? '•••••••• (session)' : '(not set)'}</dd>
                  <dt>version</dt>
                  <dd className="mono">v{packageJson.version}</dd>
                  <dt>theme</dt>
                  <dd className="mono">{theme}</dd>
                </dl>
                <p className="muted" style={{ marginTop: 10 }}>
                  Server-side names such as LYAPUNOV_CONSUMER_NAME live in the API
                  environment, not this browser session.
                </p>
              </>
            )}
            {rightPanel === 'comments' && (
              <>
                <h3>Comments</h3>
                <p className="muted">No comments in this local demo workspace.</p>
              </>
            )}
          </aside>
        )}

        <nav className="right-rail" aria-label="Context panels">
          {RIGHT_RAIL.map((item) => (
            <button
              key={item.id}
              className={rightPanel === item.id ? 'active' : ''}
              title={item.label}
              onClick={() => setRightPanel((current) => (current === item.id ? null : item.id))}
            >
              {item.icon}
            </button>
          ))}
        </nav>
      </div>

      <footer className="status-footer">
        <span className={`dot ${connection === 'ok' ? 'ok' : connection === 'error' ? 'bad' : ''}`} />
        <span>{statusText}</span>
        <button
          className={`footer-btn ${consoleOpen ? 'active' : ''}`}
          onClick={() => setConsoleOpen((open) => !open)}
        >
          Console
        </button>
        <button className="footer-btn" onClick={() => setSection('scenarios')}>
          Runner
        </button>
        <span className="header-spacer" />
        <span className="mono">v{packageJson.version}</span>
        <button
          className={`footer-btn ${drawerOpen ? 'active' : ''}`}
          onClick={() => setDrawerOpen((open) => !open)}
          title="Toggle explorer drawer"
        >
          ◧ Sidebar
        </button>
        <button
          className="footer-btn"
          onClick={() => setTheme((current) => nextTheme(current))}
          title="Toggle light/dark theme"
        >
          {theme === 'dark' ? '☀ Light' : '☾ Dark'}
        </button>
      </footer>
    </div>
  );
}
