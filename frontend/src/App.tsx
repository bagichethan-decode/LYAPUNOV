import { useState } from 'react';
import { apiRequest } from './api';
import { ErrorNotice } from './components';
import type { Dashboard, Session } from './types';
import { ComposerView } from './views/ComposerView';
import { DashboardView } from './views/DashboardView';
import { DeadLetterView } from './views/DeadLetterView';
import { InspectorView } from './views/InspectorView';
import { ObservabilityView } from './views/ObservabilityView';
import { ScenarioView } from './views/ScenarioView';
import packageJson from '../package.json';

type Section =
  | 'dashboard'
  | 'composer'
  | 'inspector'
  | 'scenarios'
  | 'dlq'
  | 'observability';

const NAV: Array<{ id: Section; label: string; icon: string }> = [
  { id: 'dashboard', label: 'Dashboard', icon: '◈' },
  { id: 'composer', label: 'Event Composer', icon: '✎' },
  { id: 'inspector', label: 'Event Inspector', icon: '⌕' },
  { id: 'scenarios', label: 'Scenario Runner', icon: '⚡' },
  { id: 'dlq', label: 'Dead Letter Queue', icon: '⚑' },
  { id: 'observability', label: 'Observability', icon: '◎' },
];

const SESSION_TOKEN_KEY = 'lyapunov.api.token';
const SESSION_URL_KEY = 'lyapunov.api.baseUrl';

export function App() {
  const [section, setSection] = useState<Section>('dashboard');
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

  const session: Session = { baseUrl, token };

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

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">L</div>
          <div>
            <div className="brand-title">LYAPUNOV</div>
            <div className="brand-sub">Event Reliability Workbench</div>
          </div>
        </div>
        <nav className="nav" aria-label="Main navigation">
          {NAV.map((item) => (
            <button
              key={item.id}
              className={section === item.id ? 'active' : ''}
              onClick={() => setSection(item.id)}
            >
              <span className="nav-icon">{item.icon}</span>
              {item.label}
            </button>
          ))}
        </nav>
        <div className="sidebar-footer">
          <div>v{packageJson.version} · Java 21 + PostgreSQL + Kafka</div>
          <div style={{ marginTop: 4 }}>
            At-least-once delivery · inbox deduplication
          </div>
        </div>
      </aside>

      <div className="main">
        <header className="topbar">
          <h1>{NAV.find((item) => item.id === section)?.label}</h1>
          <span className="spacer" />
          <div className="connection">
            <span className={`dot ${connection === 'ok' ? 'ok' : connection === 'error' ? 'bad' : ''}`} />
            <span className="muted small">
              {connection === 'ok' ? 'Connected' : connection === 'error' ? 'Auth error' : 'Not connected'}
            </span>
          </div>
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
        </header>

        <main className="content">
          {authError && <ErrorNotice message={authError} />}
          {!token && (
            <div className="notice info">
              Enter an API token (or click <strong>Local demo</strong> for the loopback Compose stack),
              then click <strong>Connect</strong>. Tokens are kept in sessionStorage only and never
              sent to any third party.
            </div>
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
        </main>
      </div>
    </div>
  );
}
