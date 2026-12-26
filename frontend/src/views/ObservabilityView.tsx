import { useCallback, useEffect, useState } from 'react';
import { apiRequest } from '../api';
import { ErrorNotice, JsonBlock, timestamp } from '../components';
import type { Session } from '../types';

interface Props {
  session: Session;
}

export function ObservabilityView({ session }: Props) {
  const [metricsText, setMetricsText] = useState<string | null>(null);
  const [openApi, setOpenApi] = useState<unknown>(null);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const response = await fetch(`${session.baseUrl.replace(/\/$/, '')}/metrics`, {
        headers: { Authorization: `Bearer ${session.token}` },
      });
      if (!response.ok) {
        throw new Error(`Metrics endpoint returned HTTP ${response.status}`);
      }
      setMetricsText(await response.text());
      const spec = await apiRequest<unknown>({
        ...session,
        path: '/api/v1/workbench/openapi.json',
      });
      setOpenApi(spec.data);
      setError(null);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }, [session]);

  useEffect(() => {
    void load();
  }, [load]);

  return (
    <>
      <div className="page-head">
        <h2>Observability</h2>
        <p>Prometheus metrics, worker heartbeats, alert runbooks and the workbench OpenAPI contract.</p>
        <span className="spacer" />
        <button className="btn small" onClick={() => void load()}>Refresh</button>
      </div>

      <ErrorNotice message={error} />

      <div className="card">
        <h3>Live Prometheus metrics</h3>
        <p className="card-sub">
          GET /metrics requires metrics:read · refreshed {timestamp(new Date().toISOString())}.
          Grafana dashboards are served on port 3000 in the local Compose stack.
        </p>
        <pre className="pre" style={{ maxHeight: 460 }}>{metricsText ?? 'Loading…'}</pre>
      </div>

      <div className="grid cols-2">
        <div className="card">
          <h3>Operation & governance links</h3>
          <ul className="small">
            <li><a href="/api/v1/workbench/openapi.json" target="_blank" rel="noreferrer">Workbench OpenAPI 3.0.3 JSON</a></li>
            <li><a href="/health" target="_blank" rel="noreferrer">Database health probe (/health)</a></li>
            <li>Docs in repository: docs/WORKBENCH.md, docs/REST_API.md, docs/MIGRATIONS.md, docs/ALERT_RUNBOOKS.md</li>
            <li>Default local stack: UI + API on http://127.0.0.1:8081, Grafana on :3000, Prometheus on :9090</li>
          </ul>
          <div className="notice info">
            LYAPUNOV remains a local/demo reliability engineering platform by default.
            Hardened deployment manifests are reference artifacts, not a claim of SOC 2 / ISO 27001 / GDPR compliance.
          </div>
        </div>
        <div className="card">
          <h3>API surface</h3>
          <JsonBlock value={openApi ?? {}} />
        </div>
      </div>
    </>
  );
}
