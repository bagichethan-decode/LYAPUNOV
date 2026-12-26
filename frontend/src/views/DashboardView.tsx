import { useCallback, useEffect, useState } from 'react';
import { apiRequest } from '../api';
import { Badge, Empty, ErrorNotice, shortId, timestamp } from '../components';
import type { Dashboard, Session } from '../types';

interface Props {
  session: Session;
  onInspect: (eventId: string) => void;
}

export function DashboardView({ session, onInspect }: Props) {
  const [data, setData] = useState<Dashboard | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [loading, setLoading] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const result = await apiRequest<Dashboard>({
        ...session,
        path: '/api/v1/workbench/dashboard',
      });
      setData(result.data);
      setError(null);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setLoading(false);
    }
  }, [session]);

  useEffect(() => {
    void load();
    if (!autoRefresh) return;
    const timer = window.setInterval(() => void load(), 5000);
    return () => window.clearInterval(timer);
  }, [load, autoRefresh]);

  const q = data?.queue;

  return (
    <>
      <div className="page-head">
        <h2>Dashboard</h2>
        <p>Live reliability state from the existing outbox, worker, DLQ and chaos control planes.</p>
        <span className="spacer" />
        <label className="check" style={{ width: 'auto' }}>
          <input
            type="checkbox"
            checked={autoRefresh}
            onChange={(event) => setAutoRefresh(event.target.checked)}
          />
          Auto-refresh (5s)
        </label>
        <button className="btn small" onClick={() => void load()} disabled={loading}>
          Refresh
        </button>
      </div>

      <ErrorNotice message={error} />

      <div className="grid cols-4" style={{ marginBottom: 18 }}>
        <div className="stat">
          <div className="stat-label">Pending outbox</div>
          <div className={`stat-value ${q && q.pending > 0 ? 'warn' : ''}`}>{q?.pending ?? '—'}</div>
        </div>
        <div className="stat">
          <div className="stat-label">Claimed (leased)</div>
          <div className="stat-value">{q?.claimed ?? '—'}</div>
        </div>
        <div className="stat">
          <div className="stat-label">Published</div>
          <div className="stat-value ok">{q?.published ?? '—'}</div>
        </div>
        <div className="stat">
          <div className="stat-label">Dead / DLQ open</div>
          <div className={`stat-value ${data && (data.deadLetters.outboxDead + data.deadLetters.consumerOpen) > 0 ? 'danger' : ''}`}>
            {(data?.deadLetters.outboxDead ?? 0) + (data?.deadLetters.consumerOpen ?? 0)}
          </div>
        </div>
        <div className="stat">
          <div className="stat-label">Active workers</div>
          <div className={`stat-value ${data && data.activeWorkers === 0 ? 'warn' : 'ok'}`}>
            {data?.activeWorkers ?? '—'}
          </div>
        </div>
        <div className="stat">
          <div className="stat-label">Stale workers</div>
          <div className={`stat-value ${data && data.staleWorkers > 0 ? 'warn' : ''}`}>
            {data?.staleWorkers ?? '—'}
          </div>
        </div>
        <div className="stat">
          <div className="stat-label">Expired claims</div>
          <div className="stat-value">{q?.expiredClaims ?? '—'}</div>
        </div>
        <div className="stat">
          <div className="stat-label">Active chaos fault</div>
          <div className="stat-value" style={{ fontSize: 17, marginTop: 10 }}>
            {data?.activeChaos.fault ?? 'NONE'}
          </div>
        </div>
      </div>

      <div className="card">
        <h3>Recent events</h3>
        <p className="card-sub">Click an event to open its lifecycle inspector.</p>
        {!data?.recentEvents.length ? (
          <Empty>No outbox events yet. Use Event Composer to publish your first event.</Empty>
        ) : (
          <div className="scroll">
            <table className="clickable">
              <thead>
                <tr>
                  <th>Event type</th>
                  <th>Aggregate</th>
                  <th>Sequence</th>
                  <th>Status</th>
                  <th>Correlation ID</th>
                  <th>Created</th>
                </tr>
              </thead>
              <tbody>
                {data.recentEvents.map((event) => (
                  <tr key={event.id} onClick={() => onInspect(event.id)}>
                    <td className="mono">{event.eventType}</td>
                    <td className="mono">{event.aggregateType}/{event.aggregateId}</td>
                    <td className="mono">{event.sequenceNumber}</td>
                    <td><Badge status={event.status} /></td>
                    <td className="mono small">{shortId(event.correlationId, 16)}</td>
                    <td className="small">{timestamp(event.createdAt)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {q && (
        <div className="card">
          <h3>Queue snapshot metadata</h3>
          <dl className="kv">
            <dt>Retries due</dt><dd>{q.retriesDue}</dd>
            <dt>Oldest pending at</dt><dd>{timestamp(q.oldestPendingAt)}</dd>
            <dt>Snapshot at (database clock)</dt><dd>{timestamp(q.snapshotAt)}</dd>
            <dt>Delivery model</dt>
            <dd>At-least-once Kafka publish with transactional inbox deduplication.</dd>
          </dl>
        </div>
      )}
    </>
  );
}
