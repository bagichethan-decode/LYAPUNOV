import { useCallback, useEffect, useState } from 'react';
import { apiRequest } from '../api';
import { Badge, Empty, ErrorNotice, JsonBlock, SuccessNotice, timestamp } from '../components';
import type { DeadLetter, Session } from '../types';

interface Props {
  session: Session;
}

export function DeadLetterView({ session }: Props) {
  const [items, setItems] = useState<DeadLetter[]>([]);
  const [status, setStatus] = useState('OPEN');
  const [selected, setSelected] = useState<DeadLetter | null>(null);
  const [reason, setReason] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const result = await apiRequest<{ items: DeadLetter[] }>({
        ...session,
        path: `/api/v1/consumer-dead-letters?limit=100&status=${status}`,
      });
      setItems(result.data.items);
      setError(null);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }, [session, status]);

  useEffect(() => {
    void load();
  }, [load]);

  async function resolve(action: 'replay' | 'skip') {
    if (!selected) return;
    if (reason.trim().length < 3) {
      setError('Provide an operator reason (at least 3 characters) for the audit trail.');
      return;
    }
    setBusy(true);
    setError(null);
    setSuccess(null);
    try {
      await apiRequest({
        ...session,
        method: 'POST',
        path: `/api/v1/consumer-dead-letters/${selected.id}/${action}`,
        body: { reason: reason.trim() },
      });
      setSuccess(`Dead letter ${selected.id} ${action === 'replay' ? 'replayed' : 'skipped'} and audited.`);
      setReason('');
      await load();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <div className="page-head">
        <h2>Dead Letter Queue</h2>
        <p>Inspect terminal consumer failures and audited replay/skip operations.</p>
        <span className="spacer" />
        <select value={status} onChange={(e) => setStatus(e.target.value)} style={{ width: 160 }}>
          <option value="OPEN">OPEN</option>
          <option value="REPLAYED">REPLAYED</option>
          <option value="SKIPPED">SKIPPED</option>
          <option value="ALL">ALL</option>
        </select>
        <button className="btn small" onClick={() => void load()}>Refresh</button>
      </div>

      <ErrorNotice message={error} />
      <SuccessNotice message={success} />

      <div className="grid split-60-40">
        <div className="card">
          <h3>Consumer dead letters</h3>
          {!items.length ? (
            <Empty>No dead letters with status {status}.</Empty>
          ) : (
            <div className="scroll">
              <table className="clickable">
                <thead>
                  <tr><th>ID</th><th>Consumer</th><th>Error</th><th>Attempts</th><th>Status</th><th>Created</th></tr>
                </thead>
                <tbody>
                  {items.map((item) => (
                    <tr
                      key={item.id}
                      onClick={() => setSelected(item)}
                      style={selected?.id === item.id ? { background: 'rgba(56,189,248,0.08)' } : undefined}
                    >
                      <td className="mono">{item.id}</td>
                      <td className="mono">{item.consumerName}</td>
                      <td className="small">{item.errorType}</td>
                      <td>{item.attempts}</td>
                      <td><Badge status={item.status} /></td>
                      <td className="small">{timestamp(item.createdAt)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>

        <div className="card">
          <h3>Details & operator resolution</h3>
          {!selected ? (
            <Empty>Select a dead letter to inspect its error and headers.</Empty>
          ) : (
            <>
              <dl className="kv">
                <dt>Topic / partition / offset</dt>
                <dd className="mono">{selected.topic}/{selected.partitionId}/{selected.messageOffset}</dd>
                <dt>Error</dt><dd>{selected.errorType}: {selected.errorMessage}</dd>
                <dt>Attempts</dt><dd>{selected.attempts}</dd>
                <dt>Status</dt><dd><Badge status={selected.status} /></dd>
                <dt>Resolution</dt>
                <dd>{selected.resolutionOperator
                  ? `${selected.resolutionOperator} — ${selected.resolutionReason}`
                  : 'Unresolved'}</dd>
              </dl>
              <h3 style={{ marginTop: 14 }}>Record value</h3>
              <pre className="pre">{selected.recordValue ?? '—'}</pre>
              <h3 style={{ marginTop: 14 }}>Record headers</h3>
              <JsonBlock value={selected.recordHeaders} />
              {selected.status === 'OPEN' && (
                <>
                  <label className="field" style={{ marginTop: 14 }}>
                    <span>Operator reason (audited)</span>
                    <input
                      value={reason}
                      placeholder="INC-1234: fixed downstream database"
                      onChange={(e) => setReason(e.target.value)}
                    />
                  </label>
                  <div className="row">
                    <button className="btn primary" onClick={() => void resolve('replay')} disabled={busy}>
                      Replay
                    </button>
                    <button className="btn danger" onClick={() => void resolve('skip')} disabled={busy}>
                      Skip
                    </button>
                  </div>
                  <p className="muted small">
                    Requires dlq:operator scope. Replay publishes to Kafka and preserves inbox deduplication.
                  </p>
                </>
              )}
            </>
          )}
        </div>
      </div>
    </>
  );
}
