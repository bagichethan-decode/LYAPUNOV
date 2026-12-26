import { useCallback, useEffect, useState } from 'react';
import { apiRequest } from '../api';
import {
  Badge,
  Empty,
  ErrorNotice,
  JsonBlock,
  shortId,
  timestamp,
} from '../components';
import type { EventInspection, OutboxEvent, Session } from '../types';

interface Props {
  session: Session;
  eventId: string | null;
  onSelectEvent: (id: string | null) => void;
}

export function InspectorView({ session, eventId, onSelectEvent }: Props) {
  const [events, setEvents] = useState<OutboxEvent[]>([]);
  const [filter, setFilter] = useState('');
  const [report, setReport] = useState<EventInspection | null>(null);
  const [manualId, setManualId] = useState(eventId ?? '');
  const [error, setError] = useState<string | null>(null);
  const [detailTab, setDetailTab] = useState<'history' | 'inbox' | 'processed' | 'dlq'>('history');

  const loadList = useCallback(async () => {
    try {
      const query = filter.trim()
        ? `?correlationId=${encodeURIComponent(filter.trim())}`
        : '?limit=50';
      const result = await apiRequest<{ events: OutboxEvent[] }>({
        ...session,
        path: `/api/v1/workbench/events${query}`,
      });
      setEvents(result.data.events);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }, [session, filter]);

  const loadInspection = useCallback(async (id: string) => {
    try {
      const result = await apiRequest<EventInspection>({
        ...session,
        path: `/api/v1/workbench/events/${encodeURIComponent(id)}`,
      });
      setReport(result.data);
      setError(null);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
      setReport(null);
    }
  }, [session]);

  useEffect(() => {
    void loadList();
  }, [loadList]);

  useEffect(() => {
    if (eventId) {
      setManualId(eventId);
      void loadInspection(eventId);
    }
  }, [eventId, loadInspection]);

  const g = report?.deliveryGuarantee;
  const diagnosis = report?.diagnosis;

  return (
    <>
      <div className="page-head">
        <h2>Event Inspector</h2>
        <p>Lifecycle timeline, delivery guarantee assessment, causal correlation and failure diagnosis.</p>
        <span className="spacer" />
        <div className="row">
          <input
            value={manualId}
            placeholder="Event UUID"
            onChange={(e) => setManualId(e.target.value)}
            style={{ width: 320 }}
          />
          <button className="btn primary" onClick={() => onSelectEvent(manualId.trim() || null)}>
            Inspect
          </button>
          <button className="btn" onClick={() => void loadList()}>Refresh</button>
        </div>
      </div>

      <ErrorNotice message={error} />

      <div className="grid split-60-40">
        <div>
          {!report ? (
            <div className="card">
              <h3>Select an event</h3>
              <Empty>Choose an event from the list below or paste a UUID above to inspect its lifecycle.</Empty>
            </div>
          ) : (
            <>
              <div className="card">
                <h3>
                  <span className="mono">{report.event.eventType}</span>
                  <Badge status={report.event.status} />
                </h3>
                <dl className="kv">
                  <dt>Event ID</dt><dd className="mono">{report.event.id}</dd>
                  <dt>Aggregate</dt><dd className="mono">{report.event.aggregateType}/{report.event.aggregateId}</dd>
                  <dt>Sequence</dt><dd className="mono">{report.event.sequenceNumber}</dd>
                  <dt>Correlation ID</dt><dd className="mono">{report.event.correlationId ?? '—'}</dd>
                  <dt>Retry count</dt><dd>{report.event.retryCount}</dd>
                  <dt>Claimed by</dt><dd className="mono">{report.event.claimedBy ?? '—'}</dd>
                  <dt>Created / Updated</dt><dd>{timestamp(report.event.createdAt)} / {timestamp(report.event.updatedAt)}</dd>
                </dl>
                <h3 style={{ marginTop: 18 }}>Payload</h3>
                <JsonBlock value={report.event.payload} />
              </div>

              <div className="card">
                <h3>Lifecycle timeline</h3>
                <ul className="timeline">
                  {report.timeline.map((stage, index) => (
                    <li
                      key={`${stage.stage}-${index}`}
                      className={stage.reached ? (stage.stage === 'DEAD_LETTERED' ? 'dead' : 'reached') : ''}
                    >
                      <div className="stage-name">{stage.stage}</div>
                      <div className="stage-meta">
                        {stage.reached ? timestamp(stage.occurredAt) : 'Not reached'}
                      </div>
                      {stage.details && <div className="stage-details">{stage.details}</div>}
                    </li>
                  ))}
                </ul>
              </div>

              <div className="card">
                <h3>Observed reliability evidence</h3>
                <div className="tabs">
                  {(['history', 'inbox', 'processed', 'dlq'] as const).map((tab) => (
                    <button
                      key={tab}
                      className={detailTab === tab ? 'active' : ''}
                      onClick={() => setDetailTab(tab)}
                    >
                      {tab === 'dlq' ? 'Dead letters' : tab}
                    </button>
                  ))}
                </div>
                <JsonBlock
                  value={
                    detailTab === 'history' ? report.history
                      : detailTab === 'inbox' ? report.consumerInbox
                        : detailTab === 'processed' ? report.consumerProcessing
                          : report.deadLetters
                  }
                />
              </div>
            </>
          )}
        </div>

        <div>
          {g && (
            <div className="card">
              <h3>Delivery guarantee</h3>
              <div className="notice info">{g.explanation}</div>
              <dl className="kv">
                <dt>Delivery model</dt><dd><Badge status={g.deliveryModel} /></dd>
                <dt>Outbox recorded</dt><dd>{String(g.outboxRecorded)}</dd>
                <dt>Inbox consumers</dt><dd>{g.inboxConsumerCount}</dd>
                <dt>Business effects</dt><dd>{g.businessEffectCount}</dd>
                <dt>Duplicate effects</dt>
                <dd className={g.duplicateBusinessEffects > 0 ? 'stat-value danger' : ''}>
                  {g.duplicateBusinessEffects}
                </dd>
                <dt>Inbox dedup observed</dt><dd>{String(g.inboxDeduplicationObserved)}</dd>
                <dt>Aggregate sequence</dt><dd className="mono">{g.aggregateSequence}</dd>
              </dl>
            </div>
          )}

          {diagnosis && (
            <div className="card">
              <h3>Failure explanation <Badge status={diagnosis.status} /></h3>
              <p>{diagnosis.reason}</p>
              {diagnosis.suggestedInvestigation.length > 0 && (
                <>
                  <h3>Suggested investigation</h3>
                  <ol className="small">
                    {diagnosis.suggestedInvestigation.map((step, index) => (
                      <li key={index}>{step}</li>
                    ))}
                  </ol>
                </>
              )}
              {diagnosis.lastFailure && (
                <>
                  <h3>Last failure record</h3>
                  <JsonBlock value={diagnosis.lastFailure} />
                </>
              )}
            </div>
          )}

          {report && report.correlatedEvents.length > 0 && (
            <div className="card">
              <h3>Correlated events</h3>
              <p className="card-sub">Events sharing correlation ID {report.event.correlationId}.</p>
              <div className="scroll">
                <table className="clickable">
                  <thead>
                    <tr><th>Event type</th><th>Aggregate</th><th>Seq</th><th>Status</th></tr>
                  </thead>
                  <tbody>
                    {report.correlatedEvents.map((row) => (
                      <tr key={String(row.id)} onClick={() => onSelectEvent(String(row.id))}>
                        <td className="mono">{String(row.eventType)}</td>
                        <td className="mono small">{String(row.aggregateType)}/{String(row.aggregateId)}</td>
                        <td className="mono">{String(row.sequenceNumber)}</td>
                        <td><Badge status={String(row.status)} /></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          <div className="card">
            <h3>Outbox events</h3>
            <label className="field">
              <span>Filter by correlation ID</span>
              <input value={filter} placeholder="payment-trace-1001" onChange={(e) => setFilter(e.target.value)} />
            </label>
            {!events.length ? (
              <Empty>No events match the current filter.</Empty>
            ) : (
              <div className="scroll">
                <table className="clickable">
                  <thead>
                    <tr><th>Event</th><th>Aggregate</th><th>Status</th><th>Correlation</th></tr>
                  </thead>
                  <tbody>
                    {events.map((event) => (
                      <tr
                        key={event.id}
                        onClick={() => onSelectEvent(event.id)}
                        style={event.id === eventId ? { background: 'rgba(56,189,248,0.08)' } : undefined}
                      >
                        <td className="mono">{event.eventType}</td>
                        <td className="mono small">{event.aggregateType}/{event.aggregateId}</td>
                        <td><Badge status={event.status} /></td>
                        <td className="mono small">{shortId(event.correlationId, 12)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        </div>
      </div>
    </>
  );
}
