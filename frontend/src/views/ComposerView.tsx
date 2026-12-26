import { useCallback, useEffect, useState } from 'react';
import {
  apiRequest,
  formatJson,
  generateKey,
  parseJsonPayload,
} from '../api';
import { Badge, Empty, ErrorNotice, SuccessNotice } from '../components';
import type { Collection, ComposerEvent, Session } from '../types';

interface Props {
  session: Session;
  onInspect: (eventId: string) => void;
}

const DEFAULT_PAYLOAD = JSON.stringify({ orderId: 'order-1001', amount: 1250, currency: 'INR' }, null, 2);

export function ComposerView({ session, onInspect }: Props) {
  const [aggregateType, setAggregateType] = useState('ORDER');
  const [aggregateId, setAggregateId] = useState('order-1001');
  const [eventType, setEventType] = useState('ORDER_CREATED');
  const [correlationId, setCorrelationId] = useState('');
  const [idempotencyKey, setIdempotencyKey] = useState(() => generateKey('compose'));
  const [payloadText, setPayloadText] = useState(DEFAULT_PAYLOAD);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);
  const [published, setPublished] = useState<{
    status: number;
    body: Record<string, unknown>;
    correlationId: string | null;
    replayed: string | null;
  } | null>(null);

  const [collections, setCollections] = useState<Collection[]>([]);
  const [selectedCollectionId, setSelectedCollectionId] = useState('');
  const [collectionName, setCollectionName] = useState('');
  const [collectionDescription, setCollectionDescription] = useState('');
  const [savedEvents, setSavedEvents] = useState<ComposerEvent[]>([]);

  const loadCollections = useCallback(async () => {
    try {
      const result = await apiRequest<{ collections: Collection[] }>({
        ...session,
        path: '/api/v1/workbench/collections',
      });
      setCollections(result.data.collections);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }, [session]);

  useEffect(() => {
    void loadCollections();
  }, [loadCollections]);

  function loadIntoComposer(event: ComposerEvent) {
    setAggregateType(event.aggregateType);
    setAggregateId(event.aggregateId);
    setEventType(event.eventType);
    setPayloadText(formatJson(event.payload));
    setIdempotencyKey(generateKey('compose'));
    setSuccess(`Loaded ${event.eventType} into the composer.`);
    setError(null);
  }

  function currentEvent(): ComposerEvent {
    return {
      aggregateType: aggregateType.trim(),
      aggregateId: aggregateId.trim(),
      eventType: eventType.trim(),
      payload: parseJsonPayload(payloadText),
    };
  }

  async function publish() {
    setBusy(true);
    setError(null);
    setSuccess(null);
    try {
      const event = currentEvent();
      const result = await apiRequest<Record<string, unknown>>({
        ...session,
        method: 'POST',
        path: '/api/v1/events',
        idempotencyKey,
        correlationId: correlationId.trim() || undefined,
        body: {
          aggregateType: event.aggregateType,
          aggregateId: event.aggregateId,
          eventType: event.eventType,
          payload: event.payload,
        },
      });
      setPublished({
        status: result.status,
        body: result.data,
        correlationId: result.correlationId,
        replayed: result.idempotencyReplayed,
      });
      setSuccess('Event persisted in the transactional outbox.');
      setIdempotencyKey(generateKey('compose'));
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setBusy(false);
    }
  }

  async function saveToCollection() {
    setError(null);
    setSuccess(null);
    const selected = collections.find((item) => item.id === selectedCollectionId);
    try {
      const event = currentEvent();
      if (selected) {
        const events = [...selected.events, event];
        await apiRequest({
          ...session,
          method: 'PUT',
          path: `/api/v1/workbench/collections/${selected.id}`,
          body: {
            name: selected.name,
            description: selected.description,
            events,
          },
        });
        setSuccess(`Added ${event.eventType} to collection "${selected.name}".`);
      } else {
        const name = collectionName.trim() || `${event.aggregateType.toLowerCase()}-service`;
        await apiRequest({
          ...session,
          method: 'POST',
          path: '/api/v1/workbench/collections',
          body: {
            name,
            description: collectionDescription.trim(),
            events: [event],
          },
        });
        setCollectionName('');
        setCollectionDescription('');
        setSuccess(`Created collection "${name}" with ${event.eventType}.`);
      }
      await loadCollections();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }

  async function saveAdhocEvents() {
    setError(null);
    setSuccess(null);
    if (!savedEvents.length) {
      setError('Add at least one event before saving a collection.');
      return;
    }
    try {
      if (selectedCollectionId) {
        const selected = collections.find((item) => item.id === selectedCollectionId);
        if (selected) {
          await apiRequest({
            ...session,
            method: 'PUT',
            path: `/api/v1/workbench/collections/${selected.id}`,
            body: {
              name: selected.name,
              description: selected.description,
              events: [...selected.events, ...savedEvents],
            },
          });
          setSuccess(`Appended ${savedEvents.length} event(s) to "${selected.name}".`);
          await loadCollections();
          return;
        }
      }
      const name = collectionName.trim() || `collection-${Date.now()}`;
      await apiRequest({
        ...session,
        method: 'POST',
        path: '/api/v1/workbench/collections',
        body: {
          name,
          description: collectionDescription.trim(),
          events: savedEvents,
        },
      });
      setSavedEvents([]);
      setCollectionName('');
      setSuccess(`Created collection "${name}" with ${savedEvents.length} event(s).`);
      await loadCollections();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }

  async function deleteCollection(id: string) {
    try {
      await apiRequest({ ...session, method: 'DELETE', path: `/api/v1/workbench/collections/${id}` });
      if (selectedCollectionId === id) setSelectedCollectionId('');
      await loadCollections();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }

  return (
    <>
      <div className="page-head">
        <h2>Event Composer</h2>
        <p>Compose, publish and save reusable event templates — the Postman-style request builder for events.</p>
      </div>

      <ErrorNotice message={error} />
      <SuccessNotice message={success} />

      <div className="grid split-60-40">
        <div className="card">
          <h3>Publish an event</h3>
          <p className="card-sub">
            POST /api/v1/events · Idempotency-Key required · correlation ID echoed on every response.
          </p>
          <div className="grid cols-2">
            <label className="field">
              <span>Aggregate type</span>
              <input value={aggregateType} onChange={(e) => setAggregateType(e.target.value)} />
            </label>
            <label className="field">
              <span>Aggregate ID</span>
              <input value={aggregateId} onChange={(e) => setAggregateId(e.target.value)} />
            </label>
            <label className="field">
              <span>Event type</span>
              <input value={eventType} onChange={(e) => setEventType(e.target.value)} />
            </label>
            <label className="field">
              <span>Correlation ID (optional)</span>
              <input
                value={correlationId}
                placeholder="Auto-generated UUID when blank"
                onChange={(e) => setCorrelationId(e.target.value)}
              />
            </label>
          </div>
          <label className="field">
            <span>Idempotency-Key</span>
            <div className="row">
              <input className="grow mono" value={idempotencyKey} onChange={(e) => setIdempotencyKey(e.target.value)} />
              <button className="btn small" onClick={() => setIdempotencyKey(generateKey('compose'))}>
                New key
              </button>
            </div>
          </label>
          <label className="field">
            <span>JSON payload</span>
            <textarea className="code" value={payloadText} onChange={(e) => setPayloadText(e.target.value)} />
          </label>
          <div className="row">
            <button className="btn primary" onClick={() => void publish()} disabled={busy}>
              {busy ? 'Publishing…' : 'Publish event'}
            </button>
            <button className="btn" onClick={() => void saveToCollection()} disabled={busy}>
              Add to selected collection
            </button>
            <button
              className="btn"
              onClick={() => {
                try {
                  setSavedEvents((current) => [...current, currentEvent()]);
                  setError(null);
                } catch (cause) {
                  setError(cause instanceof Error ? cause.message : String(cause));
                }
              }}
            >
              Add to draft batch
            </button>
            {savedEvents.length > 0 && (
              <span className="muted small">{savedEvents.length} event(s) in draft batch</span>
            )}
          </div>

          {published && (
            <div className="card" style={{ marginTop: 18, marginBottom: 0 }}>
              <h3>Publish response</h3>
              <div className="row" style={{ marginBottom: 10 }}>
                <Badge status={String(published.status)} />
                <span className="small mono">Correlation: {published.correlationId ?? '—'}</span>
                <span className="small mono">Replayed: {published.replayed ?? 'false'}</span>
              </div>
              <pre className="pre">{JSON.stringify(published.body, null, 2)}</pre>
              {typeof published.body.id === 'string' && (
                <div className="row" style={{ marginTop: 10 }}>
                  <button
                    className="btn small"
                    onClick={() => onInspect(published.body.id as string)}
                  >
                    Inspect this event
                  </button>
                  <button
                    className="btn small"
                    onClick={() => void saveToCollection()}
                  >
                    Save to collection
                  </button>
                </div>
              )}
            </div>
          )}
        </div>

        <div>
          <div className="card">
            <h3>Event collections</h3>
            <p className="card-sub">Saved per authenticated principal in PostgreSQL (V013).</p>
            {!collections.length ? (
              <Empty>No collections yet. Publish or draft an event and save it here.</Empty>
            ) : (
              <div className="scroll">
                <table>
                  <thead>
                    <tr><th>Collection</th><th>Events</th><th>Actions</th></tr>
                  </thead>
                  <tbody>
                    {collections.map((collection) => (
                      <tr key={collection.id}>
                        <td>
                          <div className="mono">{collection.name}</div>
                          <div className="muted small">{collection.description}</div>
                        </td>
                        <td>{collection.events.length}</td>
                        <td>
                          <div className="row">
                            <button
                              className="btn small"
                              onClick={() => setSelectedCollectionId(collection.id)}
                            >
                              {selectedCollectionId === collection.id ? 'Selected' : 'Select'}
                            </button>
                            <button
                              className="btn small danger"
                              onClick={() => void deleteCollection(collection.id)}
                            >
                              Delete
                            </button>
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            {selectedCollectionId && (
              <div style={{ marginTop: 14 }}>
                <h3>Templates in selected collection</h3>
                {collections.find((c) => c.id === selectedCollectionId)?.events.map((event, index) => (
                  <div className="row" key={`${event.eventType}-${index}`} style={{ padding: '6px 0', borderBottom: '1px solid var(--border)' }}>
                    <span className="mono grow">{event.eventType}</span>
                    <span className="muted small mono">{event.aggregateType}/{event.aggregateId}</span>
                    <button className="btn small" onClick={() => loadIntoComposer(event)}>
                      Load
                    </button>
                  </div>
                ))}
              </div>
            )}
          </div>

          <div className="card">
            <h3>New collection / draft batch</h3>
            <label className="field">
              <span>Collection name</span>
              <input
                value={collectionName}
                placeholder="payment-service"
                onChange={(e) => setCollectionName(e.target.value)}
              />
            </label>
            <label className="field">
              <span>Description</span>
              <input
                value={collectionDescription}
                onChange={(e) => setCollectionDescription(e.target.value)}
              />
            </label>
            <button className="btn" onClick={() => void saveAdhocEvents()} disabled={busy}>
              Save {savedEvents.length ? `${savedEvents.length} drafted event(s)` : 'current event'}
            </button>
            {savedEvents.length > 0 && (
              <button className="btn small" style={{ marginLeft: 8 }} onClick={() => setSavedEvents([])}>
                Clear draft
              </button>
            )}
            <p className="muted small" style={{ marginBottom: 0 }}>
              Collections are Git-friendly JSON documents stored in workbench_collections;
              export or version them alongside your service repository.
            </p>
          </div>
        </div>
      </div>
    </>
  );
}
