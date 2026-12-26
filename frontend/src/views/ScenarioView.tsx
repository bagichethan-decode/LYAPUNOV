import { useCallback, useEffect, useState } from 'react';
import { apiRequest, formatJson, parseJsonPayload } from '../api';
import { Badge, Empty, ErrorNotice, JsonBlock, SuccessNotice, timestamp } from '../components';
import type {
  ComposerEvent,
  Scenario,
  ScenarioDefinition,
  ScenarioReport,
  ScenarioRun,
  Session,
} from '../types';

interface Props {
  session: Session;
}

const ASSERTION_OPTIONS = [
  { key: 'all_events_published', label: 'All events published' },
  { key: 'no_missing_events', label: 'No missing events' },
  { key: 'no_duplicate_database_effects', label: 'No duplicate database effects' },
  { key: 'no_dead_letters', label: 'No dead letters' },
  { key: 'aggregate_sequence_preserved', label: 'Aggregate sequence preserved' },
];

const DEFAULT_EVENTS: ComposerEvent[] = [
  {
    aggregateType: 'ORDER',
    aggregateId: 'order-1001',
    eventType: 'ORDER_CREATED',
    payload: { orderId: 'order-1001', amount: 1250, currency: 'INR' },
  },
];

export function ScenarioView({ session }: Props) {
  const [scenarios, setScenarios] = useState<Scenario[]>([]);
  const [runs, setRuns] = useState<ScenarioRun[]>([]);
  const [selectedId, setSelectedId] = useState('');
  const [name, setName] = useState('Order reliability scenario');
  const [description, setDescription] = useState('');
  const [eventsText, setEventsText] = useState(formatJson(DEFAULT_EVENTS));
  const [fault, setFault] = useState('');
  const [faultDuration, setFaultDuration] = useState(300);
  const [selectedAssertions, setSelectedAssertions] = useState<string[]>(
    ASSERTION_OPTIONS.map((item) => item.key)
  );
  const [recoveryBudgetMs, setRecoveryBudgetMs] = useState(10000);
  const [waitTimeoutMillis, setWaitTimeoutMillis] = useState(10000);
  const [report, setReport] = useState<ScenarioReport | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const [scenarioResult, runResult] = await Promise.all([
        apiRequest<{ scenarios: Scenario[] }>({
          ...session,
          path: '/api/v1/workbench/scenarios',
        }),
        apiRequest<{ runs: ScenarioRun[] }>({
          ...session,
          path: '/api/v1/workbench/scenarios/runs',
        }),
      ]);
      setScenarios(scenarioResult.data.scenarios);
      setRuns(runResult.data.runs);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }, [session]);

  useEffect(() => {
    void load();
  }, [load]);

  function definition(): ScenarioDefinition {
    const events = parseJsonPayload(eventsText) as ComposerEvent[];
    if (!Array.isArray(events)) {
      throw new Error('Events definition must be a JSON array');
    }
    const assertions = [...selectedAssertions];
    if (recoveryBudgetMs > 0) {
      assertions.push(`max_recovery_ms:${recoveryBudgetMs}`);
    }
    return {
      events,
      faults: fault ? [{ fault, durationMillis: Number(faultDuration) }] : [],
      assertions,
      waitTimeoutMillis: Number(waitTimeoutMillis),
    };
  }

  function loadScenario(scenario: Scenario) {
    setSelectedId(scenario.id);
    setName(scenario.name);
    setDescription(scenario.description);
    setEventsText(formatJson(scenario.definition.events ?? []));
    setFault(scenario.definition.faults?.[0]?.fault ?? '');
    setFaultDuration(scenario.definition.faults?.[0]?.durationMillis ?? 300);
    const assertions = scenario.definition.assertions ?? [];
    setSelectedAssertions(assertions.filter((a) => !a.startsWith('max_recovery_ms:')));
    const budget = assertions.find((a) => a.startsWith('max_recovery_ms:'));
    setRecoveryBudgetMs(budget ? Number(budget.split(':')[1]) : 10000);
    setWaitTimeoutMillis(scenario.definition.waitTimeoutMillis ?? 10000);
    setReport(null);
  }

  async function runScenario() {
    setBusy(true);
    setError(null);
    setSuccess(null);
    try {
      const result = await apiRequest<ScenarioReport>({
        ...session,
        method: 'POST',
        path: '/api/v1/workbench/scenarios/run',
        body: {
          scenarioId: selectedId || undefined,
          name: selectedId ? undefined : name,
          definition: definition(),
        },
      });
      setReport(result.data);
      setSuccess(`Scenario ${result.data.verdict} — report persisted as run ${result.data.runId}.`);
      await load();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setBusy(false);
    }
  }

  async function saveScenario() {
    setError(null);
    setSuccess(null);
    try {
      const body = {
        name: name.trim(),
        description: description.trim(),
        definition: definition(),
      };
      if (selectedId) {
        await apiRequest({
          ...session,
          method: 'PUT',
          path: `/api/v1/workbench/scenarios/${selectedId}`,
          body,
        });
        setSuccess(`Updated scenario "${body.name}".`);
      } else {
        const result = await apiRequest<Scenario>({
          ...session,
          method: 'POST',
          path: '/api/v1/workbench/scenarios',
          body,
        });
        setSelectedId(result.data.id);
        setSuccess(`Saved scenario "${body.name}".`);
      }
      await load();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }

  async function deleteScenario() {
    if (!selectedId) return;
    try {
      await apiRequest({
        ...session,
        method: 'DELETE',
        path: `/api/v1/workbench/scenarios/${selectedId}`,
      });
      setSelectedId('');
      setReport(null);
      await load();
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : String(cause));
    }
  }

  function toggleAssertion(key: string) {
    setSelectedAssertions((current) =>
      current.includes(key) ? current.filter((item) => item !== key) : [...current, key]
    );
  }

  return (
    <>
      <div className="page-head">
        <h2>Scenario Runner</h2>
        <p>Declarative reliability experiments with bounded faults, measurable assertions and persisted evidence reports.</p>
      </div>

      <ErrorNotice message={error} />
      <SuccessNotice message={success} />

      <div className="grid split-60-40">
        <div>
          <div className="card">
            <h3>Scenario definition</h3>
            <div className="row" style={{ marginBottom: 12 }}>
              <select
                className="grow"
                value={selectedId}
                onChange={(e) => {
                  const found = scenarios.find((item) => item.id === e.target.value);
                  if (found) loadScenario(found);
                  else setSelectedId('');
                }}
              >
                <option value="">New ad-hoc scenario</option>
                {scenarios.map((item) => (
                  <option key={item.id} value={item.id}>{item.name}</option>
                ))}
              </select>
              <button className="btn small" onClick={() => {
                setSelectedId('');
                setName('');
                setDescription('');
                setEventsText(formatJson(DEFAULT_EVENTS));
                setFault('');
                setReport(null);
              }}>
                New
              </button>
            </div>

            <div className="grid cols-2">
              <label className="field">
                <span>Name</span>
                <input value={name} placeholder="payment-consumer-crash-recovery" onChange={(e) => setName(e.target.value)} />
              </label>
              <label className="field">
                <span>Description</span>
                <input value={description} onChange={(e) => setDescription(e.target.value)} />
              </label>
            </div>

            <label className="field">
              <span>Events (JSON array)</span>
              <textarea className="code" value={eventsText} onChange={(e) => setEventsText(e.target.value)} />
            </label>

            <div className="grid cols-3">
              <label className="field">
                <span>Injected fault (optional)</span>
                <select value={fault} onChange={(e) => setFault(e.target.value)}>
                  <option value="">None</option>
                  <option value="WORKER_CRASH">WORKER_CRASH</option>
                  <option value="BROKER_OUTAGE">BROKER_OUTAGE</option>
                  <option value="KAFKA_LAG">KAFKA_LAG</option>
                </select>
              </label>
              <label className="field">
                <span>Fault duration (ms)</span>
                <input type="number" min={1} value={faultDuration} onChange={(e) => setFaultDuration(Number(e.target.value))} />
              </label>
              <label className="field">
                <span>Observation timeout (ms)</span>
                <input type="number" min={100} max={60000} value={waitTimeoutMillis} onChange={(e) => setWaitTimeoutMillis(Number(e.target.value))} />
              </label>
            </div>

            <h3 style={{ marginTop: 6 }}>Assertions</h3>
            <div className="checks">
              {ASSERTION_OPTIONS.map((option) => (
                <label className="check" key={option.key}>
                  <input
                    type="checkbox"
                    checked={selectedAssertions.includes(option.key)}
                    onChange={() => toggleAssertion(option.key)}
                  />
                  {option.label}
                </label>
              ))}
            </div>
            <label className="field" style={{ marginTop: 12, maxWidth: 260 }}>
              <span>Max recovery budget (ms, 0 to disable)</span>
              <input
                type="number"
                min={0}
                max={60000}
                value={recoveryBudgetMs}
                onChange={(e) => setRecoveryBudgetMs(Number(e.target.value))}
              />
            </label>

            <div className="row">
              <button className="btn primary" onClick={() => void runScenario()} disabled={busy}>
                {busy ? 'Running experiment…' : 'Run scenario'}
              </button>
              <button className="btn" onClick={() => void saveScenario()} disabled={busy}>
                {selectedId ? 'Update saved scenario' : 'Save scenario'}
              </button>
              {selectedId && (
                <button className="btn danger" onClick={() => void deleteScenario()}>
                  Delete
                </button>
              )}
            </div>
            <p className="muted small" style={{ marginBottom: 0 }}>
              Faults are bounded application-level hooks; assertions evaluate real outbox, inbox and DLQ state.
              Running a scenario with faults requires the chaos:control scope.
            </p>
          </div>

          {report && (
            <div className="card">
              <h3>Execution report <Badge status={report.verdict} /></h3>
              <p className="card-sub">
                {report.scenarioName} · correlation {report.correlationId} · run {report.runId}
              </p>
              <div className="grid cols-4" style={{ marginBottom: 14 }}>
                <div className="stat">
                  <div className="stat-label">Enqueued</div>
                  <div className="stat-value">{report.metrics.enqueuedCount}</div>
                </div>
                <div className="stat">
                  <div className="stat-label">Published</div>
                  <div className="stat-value ok">{report.metrics.publishedCount}</div>
                </div>
                <div className="stat">
                  <div className="stat-label">Recovery time</div>
                  <div className="stat-value">{report.metrics.durationMillis} ms</div>
                </div>
                <div className="stat">
                  <div className="stat-label">Drain velocity</div>
                  <div className="stat-value">{report.metrics.drainRateEventsPerSecond}/s</div>
                </div>
              </div>
              <table>
                <thead><tr><th>Assertion</th><th>Result</th><th>Explanation</th></tr></thead>
                <tbody>
                  {report.assertions.map((item) => (
                    <tr key={item.assertion}>
                      <td className="mono">{item.assertion}</td>
                      <td><Badge status={item.passed ? 'PASS' : 'FAIL'} /></td>
                      <td>{item.explanation}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <h3 style={{ marginTop: 16 }}>Observed events</h3>
              <JsonBlock value={report.observedEvents} />
            </div>
          )}
        </div>

        <div>
          <div className="card">
            <h3>Saved scenarios</h3>
            {!scenarios.length ? (
              <Empty>No saved scenarios for this principal.</Empty>
            ) : (
              <div className="scroll">
                <table>
                  <thead><tr><th>Name</th><th>Fault</th><th>Actions</th></tr></thead>
                  <tbody>
                    {scenarios.map((item) => (
                      <tr key={item.id}>
                        <td>
                          <div className="mono">{item.name}</div>
                          <div className="muted small">{item.description}</div>
                        </td>
                        <td className="mono small">{item.definition.faults?.[0]?.fault ?? 'NONE'}</td>
                        <td>
                          <button className="btn small" onClick={() => loadScenario(item)}>Load</button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>

          <div className="card">
            <h3>Execution history</h3>
            {!runs.length ? (
              <Empty>No scenario runs recorded yet.</Empty>
            ) : (
              <div className="scroll">
                <table className="clickable">
                  <thead><tr><th>Scenario</th><th>Verdict</th><th>Duration</th><th>Finished</th></tr></thead>
                  <tbody>
                    {runs.map((run) => (
                      <tr key={run.id} onClick={() => setReport(run.report)}>
                        <td className="mono">{run.scenarioName}</td>
                        <td><Badge status={run.verdict} /></td>
                        <td className="mono">{run.durationMillis} ms</td>
                        <td className="small">{timestamp(run.finishedAt)}</td>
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
