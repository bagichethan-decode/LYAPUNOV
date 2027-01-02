import type { ComposerEvent, ScenarioDefinition } from './types';

export interface ChaosFaultOption {
  value: string;
  label: string;
}

/**
 * Faults the scenario API accepts (backend ChaosFault enum, minus NONE).
 * Labels state plainly that these are application-level hooks: the broker and
 * database stay up, while the worker/consumer code path genuinely fails.
 */
export const CHAOS_FAULT_OPTIONS: ChaosFaultOption[] = [
  { value: 'BROKER_OUTAGE', label: 'BROKER_OUTAGE — broker-outage simulation (publisher fails before send)' },
  { value: 'DUPLICATE_DELIVERY', label: 'DUPLICATE_DELIVERY — same record delivered twice' },
  { value: 'POST_PUBLISH_CRASH', label: 'POST_PUBLISH_CRASH — worker killed after publish, before mark PUBLISHED' },
  { value: 'WORKER_CRASH', label: 'WORKER_CRASH — relay worker exits' },
  { value: 'CONSUMER_STALL', label: 'CONSUMER_STALL — consumer stops polling' },
  { value: 'SLOW_PUBLISH', label: 'SLOW_PUBLISH — publishing slowed' },
  { value: 'DATABASE_OUTAGE', label: 'DATABASE_OUTAGE — worker claim calls fail (application-level simulation)' },
];

export interface ChaosPreset {
  id: string;
  title: string;
  name: string;
  description: string;
  blurb: string;
  fault: string;
  faultDurationMillis: number;
  events: ComposerEvent[];
  assertions: string[];
  recoveryBudgetMs: number;
  waitTimeoutMillis: number;
}

const STANDARD_ASSERTIONS = [
  'all_events_published',
  'no_missing_events',
  'no_duplicate_database_effects',
  'no_dead_letters',
  'aggregate_sequence_preserved',
];

function orderEvents(aggregateId: string): ComposerEvent[] {
  return [
    {
      aggregateType: 'ORDER',
      aggregateId,
      eventType: 'ORDER_CREATED',
      payload: { orderId: aggregateId, amount: 1250, currency: 'INR' },
    },
    {
      aggregateType: 'ORDER',
      aggregateId,
      eventType: 'ORDER_PAID',
      payload: { orderId: aggregateId, amount: 1250, currency: 'INR' },
    },
    {
      aggregateType: 'ORDER',
      aggregateId,
      eventType: 'ORDER_SHIPPED',
      payload: { orderId: aggregateId, carrier: 'demo' },
    },
  ];
}

export const CHAOS_PRESETS: ChaosPreset[] = [
  {
    id: 'broker-timeout',
    title: 'Broker Timeout',
    name: 'Preset: broker timeout recovery',
    description:
      'Publisher fails before send while BROKER_OUTAGE is armed; the relay retries with backoff and recovers. The Kafka broker itself stays up — this is an application-level hook in KafkaEventPublisher.',
    blurb: 'Publishing fails for 3s, then retries recover. Expect every event published with exactly one business effect.',
    fault: 'BROKER_OUTAGE',
    faultDurationMillis: 3000,
    events: orderEvents('preset-broker-order'),
    assertions: [...STANDARD_ASSERTIONS],
    recoveryBudgetMs: 20000,
    waitTimeoutMillis: 20000,
  },
  {
    id: 'duplicate-delivery',
    title: 'Duplicate Delivery',
    name: 'Preset: duplicate delivery deduplication',
    description:
      'The consumer is made to deliver the same Kafka record twice; the transactional inbox absorbs the duplicate, so each event still produces exactly one business effect.',
    blurb: 'Same record delivered twice; inbox deduplication absorbs it. Expect one consumer_processed_events row per event.',
    fault: 'DUPLICATE_DELIVERY',
    faultDurationMillis: 3000,
    events: orderEvents('preset-duplicate-order'),
    assertions: [...STANDARD_ASSERTIONS],
    recoveryBudgetMs: 20000,
    waitTimeoutMillis: 20000,
  },
  {
    id: 'publish-window-kill',
    title: 'Worker Kill in Publish Window',
    name: 'Preset: worker kill after publish',
    description:
      'The relay is killed after Kafka acknowledges a record but before PostgreSQL marks it PUBLISHED. After the 30s claim lease expires, the restarted worker reclaims and republishes — at-least-once delivery, with the duplicate absorbed by the inbox.',
    blurb: 'Worker dies mid-batch after publish. Expect lease-gated reclaim, a duplicate Kafka copy, and still one business effect per event.',
    fault: 'POST_PUBLISH_CRASH',
    faultDurationMillis: 5000,
    events: orderEvents('preset-publish-window-order'),
    assertions: [...STANDARD_ASSERTIONS],
    recoveryBudgetMs: 60000,
    waitTimeoutMillis: 60000,
  },
  {
    id: 'consumer-stall',
    title: 'Consumer Stall',
    name: 'Preset: consumer stall and drain',
    description:
      'The inbox consumer stops polling while CONSUMER_STALL is armed; committed offsets pause, then polling resumes and the consumer drains the backlog with no missing or duplicated effects.',
    blurb: 'Polling pauses for 3s, then the consumer catches up. Expect delayed but complete, duplicate-free processing.',
    fault: 'CONSUMER_STALL',
    faultDurationMillis: 3000,
    events: orderEvents('preset-stall-order'),
    assertions: [...STANDARD_ASSERTIONS],
    recoveryBudgetMs: 25000,
    waitTimeoutMillis: 25000,
  },
  {
    id: 'poison-pill',
    title: 'Poison Pill → DLQ',
    name: 'Preset: poison pill dead-letter',
    description:
      'The first event is flagged poison=true, so the sample business work rejects it when LYAPUNOV_CONSUMER_DEMO_POISON=true (set in the demo Compose files; off by default, where it processes normally): retries exhaust into consumer_dead_letters, the offset commits, and later events still process. Expected FAIL on no_dead_letters/no_missing_events — then inspect or skip it in the Dead Letter Queue.',
    blurb: 'One event always fails processing and lands in the DLQ while the partition keeps flowing (needs LYAPUNOV_CONSUMER_DEMO_POISON=true). Expected FAIL report — check Dead Letter Queue.',
    fault: '',
    faultDurationMillis: 0,
    events: [
      {
        aggregateType: 'ORDER',
        aggregateId: 'preset-poison-order',
        eventType: 'ORDER_CREATED',
        payload: { orderId: 'preset-poison-order', poison: true },
      },
      {
        aggregateType: 'ORDER',
        aggregateId: 'preset-poison-order',
        eventType: 'ORDER_PAID',
        payload: { orderId: 'preset-poison-order', amount: 1250, currency: 'INR' },
      },
      {
        aggregateType: 'ORDER',
        aggregateId: 'preset-poison-order',
        eventType: 'ORDER_SHIPPED',
        payload: { orderId: 'preset-poison-order', carrier: 'demo' },
      },
    ],
    assertions: [...STANDARD_ASSERTIONS],
    recoveryBudgetMs: 60000,
    waitTimeoutMillis: 60000,
  },
];

export function presetDefinition(preset: ChaosPreset): ScenarioDefinition {
  const events = JSON.parse(JSON.stringify(preset.events)) as ComposerEvent[];
  const assertions = [...preset.assertions];
  if (preset.recoveryBudgetMs > 0) {
    assertions.push(`max_recovery_ms:${preset.recoveryBudgetMs}`);
  }
  return {
    events,
    faults: preset.fault
      ? [{ fault: preset.fault, durationMillis: preset.faultDurationMillis }]
      : [],
    assertions,
    waitTimeoutMillis: preset.waitTimeoutMillis,
  };
}
