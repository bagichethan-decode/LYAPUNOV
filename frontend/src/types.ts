export interface Session {
  baseUrl: string;
  token: string;
}

export interface ApiErrorShape {
  error?: string;
  message?: string;
}

export interface ApiResult<T> {
  status: number;
  data: T;
  correlationId: string | null;
  idempotencyReplayed: string | null;
}

export interface OutboxEvent {
  id: string;
  aggregateType: string;
  aggregateId: string;
  sequenceNumber: number;
  eventType: string;
  payload: unknown;
  status: string;
  retryCount: number;
  claimedBy: string | null;
  claimToken: string | null;
  leaseExpiresAt: string | null;
  createdAt: string;
  updatedAt: string;
  correlationId: string | null;
}

export interface Dashboard {
  queue: {
    pending: number;
    claimed: number;
    published: number;
    dead: number;
    skipped: number;
    retriesDue: number;
    expiredClaims: number;
    oldestPendingAt: string | null;
    snapshotAt: string;
  };
  activeWorkers: number;
  staleWorkers: number;
  deadLetters: {
    outboxDead: number;
    consumerOpen: number;
  };
  activeChaos: {
    fault: string | null;
    requestedBy?: string;
    expiresAt?: string;
  };
  recentEvents: OutboxEvent[];
}

export interface TimelineStage {
  stage: string;
  reached: boolean;
  occurredAt: string | null;
  details: string | null;
}

export interface EventInspection {
  event: OutboxEvent;
  timeline: TimelineStage[];
  history: Array<Record<string, unknown>>;
  consumerInbox: Array<Record<string, unknown>>;
  consumerProcessing: Array<Record<string, unknown>>;
  deadLetters: Array<Record<string, unknown>>;
  correlatedEvents: Array<Record<string, unknown>>;
  deliveryGuarantee: {
    deliveryModel: string;
    explanation: string;
    correlationId: string | null;
    outboxRecorded: boolean;
    inboxConsumerCount: number;
    businessEffectCount: number;
    duplicateBusinessEffects: number;
    inboxDeduplicationObserved: boolean;
    aggregateSequence: number;
  };
  diagnosis: {
    status: string;
    reason: string;
    suggestedInvestigation: string[];
    lastFailure: Record<string, unknown> | null;
  };
}

export interface ComposerEvent {
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  payload: unknown;
}

export interface Collection {
  id: string;
  name: string;
  description: string;
  events: ComposerEvent[];
  createdAt: string;
  updatedAt: string;
}

export interface ScenarioDefinition {
  events: ComposerEvent[];
  faults?: Array<{ fault: string; durationMillis: number }>;
  assertions?: string[];
  waitTimeoutMillis?: number;
}

export interface Scenario {
  id: string;
  name: string;
  description: string;
  definition: ScenarioDefinition;
  createdAt: string;
  updatedAt: string;
}

export interface ScenarioReport {
  runId?: string;
  scenarioName: string;
  scenarioId?: string;
  correlationId: string;
  verdict: 'PASS' | 'FAIL';
  events: ComposerEvent[];
  faults: Array<{ fault: string; durationMillis: number }>;
  requestedAssertions: string[];
  assertions: Array<{ assertion: string; passed: boolean; explanation: string }>;
  metrics: {
    enqueuedCount: number;
    publishedCount: number;
    pendingCount: number;
    terminalFailureCount: number;
    durationMillis: number;
    drainRateEventsPerSecond: number;
    faultInjected: { fault: string; durationMillis: number } | null;
  };
  observedEvents: OutboxEvent[];
}

export interface ScenarioRun {
  id: string;
  scenarioId: string | null;
  scenarioName: string;
  correlationId: string;
  verdict: string;
  durationMillis: number;
  report: ScenarioReport;
  startedAt: string;
  finishedAt: string;
}

export interface DeadLetter {
  id: number;
  consumerName: string;
  topic: string;
  partitionId: number;
  messageOffset: number;
  recordKey: string | null;
  recordValue: string | null;
  recordHeaders: unknown;
  errorType: string;
  errorMessage: string | null;
  attempts: number;
  status: 'OPEN' | 'REPLAYED' | 'SKIPPED';
  resolutionOperator: string | null;
  resolutionReason: string | null;
  createdAt: string;
}
