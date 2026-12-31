import { describe, expect, it } from 'vitest';
import { parseSuiteYaml, serializeSuiteYaml } from './suiteYaml';
import type { ScenarioSuite } from './suiteYaml';

const SAMPLE_SUITE: ScenarioSuite = {
  name: 'broker-timeout-smoke',
  description: 'Publisher retries recover: expect one effect per event',
  events: [
    {
      aggregateType: 'ORDER',
      aggregateId: 'order-1',
      eventType: 'ORDER_CREATED',
      payload: { orderId: 'order-1', amount: 1250, note: 'paid: in full', tags: ['a', 'b'] },
    },
    {
      aggregateType: 'ORDER',
      aggregateId: 'order-1',
      eventType: 'ORDER_PAID',
      payload: { orderId: 'order-1', amount: 1250 },
    },
  ],
  faults: [{ fault: 'BROKER_OUTAGE', durationMillis: 3000 }],
  assertions: ['no_missing_events', 'no_duplicate_database_effects', 'max_recovery_ms:20000'],
  waitTimeoutMillis: 20000,
};

describe('suite YAML serializer/parser', () => {
  it('round-trips a suite through YAML', () => {
    const yaml = serializeSuiteYaml(SAMPLE_SUITE);
    const parsed = parseSuiteYaml(yaml);
    expect(parsed).toEqual(SAMPLE_SUITE);
  });

  it('quotes numeric-looking scalars so they stay strings', () => {
    const suite: ScenarioSuite = {
      name: '1234',
      events: [
        {
          aggregateType: 'ORDER',
          aggregateId: 'order-9',
          eventType: 'ORDER_CREATED',
          payload: {},
        },
      ],
    };
    const parsed = parseSuiteYaml(serializeSuiteYaml(suite));
    expect(parsed.name).toBe('1234');
    expect(typeof parsed.name).toBe('string');
  });

  it('parses JSON suites as well as YAML', () => {
    const parsed = parseSuiteYaml(JSON.stringify(SAMPLE_SUITE));
    expect(parsed.name).toBe('broker-timeout-smoke');
    expect(parsed.events).toHaveLength(2);
    expect(parsed.faults?.[0]?.fault).toBe('BROKER_OUTAGE');
  });

  it('rejects unknown top-level keys', () => {
    expect(() => parseSuiteYaml('assertation:\n  - no_missing_events\n')).toThrow(/Unknown suite key/);
  });

  it('rejects suites without events', () => {
    expect(() => parseSuiteYaml('name: empty-suite\n')).toThrow(/events/);
  });

  it('rejects more than one fault', () => {
    const yaml = [
      'events:',
      '  - aggregateType: ORDER',
      '    aggregateId: order-1',
      '    eventType: ORDER_CREATED',
      '    payload: {}',
      'faults:',
      '  - fault: BROKER_OUTAGE',
      '    durationMillis: 1000',
      '  - fault: WORKER_CRASH',
      '    durationMillis: 1000',
      '',
    ].join('\n');
    expect(() => parseSuiteYaml(yaml)).toThrow(/at most one fault/);
  });
});
