import { describe, expect, it } from 'vitest';
import {
  CHAOS_FAULT_OPTIONS,
  CHAOS_PRESETS,
  presetDefinition,
} from './chaosPresets';

// Mirror of the backend ChaosFault enum (minus NONE). The scenario API rejects
// unknown fault names, so presets and dropdown options must stay within it.
const BACKEND_FAULTS = new Set([
  'BROKER_OUTAGE',
  'DATABASE_OUTAGE',
  'WORKER_CRASH',
  'CONSUMER_STALL',
  'SLOW_PUBLISH',
  'POST_PUBLISH_CRASH',
  'DUPLICATE_DELIVERY',
]);

const BACKEND_ASSERTIONS = new Set([
  'all_events_published',
  'no_missing_events',
  'no_duplicate_database_effects',
  'no_dead_letters',
  'aggregate_sequence_preserved',
]);

describe('chaos presets', () => {
  it('offers five presets with unique ids', () => {
    expect(CHAOS_PRESETS).toHaveLength(5);
    expect(new Set(CHAOS_PRESETS.map((preset) => preset.id)).size).toBe(5);
  });

  it('poison pill preset poisons only the first event and arms no fault', () => {
    const preset = CHAOS_PRESETS.find((item) => item.id === 'poison-pill');
    expect(preset).toBeDefined();
    const definition = presetDefinition(preset!);
    expect(definition.faults).toEqual([]);
    expect(definition.events[0]?.payload).toMatchObject({ poison: true });
    expect(definition.events[1]?.payload).not.toMatchObject({ poison: true });
    expect(definition.events[2]?.payload).not.toMatchObject({ poison: true });
  });

  it('uses only backend-supported faults in presets and dropdown options', () => {
    for (const preset of CHAOS_PRESETS) {
      if (preset.fault) {
        expect(BACKEND_FAULTS.has(preset.fault), preset.id).toBe(true);
      }
    }
    for (const option of CHAOS_FAULT_OPTIONS) {
      expect(BACKEND_FAULTS.has(option.value), option.value).toBe(true);
    }
    expect(CHAOS_FAULT_OPTIONS.map((option) => option.value)).not.toContain('KAFKA_LAG');
  });

  it('builds definitions within backend validation bounds', () => {
    for (const preset of CHAOS_PRESETS) {
      const definition = presetDefinition(preset);
      expect(definition.events.length).toBeGreaterThanOrEqual(1);
      expect(definition.events.length).toBeLessThanOrEqual(50);
      for (const event of definition.events) {
        expect(event.aggregateType.trim()).not.toBe('');
      }
      if (preset.fault) {
        expect(definition.faults).toHaveLength(1);
        expect(definition.faults?.[0]?.fault).toBe(preset.fault);
        expect(definition.faults?.[0]?.durationMillis).toBeGreaterThanOrEqual(1);
        expect(definition.faults?.[0]?.durationMillis).toBeLessThanOrEqual(3_600_000);
      } else {
        expect(definition.faults).toEqual([]);
      }
      expect(definition.waitTimeoutMillis).toBeGreaterThanOrEqual(100);
      expect(definition.waitTimeoutMillis).toBeLessThanOrEqual(60_000);
      for (const assertion of definition.assertions ?? []) {
        if (assertion.startsWith('max_recovery_ms:')) {
          const budget = Number(assertion.split(':')[1]);
          expect(Number.isInteger(budget)).toBe(true);
          expect(budget).toBeGreaterThanOrEqual(1);
          expect(budget).toBeLessThanOrEqual(60_000);
        } else {
          expect(BACKEND_ASSERTIONS.has(assertion), assertion).toBe(true);
        }
      }
    }
  });

  it('returns deep copies that cannot mutate the preset templates', () => {
    const preset = CHAOS_PRESETS[0]!;
    const definition = presetDefinition(preset);
    const firstEvent = definition.events[0] as { payload: { amount: number } };
    firstEvent.payload.amount = -1;
    definition.assertions?.push('bogus_assertion');

    const fresh = presetDefinition(preset);
    expect((fresh.events[0]!.payload as { amount: number }).amount).not.toBe(-1);
    expect(fresh.assertions).not.toContain('bogus_assertion');
  });
});
