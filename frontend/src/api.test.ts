import { describe, expect, it } from 'vitest';
import { formatJson, generateKey, parseJsonPayload } from './api';

describe('workbench client helpers', () => {
  it('generates unique prefixed keys for idempotency and correlation', () => {
    const first = generateKey('compose');
    const second = generateKey('compose');
    expect(first).toMatch(/^compose-[0-9a-f-]{36}$/);
    expect(first).not.toEqual(second);
  });

  it('parses JSON object and array payloads', () => {
    expect(parseJsonPayload('{"amount":1250}')).toEqual({ amount: 1250 });
    expect(parseJsonPayload('[{"eventType":"ORDER_CREATED"}]')).toHaveLength(1);
  });

  it('rejects empty and scalar payloads', () => {
    expect(() => parseJsonPayload('   ')).toThrow(/empty/);
    expect(() => parseJsonPayload('42')).toThrow(/JSON object or array/);
    expect(() => parseJsonPayload('{bad json')).toThrow();
  });

  it('round-trips formatted JSON', () => {
    const value = { aggregateType: 'ORDER', payload: { items: [1, 2] } };
    expect(parseJsonPayload(formatJson(value))).toEqual(value);
  });
});
