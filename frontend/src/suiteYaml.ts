import type { ComposerEvent } from './types';

export interface ScenarioSuite {
  name?: string;
  description?: string;
  events: ComposerEvent[];
  faults?: Array<{ fault: string; durationMillis: number }>;
  assertions?: string[];
  waitTimeoutMillis?: number;
}

const PLAIN_SCALAR = /^[A-Za-z0-9][A-Za-z0-9 _.:/-]*$/;
const NON_STRING_SCALARS = /^(true|false|null|~)$/i;

function yamlScalar(value: string): string {
  if (PLAIN_SCALAR.test(value) && !NON_STRING_SCALARS.test(value) && !/^-?\d/.test(value)) {
    return value;
  }
  return JSON.stringify(value);
}

/**
 * Serializes a scenario suite to the documented `lyapunov-suite.yaml` subset:
 * block mappings/lists with plain or double-quoted scalars, and event payloads
 * in JSON flow style (valid YAML). The Java CLI parses this format with a full
 * YAML parser; the frontend parser below handles this subset plus JSON.
 */
export function serializeSuiteYaml(suite: ScenarioSuite): string {
  const lines: string[] = [];
  if (suite.name !== undefined) {
    lines.push(`name: ${yamlScalar(suite.name)}`);
  }
  if (suite.description !== undefined) {
    lines.push(`description: ${yamlScalar(suite.description)}`);
  }
  lines.push('events:');
  for (const event of suite.events) {
    lines.push(`  - aggregateType: ${yamlScalar(event.aggregateType)}`);
    lines.push(`    aggregateId: ${yamlScalar(event.aggregateId)}`);
    lines.push(`    eventType: ${yamlScalar(event.eventType)}`);
    lines.push(`    payload: ${JSON.stringify(event.payload ?? {})}`);
  }
  if (suite.faults && suite.faults.length > 0) {
    lines.push('faults:');
    for (const fault of suite.faults) {
      lines.push(`  - fault: ${yamlScalar(fault.fault)}`);
      lines.push(`    durationMillis: ${fault.durationMillis}`);
    }
  }
  if (suite.assertions && suite.assertions.length > 0) {
    lines.push('assertions:');
    for (const assertion of suite.assertions) {
      lines.push(`  - ${yamlScalar(assertion)}`);
    }
  }
  if (suite.waitTimeoutMillis !== undefined) {
    lines.push(`waitTimeoutMillis: ${suite.waitTimeoutMillis}`);
  }
  return `${lines.join('\n')}\n`;
}

type SuiteRecord = Record<string, unknown>;

function parseYamlScalar(text: string): unknown {
  const trimmed = text.trim();
  if (trimmed.startsWith('{') || trimmed.startsWith('[') || trimmed.startsWith('"')) {
    return JSON.parse(trimmed) as unknown;
  }
  if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length >= 2) {
    return trimmed.slice(1, -1).replace(/''/g, "'");
  }
  if (/^-?\d+$/.test(trimmed)) {
    return Number.parseInt(trimmed, 10);
  }
  if (/^-?\d+\.\d+$/.test(trimmed)) {
    return Number.parseFloat(trimmed);
  }
  if (trimmed === 'true') return true;
  if (trimmed === 'false') return false;
  if (trimmed === 'null' || trimmed === '~') return null;
  return trimmed;
}

function parseKeyValue(content: string): [string, string] {
  const match = /^([^:\s][^:]*):\s?(.*)$/.exec(content);
  if (!match) {
    throw new Error(`Unsupported YAML line: ${content}`);
  }
  return [match[1]!.trim(), match[2] ?? ''];
}

function isRecord(value: unknown): value is SuiteRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function toSuite(partial: {
  name?: unknown;
  description?: unknown;
  events?: unknown;
  faults?: unknown;
  assertions?: unknown;
  waitTimeoutMillis?: unknown;
}): ScenarioSuite {
  if (!Array.isArray(partial.events) || partial.events.length === 0 || partial.events.length > 50) {
    throw new Error('Suite must define events (1 to 50 items)');
  }
  const events = partial.events.map((item, index) => {
    if (!isRecord(item)) {
      throw new Error(`events[${index}] must be a mapping`);
    }
    const aggregateType = item.aggregateType;
    const aggregateId = item.aggregateId;
    const eventType = item.eventType;
    if (
      typeof aggregateType !== 'string' || !aggregateType.trim()
      || typeof aggregateId !== 'string' || !aggregateId.trim()
      || typeof eventType !== 'string' || !eventType.trim()
      || item.payload === undefined
    ) {
      throw new Error(
        `events[${index}] requires aggregateType, aggregateId, eventType and payload`
      );
    }
    return {
      aggregateType,
      aggregateId,
      eventType,
      payload: item.payload,
    } as ComposerEvent;
  });

  let faults: ScenarioSuite['faults'];
  if (partial.faults !== undefined) {
    if (!Array.isArray(partial.faults) || partial.faults.length > 1) {
      throw new Error('Suite faults must be an array with at most one fault');
    }
    faults = partial.faults.map((item, index) => {
      if (!isRecord(item) || typeof item.fault !== 'string' || !item.fault.trim()) {
        throw new Error(`faults[${index}] requires a fault name`);
      }
      const durationMillis = Number(item.durationMillis);
      if (!Number.isInteger(durationMillis) || durationMillis < 1) {
        throw new Error(`faults[${index}].durationMillis must be a positive integer`);
      }
      return { fault: item.fault, durationMillis };
    });
  }

  let assertions: string[] | undefined;
  if (partial.assertions !== undefined) {
    if (!Array.isArray(partial.assertions) || partial.assertions.some((a) => typeof a !== 'string')) {
      throw new Error('Suite assertions must be an array of strings');
    }
    assertions = partial.assertions as string[];
  }

  let waitTimeoutMillis: number | undefined;
  if (partial.waitTimeoutMillis !== undefined) {
    waitTimeoutMillis = Number(partial.waitTimeoutMillis);
    if (!Number.isInteger(waitTimeoutMillis) || waitTimeoutMillis < 100 || waitTimeoutMillis > 60000) {
      throw new Error('Suite waitTimeoutMillis must be between 100 and 60000');
    }
  }

  const suite: ScenarioSuite = { events };
  if (typeof partial.name === 'string' && partial.name.trim()) {
    suite.name = partial.name;
  }
  if (typeof partial.description === 'string') {
    suite.description = partial.description;
  }
  if (faults !== undefined) suite.faults = faults;
  if (assertions !== undefined) suite.assertions = assertions;
  if (waitTimeoutMillis !== undefined) suite.waitTimeoutMillis = waitTimeoutMillis;
  return suite;
}

/**
 * Parses the documented suite subset (and JSON, which is valid YAML flow
 * style at the top level). Hand-written suites with deeper YAML features
 * (anchors, block scalars, nested block payloads) should use JSON flow style
 * for payloads or the Java CLI, which parses full YAML.
 */
export function parseSuiteYaml(text: string): ScenarioSuite {
  const trimmed = text.trim();
  if (!trimmed) {
    throw new Error('Suite file is empty');
  }
  if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
    const parsed = JSON.parse(trimmed) as unknown;
    if (!isRecord(parsed)) {
      throw new Error('Suite must be a mapping');
    }
    return toSuite(parsed);
  }

  const partial: Record<string, unknown> = {};
  let listKey: 'events' | 'faults' | 'assertions' | null = null;
  let currentItem: SuiteRecord | null = null;

  const flushItem = () => {
    if (currentItem && listKey && listKey !== 'assertions') {
      const list = (partial[listKey] as SuiteRecord[] | undefined) ?? [];
      list.push(currentItem);
      partial[listKey] = list;
    }
    currentItem = null;
  };

  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trimEnd();
    if (!line.trim() || line.trim().startsWith('#')) {
      continue;
    }
    const indent = line.length - line.trimStart().length;
    const content = line.trim();
    if (indent === 0) {
      flushItem();
      listKey = null;
      const [key, rest] = parseKeyValue(content);
      if (key === 'events' || key === 'faults' || key === 'assertions') {
        if (rest.startsWith('[')) {
          partial[key] = JSON.parse(rest) as unknown;
        } else {
          listKey = key;
          partial[key] = key === 'assertions' ? [] : partial[key] ?? [];
        }
      } else if (key === 'name' || key === 'description') {
        partial[key] = parseYamlScalar(rest);
      } else if (key === 'waitTimeoutMillis') {
        partial.waitTimeoutMillis = parseYamlScalar(rest);
      } else {
        throw new Error(`Unknown suite key: ${key}`);
      }
      continue;
    }
    if (listKey === 'assertions') {
      if (!content.startsWith('- ')) {
        throw new Error(`Unsupported YAML line: ${content}`);
      }
      (partial.assertions as unknown[]).push(parseYamlScalar(content.slice(2)));
      continue;
    }
    if (listKey === 'events' || listKey === 'faults') {
      if (content.startsWith('- ')) {
        flushItem();
        currentItem = {};
        const itemContent = content.slice(2).trim();
        if (itemContent) {
          const [itemKey, itemRest] = parseKeyValue(itemContent);
          currentItem[itemKey] = parseYamlScalar(itemRest);
        }
      } else {
        if (!currentItem) {
          throw new Error(`Unsupported YAML line: ${content}`);
        }
        const [itemKey, itemRest] = parseKeyValue(content);
        currentItem[itemKey] = parseYamlScalar(itemRest);
      }
      continue;
    }
    throw new Error(`Unsupported YAML line: ${content}`);
  }
  flushItem();
  return toSuite(partial);
}
