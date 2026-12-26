import type { ApiErrorShape, ApiResult } from './types';

export class ApiRequestError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly correlationId: string | null
  ) {
    super(message);
    this.name = 'ApiRequestError';
  }
}

export function generateKey(prefix = ''): string {
  const uuid = crypto.randomUUID();
  return prefix ? `${prefix}-${uuid}` : uuid;
}

export function parseJsonPayload(text: string): unknown {
  const trimmed = text.trim();
  if (!trimmed) {
    throw new Error('Payload must not be empty');
  }
  const parsed: unknown = JSON.parse(trimmed);
  if (parsed === null || typeof parsed !== 'object') {
    throw new Error('Payload must be a JSON object or array');
  }
  return parsed;
}

export function formatJson(value: unknown): string {
  return JSON.stringify(value, null, 2);
}

export interface RequestOptions {
  baseUrl: string;
  token: string;
  method?: string;
  path: string;
  body?: unknown;
  idempotencyKey?: string;
  correlationId?: string;
}

export async function apiRequest<T>(options: RequestOptions): Promise<ApiResult<T>> {
  const {
    baseUrl,
    token,
    method = 'GET',
    path,
    body,
    idempotencyKey,
    correlationId,
  } = options;

  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
    'X-Correlation-Id': correlationId || generateKey('ui'),
  };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  if (idempotencyKey) {
    headers['Idempotency-Key'] = idempotencyKey;
  }

  const response = await fetch(`${baseUrl.replace(/\/$/, '')}${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });

  const text = await response.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { message: text };
    }
  }

  const responseCorrelation = response.headers.get('X-Correlation-Id');
  const replayed = response.headers.get('Idempotency-Replayed');

  if (!response.ok) {
    const errorBody = (data ?? {}) as ApiErrorShape;
    throw new ApiRequestError(
      response.status,
      errorBody.error || `HTTP_${response.status}`,
      errorBody.message || response.statusText || 'Request failed',
      responseCorrelation
    );
  }

  return {
    status: response.status,
    data: data as T,
    correlationId: responseCorrelation,
    idempotencyReplayed: replayed,
  };
}
