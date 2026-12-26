import type { ReactNode } from 'react';

export function Badge({ status }: { status: string }) {
  return <span className={`badge ${status.toUpperCase()}`}>{status}</span>;
}

export function ErrorNotice({ message }: { message: string | null }) {
  if (!message) return null;
  return <div className="notice error" role="alert">{message}</div>;
}

export function SuccessNotice({ message }: { message: string | null }) {
  if (!message) return null;
  return <div className="notice success" role="status">{message}</div>;
}

export function JsonBlock({ value }: { value: unknown }) {
  return <pre className="pre">{JSON.stringify(value, null, 2)}</pre>;
}

export function Empty({ children }: { children: ReactNode }) {
  return <p className="muted small">{children}</p>;
}

export function shortId(id: string | null | undefined, len = 8): string {
  if (!id) return '—';
  return id.length > len ? `${id.slice(0, len)}…` : id;
}

export function timestamp(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}
