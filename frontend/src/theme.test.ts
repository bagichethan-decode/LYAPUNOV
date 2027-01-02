import { describe, expect, it } from 'vitest';
import { nextTheme, parseTheme, storedTheme } from './theme';

describe('workbench theme', () => {
  it('defaults to dark and only accepts explicit light', () => {
    expect(parseTheme(null)).toBe('dark');
    expect(parseTheme(undefined)).toBe('dark');
    expect(parseTheme('dark')).toBe('dark');
    expect(parseTheme('light')).toBe('light');
    expect(parseTheme('blue')).toBe('dark');
  });

  it('toggles between dark and light', () => {
    expect(nextTheme('dark')).toBe('light');
    expect(nextTheme('light')).toBe('dark');
  });

  it('reads the stored theme and tolerates storage failures', () => {
    expect(storedTheme({ getItem: () => 'light' })).toBe('light');
    expect(storedTheme({ getItem: () => null })).toBe('dark');
    expect(
      storedTheme({
        getItem: () => {
          throw new Error('denied');
        },
      })
    ).toBe('dark');
  });
});
