import { ListItem } from 'carbon-components-angular';

/**
 * Canonical log levels used for filtering and table display.
 * API / UI spellings (ERR, error, err, WARN, warning, ...) map onto these.
 */
export enum CentralizedLogLevel {
  Debug = 'debug',
  Info = 'info',
  Warning = 'warning',
  Error = 'error'
}

/** Short labels shown in the Level ComboBox. */
export const CENTRALIZED_LOG_LEVEL_LABELS: Record<CentralizedLogLevel, string> = {
  [CentralizedLogLevel.Debug]: 'DEBUG',
  [CentralizedLogLevel.Info]: 'INFO',
  [CentralizedLogLevel.Warning]: 'WARN',
  [CentralizedLogLevel.Error]: 'ERR'
};

/** Fallback level options when Loki has not yet advertised a `level` label. */
export const CENTRALIZED_LOG_DEFAULT_LEVELS: CentralizedLogLevel[] = [
  CentralizedLogLevel.Debug,
  CentralizedLogLevel.Info,
  CentralizedLogLevel.Warning,
  CentralizedLogLevel.Error
];

/** Sentinel used by the Level dropdown "All" option. */
export const CENTRALIZED_LOG_LEVEL_ALL = 'all';

/** Default query_range selectors when the user has not chosen filters. */
export const CENTRALIZED_LOG_DEFAULT_VALUES: Readonly<Record<string, string>> = {
  component: 'mgr'
};

export type CentralizedLogRow = {
  timestamp: number | string;
  /** Original Loki log line. Never truncated or otherwise mutated. */
  message: string;
  level: string;
  host: string;
  component: string;
  serviceInstance: string;
};

export type CentralizedLogFilterItem = ListItem & {
  content: string;
  /**
   * Canonical value used for filtering / queries.
   * For levels this is the normalized form (error|warning|info|debug).
   * For component / service instance this matches `content`.
   */
  value?: string;
  selected?: boolean;
};

export type CentralizedLogFiltersState = {
  component: string;
  serviceInstance: string | null;
  level: string | null;
};

/**
 * Normalize stream / dropdown level labels to a {@link CentralizedLogLevel}.
 * Accepts common Alloy/Loki spellings and UI short labels (ERR, WARN, ...).
 */
export function normalizeCentralizedLogLevel(
  value?: string | null
): CentralizedLogLevel | null {
  if (!value) {
    return null;
  }
  const normalized = value
    .trim()
    .toLowerCase()
    .replace(/^\[|\]$/g, '');
  switch (normalized) {
    case 'dbg':
    case 'debug':
      return CentralizedLogLevel.Debug;
    case 'inf':
    case 'info':
      return CentralizedLogLevel.Info;
    case 'wrn':
    case 'warn':
    case 'warning':
      return CentralizedLogLevel.Warning;
    case 'err':
    case 'error':
      return CentralizedLogLevel.Error;
    default:
      return null;
  }
}

/** Display-friendly level label: error -> ERR, warning -> WARN, etc. */
export function formatCentralizedLogLevelLabel(level: string): string {
  const canonical = normalizeCentralizedLogLevel(level);
  if (canonical) {
    return CENTRALIZED_LOG_LEVEL_LABELS[canonical];
  }
  return (level || '').toUpperCase();
}

export function isCentralizedLogLevelAllOption(
  item: CentralizedLogFilterItem | null
): boolean {
  if (!item) {
    return true;
  }
  const raw = (item.value || item.content || '').toString().trim().toLowerCase();
  return raw === CENTRALIZED_LOG_LEVEL_ALL || raw === 'all';
}

/**
 * Resolve a ComboBox selection to a canonical level.
 * Prefers explicit item.value, then falls back to content, so Carbon stripping
 * custom fields still matches ERR/WARN/INFO/DEBUG labels.
 */
export function resolveCentralizedLogLevelSelection(
  item: CentralizedLogFilterItem | null
): CentralizedLogLevel | null {
  if (!item || isCentralizedLogLevelAllOption(item)) {
    return null;
  }
  return (
    normalizeCentralizedLogLevel(item.value) ||
    normalizeCentralizedLogLevel(item.content) ||
    null
  );
}
