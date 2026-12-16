import {
  CENTRALIZED_LOG_DEFAULT_VALUES,
  CENTRALIZED_LOG_LEVEL_ALL,
  CentralizedLogLevel,
  formatCentralizedLogLevelLabel,
  isCentralizedLogLevelAllOption,
  normalizeCentralizedLogLevel,
  resolveCentralizedLogLevelSelection
} from './centralized-log.model';

describe('centralized-log.model', () => {
  it('should default component to mgr', () => {
    expect(CENTRALIZED_LOG_DEFAULT_VALUES.component).toBe('mgr');
  });

  it('should normalize API and UI level spellings', () => {
    expect(normalizeCentralizedLogLevel('ERR')).toBe(CentralizedLogLevel.Error);
    expect(normalizeCentralizedLogLevel('error')).toBe(CentralizedLogLevel.Error);
    expect(normalizeCentralizedLogLevel('[WRN]')).toBe(CentralizedLogLevel.Warning);
    expect(normalizeCentralizedLogLevel('WARN')).toBe(CentralizedLogLevel.Warning);
    expect(normalizeCentralizedLogLevel('INFO')).toBe(CentralizedLogLevel.Info);
    expect(normalizeCentralizedLogLevel('dbg')).toBe(CentralizedLogLevel.Debug);
    expect(normalizeCentralizedLogLevel('unknown')).toBeNull();
  });

  it('should format canonical levels for the dropdown', () => {
    expect(formatCentralizedLogLevelLabel(CentralizedLogLevel.Error)).toBe('ERR');
    expect(formatCentralizedLogLevelLabel(CentralizedLogLevel.Warning)).toBe('WARN');
    expect(formatCentralizedLogLevelLabel(CentralizedLogLevel.Info)).toBe('INFO');
    expect(formatCentralizedLogLevelLabel(CentralizedLogLevel.Debug)).toBe('DEBUG');
  });

  it('should resolve ComboBox selections even when value is stripped', () => {
    expect(resolveCentralizedLogLevelSelection({ content: 'ERR' })).toBe(
      CentralizedLogLevel.Error
    );
    expect(
      resolveCentralizedLogLevelSelection({ content: 'All', value: CENTRALIZED_LOG_LEVEL_ALL })
    ).toBeNull();
    expect(isCentralizedLogLevelAllOption({ content: 'All', value: 'all' })).toBe(true);
  });
});
