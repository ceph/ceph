import { TestBed } from '@angular/core/testing';

import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableColumnFilter } from '~/app/shared/models/cd-table-column-filter';
import { TABLE_URL_MAX_VALUE_LENGTH, TableUrlSyncService } from './table-url-sync.service';

describe('TableUrlSyncService', () => {
  let service: TableUrlSyncService;

  const statusColumn: CdTableColumn = {
    name: 'Status',
    prop: 'collectedStates',
    filterQueryParam: 'status',
    filterAlias: 'state'
  };
  const hostColumn: CdTableColumn = { name: 'Host', prop: 'host.name', filterQueryParam: 'host' };
  const deviceClassColumn: CdTableColumn = {
    name: 'Device class',
    prop: 'tree.device_class',
    filterQueryParam: 'device_class'
  };
  const plainColumn: CdTableColumn = { name: 'ID', prop: 'id' };
  const columns = [statusColumn, hostColumn, deviceClassColumn, plainColumn];

  const filter = (column: CdTableColumn, raw?: string): CdTableColumnFilter => ({
    column,
    options: [],
    value: raw === undefined ? undefined : { raw, formatted: raw }
  });

  beforeEach(() => {
    TestBed.configureTestingModule({});
    service = TestBed.inject(TableUrlSyncService);
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  describe('parseParams', () => {
    it('should return an empty state for empty params', () => {
      expect(service.parseParams({}, columns)).toEqual({ columnFilters: {}, customFilters: [] });
    });

    it('should return an empty state for invalid params', () => {
      expect(service.parseParams(null, columns)).toEqual({
        columnFilters: {},
        customFilters: []
      });
      expect(service.parseParams(undefined, columns)).toEqual({
        columnFilters: {},
        customFilters: []
      });
    });

    it('should parse search and column filters using filterQueryParam', () => {
      const state = service.parseParams(
        { status: 'down', host: 'node-1', search: 'osd.2' },
        columns
      );
      expect(state.search).toBe('osd.2');
      expect(state.columnFilters).toEqual({ Status: 'down', Host: 'node-1' });
    });

    it('should fall back to prop when filterQueryParam is not set', () => {
      expect(service.parseParams({ id: '1' }, columns).columnFilters).toEqual({ ID: '1' });
    });

    it('should resolve aliases', () => {
      expect(service.parseParams({ state: 'out' }, columns).columnFilters).toEqual({
        Status: 'out'
      });
    });

    it('should prefer the primary query parameter over aliases', () => {
      expect(service.parseParams({ state: 'out', status: 'down' }, columns).columnFilters).toEqual({
        Status: 'down'
      });
    });

    it('should support multiple aliases', () => {
      const column: CdTableColumn = { name: 'A', filterQueryParam: 'a', filterAlias: ['b', 'c'] };
      expect(service.parseParams({ c: 'x' }, [column]).columnFilters).toEqual({ A: 'x' });
    });

    it('should combine several filters', () => {
      const state = service.parseParams(
        { status: 'down', host: 'node-1', device_class: 'ssd', id: '3', search: 'foo' },
        columns
      );
      expect(state.columnFilters).toEqual({
        Status: 'down',
        Host: 'node-1',
        'Device class': 'ssd',
        ID: '3'
      });
      expect(state.search).toBe('foo');
    });

    it('should ignore empty and whitespace-only values', () => {
      const state = service.parseParams({ status: '', host: '   ', search: ' ' }, columns);
      expect(state).toEqual({ columnFilters: {}, customFilters: [] });
    });

    it('should trim values and remove control characters', () => {
      const state = service.parseParams({ host: '  node\u0000-1\n ' }, columns);
      expect(state.columnFilters['Host']).toBe('node-1');
    });

    it('should limit the value length', () => {
      const state = service.parseParams({ search: 'a'.repeat(1000) }, columns);
      expect(state.search.length).toBe(TABLE_URL_MAX_VALUE_LENGTH);
    });

    it('should use the first valid value of repeated parameters for column filters', () => {
      const state = service.parseParams({ status: ['', 'down', 'up'] }, columns);
      expect(state.columnFilters['Status']).toBe('down');
    });

    it('should ignore non-string values', () => {
      const state = service.parseParams({ status: { a: 1 }, host: true, search: [{}] }, columns);
      expect(state).toEqual({ columnFilters: {}, customFilters: [] });
    });

    it('should accept numeric values', () => {
      expect(service.parseParams({ id: 7 }, columns).columnFilters).toEqual({ ID: '7' });
    });

    it('should ignore unknown params unless custom filters are allowed', () => {
      const state = service.parseParams({ foo: 'bar' }, columns);
      expect(state.customFilters).toEqual([]);
    });

    it('should parse unknown params as custom filters when allowed', () => {
      const state = service.parseParams({ foo: 'bar', host: 'node-1', tab: 'x' }, columns, {
        allowCustomFilters: true,
        ignoredParams: ['tab']
      });
      expect(state.customFilters).toEqual([{ key: 'foo', value: 'bar' }]);
      expect(state.columnFilters).toEqual({ Host: 'node-1' });
    });

    it('should parse repeated custom params as multiple custom filters', () => {
      const state = service.parseParams({ foo: ['a', 'b', ''] }, columns, {
        allowCustomFilters: true
      });
      expect(state.customFilters).toEqual([
        { key: 'foo', value: 'a' },
        { key: 'foo', value: 'b' }
      ]);
    });

    it('should not treat aliases as custom filters', () => {
      const state = service.parseParams({ state: 'out' }, columns, { allowCustomFilters: true });
      expect(state.customFilters).toEqual([]);
    });
  });

  describe('matchOption', () => {
    const options = [
      { raw: 'down', formatted: 'Down' },
      { raw: 'up', formatted: 'Up' }
    ];

    it('should match raw value exactly', () => {
      expect(service.matchOption('up', options)).toBe(options[1]);
    });

    it('should match case-insensitively on raw and formatted', () => {
      expect(service.matchOption('DOWN', options)).toBe(options[0]);
      expect(service.matchOption('Up', options)).toBe(options[1]);
    });

    it('should return undefined when there is no match or input', () => {
      expect(service.matchOption('out', options)).toBeUndefined();
      expect(service.matchOption(undefined, options)).toBeUndefined();
      expect(service.matchOption('up', undefined)).toBeUndefined();
    });
  });

  describe('buildQueryParams', () => {
    it('should clear all managed params for an empty state', () => {
      expect(service.buildQueryParams({}, columns)).toEqual({
        search: null,
        status: null,
        state: null,
        host: null,
        device_class: null,
        id: null
      });
    });

    it('should serialize search and active column filters', () => {
      const params = service.buildQueryParams(
        {
          search: 'osd.2',
          columnFilters: [
            filter(statusColumn, 'down'),
            filter(hostColumn, 'node-1'),
            filter(deviceClassColumn)
          ]
        },
        columns
      );
      expect(params['search']).toBe('osd.2');
      expect(params['status']).toBe('down');
      expect(params['host']).toBe('node-1');
      expect(params['device_class']).toBeNull();
    });

    it('should write the primary name, never the alias', () => {
      const params = service.buildQueryParams(
        { columnFilters: [filter(statusColumn, 'out')] },
        columns
      );
      expect(params['status']).toBe('out');
      expect(params['state']).toBeNull();
    });

    it('should fall back to prop for the param name', () => {
      const params = service.buildQueryParams(
        { columnFilters: [filter(plainColumn, '1')] },
        columns
      );
      expect(params['id']).toBe('1');
    });

    it('should not unset unrelated params', () => {
      const params = service.buildQueryParams({}, columns, {}, { tab: 'x', foo: 'y' });
      expect(Object.keys(params)).not.toContain('tab');
      expect(Object.keys(params)).not.toContain('foo');
    });

    it('should skip columns without a usable param name', () => {
      const column: CdTableColumn = { name: 'NoProp' };
      const params = service.buildQueryParams({ columnFilters: [filter(column, 'x')] }, [column]);
      expect(params).toEqual({ search: null });
    });

    it('should sanitize search values', () => {
      expect(service.buildQueryParams({ search: '  foo\u0007 ' }, columns)['search']).toBe('foo');
      expect(service.buildQueryParams({ search: '   ' }, columns)['search']).toBeNull();
    });

    it('should serialize custom filters when allowed', () => {
      const params = service.buildQueryParams(
        {
          customFilters: [
            { key: 'foo', value: 'a' },
            { key: 'foo', value: 'b' },
            { key: 'bar', value: 'c' },
            { key: '', value: 'ignored' },
            { key: 'empty', value: ' ' }
          ]
        },
        columns,
        { allowCustomFilters: true }
      );
      expect(params['foo']).toEqual(['a', 'b']);
      expect(params['bar']).toBe('c');
      expect(Object.keys(params)).not.toContain('empty');
    });

    it('should remove stale custom params that are no longer active', () => {
      const params = service.buildQueryParams(
        { customFilters: [{ key: 'foo', value: 'a' }] },
        columns,
        { allowCustomFilters: true, ignoredParams: ['tab'] },
        { foo: 'a', stale: 'x', tab: 'y', host: 'node-1' }
      );
      expect(params['foo']).toBe('a');
      expect(params['stale']).toBeNull();
      expect(Object.keys(params)).not.toContain('tab');
      expect(params['host']).toBeNull();
    });

    it('should not allow custom filters to override managed params', () => {
      const params = service.buildQueryParams(
        { customFilters: [{ key: 'host', value: 'evil' }] },
        columns,
        { allowCustomFilters: true }
      );
      expect(params['host']).toBeNull();
    });

    it('should ignore custom filters when not allowed', () => {
      const params = service.buildQueryParams(
        { customFilters: [{ key: 'foo', value: 'a' }] },
        columns
      );
      expect(Object.keys(params)).not.toContain('foo');
    });

    it('should round-trip with parseParams', () => {
      const params = service.buildQueryParams(
        {
          search: 'x',
          columnFilters: [filter(statusColumn, 'down'), filter(hostColumn, 'node-1')]
        },
        columns
      );
      const state = service.parseParams(params, columns);
      expect(state.search).toBe('x');
      expect(state.columnFilters).toEqual({ Status: 'down', Host: 'node-1' });
    });
  });
});
