import { Injectable } from '@angular/core';
import { Params } from '@angular/router';

import _ from 'lodash';

import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import {
  CdTableColumnFilter,
  CdTableColumnFilterOption
} from '~/app/shared/models/cd-table-column-filter';

/**
 * Query parameter used for the free text table search.
 */
export const TABLE_SEARCH_QUERY_PARAM = 'search';

/**
 * Maximum accepted length of a single query parameter value.
 */
export const TABLE_URL_MAX_VALUE_LENGTH = 256;

export interface TableUrlCustomFilter {
  key: string;
  value: string;
}

/**
 * Filter state represented by URL query parameters.
 */
export interface TableUrlFilterState {
  search?: string;
  /** Raw selected option per column, keyed by column name. */
  columnFilters: Record<string, string>;
  customFilters: TableUrlCustomFilter[];
}

export interface TableUrlSyncOptions {
  /**
   * Treat query parameters not matching any column as custom `key=value` filters.
   */
  allowCustomFilters?: boolean;
  /**
   * Query parameters that must never be interpreted as filters (e.g. `tab`).
   */
  ignoredParams?: string[];
}

/**
 * Translates between Angular query parameters and table filter state.
 *
 * Query parameter names of a column are resolved in this order: `filterQueryParam`,
 * then `prop` (if it is a string). `filterAlias` names are only read, never written.
 */
@Injectable({
  providedIn: 'root'
})
export class TableUrlSyncService {
  /**
   * Parse query parameters into a filter state.
   */
  parseParams(
    params: Params,
    columns: CdTableColumn[],
    options: TableUrlSyncOptions = {}
  ): TableUrlFilterState {
    const state: TableUrlFilterState = { columnFilters: {}, customFilters: [] };
    if (!_.isObject(params)) {
      return state;
    }

    const search = this.sanitize(params[TABLE_SEARCH_QUERY_PARAM]);
    if (search) {
      state.search = search;
    }

    const consumed = new Set<string>([TABLE_SEARCH_QUERY_PARAM, ...(options.ignoredParams || [])]);

    (columns || []).forEach((column) => {
      const names = this.getReadableParamNames(column);
      names.forEach((name) => consumed.add(name));
      if (!column?.name || column.name in state.columnFilters) {
        return;
      }
      for (const name of names) {
        const value = this.sanitize(params[name]);
        if (value) {
          state.columnFilters[column.name] = value;
          break;
        }
      }
    });

    if (options.allowCustomFilters) {
      Object.keys(params)
        .filter((key) => !consumed.has(key))
        .forEach((key) => {
          this.sanitizeAll(params[key]).forEach((value) =>
            state.customFilters.push({ key: key.trim(), value })
          );
        });
      state.customFilters = state.customFilters.filter((filter) => !!filter.key);
    }

    return state;
  }

  /**
   * Find the option that matches a raw URL value. Matching is case-insensitive and
   * considers both the raw and the formatted representation of an option.
   */
  matchOption(
    value: string | undefined,
    options: CdTableColumnFilterOption[]
  ): CdTableColumnFilterOption | undefined {
    if (!value || !options) {
      return undefined;
    }
    const needle = value.toLowerCase();
    return (
      options.find((option) => option.raw === value) ||
      options.find(
        (option) =>
          option.raw?.toLowerCase() === needle || option.formatted?.toLowerCase() === needle
      )
    );
  }

  /**
   * Build query parameters from a filter state.
   *
   * Parameters managed by this service which are no longer active are set to `null`, so
   * that `queryParamsHandling: 'merge'` removes them from the URL. Unrelated parameters
   * are never touched.
   *
   * @param currentParams Current query parameters, used to remove stale custom filters.
   */
  buildQueryParams(
    state: {
      search?: string;
      columnFilters?: CdTableColumnFilter[];
      customFilters?: TableUrlCustomFilter[];
    },
    columns: CdTableColumn[],
    options: TableUrlSyncOptions = {},
    currentParams: Params = {}
  ): Params {
    const result: Params = { [TABLE_SEARCH_QUERY_PARAM]: null };
    const search = this.sanitize(state.search);
    if (search) {
      result[TABLE_SEARCH_QUERY_PARAM] = search;
    }

    const managed = new Set<string>([TABLE_SEARCH_QUERY_PARAM, ...(options.ignoredParams || [])]);

    (columns || []).forEach((column) => {
      this.getReadableParamNames(column).forEach((name) => {
        managed.add(name);
        result[name] = null;
      });
    });

    (state.columnFilters || []).forEach((filter) => {
      const name = this.getWritableParamName(filter.column);
      const value = this.sanitize(filter.value?.raw);
      if (name && value) {
        result[name] = value;
      }
    });

    if (options.allowCustomFilters) {
      Object.keys(currentParams || {})
        .filter((key) => !managed.has(key))
        .forEach((key) => (result[key] = null));

      const grouped: Record<string, string[]> = {};
      (state.customFilters || []).forEach((filter) => {
        const key = filter.key?.trim();
        const value = this.sanitize(filter.value);
        if (key && value && !managed.has(key)) {
          grouped[key] = [...(grouped[key] || []), value];
        }
      });
      Object.entries(grouped).forEach(([key, values]) => {
        result[key] = values.length === 1 ? values[0] : values;
      });
    }

    return result;
  }

  /**
   * Query parameter name written to the URL for a column, if any.
   */
  getWritableParamName(column: CdTableColumn): string | undefined {
    if (column?.filterQueryParam) {
      return column.filterQueryParam;
    }
    return _.isString(column?.prop) && column.prop ? column.prop : undefined;
  }

  /**
   * All query parameter names that resolve to a column, primary name first.
   */
  getReadableParamNames(column: CdTableColumn): string[] {
    const aliases = _.compact(_.castArray(column?.filterAlias ?? []));
    return _.uniq(_.compact([this.getWritableParamName(column), ...aliases]));
  }

  /**
   * Convert an arbitrary query parameter value into a clean string.
   *
   * Arrays resolve to their first usable entry. Non-string/number values, empty values
   * and control characters are dropped, and the length is bounded.
   */
  private sanitize(value: unknown): string | undefined {
    return this.sanitizeAll(value)[0];
  }

  private sanitizeAll(value: unknown): string[] {
    return _.castArray(value ?? [])
      .filter((v) => _.isString(v) || _.isFinite(v))
      .map((v) =>
        String(v)
          // eslint-disable-next-line no-control-regex
          .replace(/[\u0000-\u001f\u007f]/g, '')
          .trim()
          .slice(0, TABLE_URL_MAX_VALUE_LENGTH)
      )
      .filter((v) => v !== '');
  }
}
