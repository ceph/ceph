import { Component, OnInit, ViewEncapsulation } from '@angular/core';

import { forkJoin, of } from 'rxjs';
import { catchError, map, switchMap } from 'rxjs/operators';

import { LogsService, LokiQueryParams } from '~/app/shared/api/logs.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { SharedModule } from '~/app/shared/shared.module';

import { CentralizedLogFiltersComponent } from '../centralized-log-filters/centralized-log-filters.component';
import {
  CENTRALIZED_LOG_DEFAULT_LEVELS,
  CENTRALIZED_LOG_DEFAULT_VALUES,
  CENTRALIZED_LOG_LEVEL_ALL,
  CentralizedLogFilterItem,
  CentralizedLogRow,
  formatCentralizedLogLevelLabel,
  normalizeCentralizedLogLevel,
  resolveCentralizedLogLevelSelection
} from '../centralized-log.model';

@Component({
  selector: 'cd-centralized-log',
  standalone: true,
  imports: [SharedModule, CentralizedLogFiltersComponent],
  templateUrl: './centralized-log.component.html',
  styleUrl: './centralized-log.component.scss',
  encapsulation: ViewEncapsulation.None
})
export class CentralizedLogComponent extends ListWithDetails implements OnInit {
  columns: CdTableColumn[] = [];
  /** Rows currently shown in the table (after level filter). */
  data: CentralizedLogRow[] = [];
  /** Unfiltered rows from the latest query_range response. */
  private allRows: CentralizedLogRow[] = [];

  /**
   * Dynamically discovered Loki labels and their values.
   * Populated from /labels + /label/{name}/values so filters always reflect
   * whatever labels/values Loki currently exposes.
   */
  labelValues: Record<string, string[]> = {};

  /**
   * Default values used when no selectors are provided to query_range.
   */
  readonly defaultValues: Record<string, string> = { ...CENTRALIZED_LOG_DEFAULT_VALUES };

  /**
   * Fallback level options when Loki has not yet advertised a `level` label.
   */
  readonly defaultLevels = [...CENTRALIZED_LOG_DEFAULT_LEVELS];

  /**
   * Currently selected filters.
   * Component and service instance are single-select.
   * Level is single-select with an "All" option (null = All).
   */
  selectedComponent = this.defaultValues.component;
  selectedServiceInstance: string | null = null;
  selectedLevel: string | null = null;

  componentItems: CentralizedLogFilterItem[] = [];
  serviceInstanceItems: CentralizedLogFilterItem[] = [];
  levelItems: CentralizedLogFilterItem[] = [];

  /**
   * Remount key for the service-instance dropdown so Carbon clears the
   * displayed value when the parent component filter changes.
   */
  serviceInstanceComboKey = 0;

  // Explicit constructor required for standalone DI when extending ListWithDetails
  // (NG2006: base class has an injectable ctor but no Angular decorator).
  constructor(
    private logsService: LogsService,
    private cdDatePipe: CdDatePipe
  ) {
    super();
  }

  ngOnInit() {
    this.columns = [
      {
        prop: 'timestamp',
        name: $localize`Timestamp`,
        flexGrow: 1,
        pipe: this.cdDatePipe
      },
      {
        prop: 'message',
        name: $localize`Log Message`,
        flexGrow: 2,
        cellTransformation: CellTemplate.truncate,
        customTemplateConfig: {
          length: 48,
          omission: '...'
        }
      },
      {
        prop: 'level',
        name: $localize`Level`,
        flexGrow: 1,
        cellTransformation: CellTemplate.tag,
        customTemplateConfig: {
          map: {
            error: { class: 'tag-danger' },
            warning: { class: 'tag-warning' },
            info: { class: 'tag-info' },
            debug: { class: 'tag-background-gray' }
          }
        }
      },
      { prop: 'host', name: $localize`Host`, flexGrow: 1 },
      { prop: 'component', name: $localize`Component`, flexGrow: 1 },
      { prop: 'serviceInstance', name: $localize`Service Instance`, flexGrow: 1 }
    ];

    // Seed dropdowns with the default component before labels resolve.
    this.rebuildFilterItems();
    this.fetchLabelsAndValues();
    this.fetchLogs();
  }

  /**
   * Load all Loki label names and their values for the filter dropdowns.
   * Any newly added Loki labels/values are picked up automatically on refresh.
   */
  fetchLabelsAndValues(params?: LokiQueryParams) {
    const requestParams: LokiQueryParams = { since: '24h', ...params };
    this.logsService
      .getLokiLabels(requestParams)
      .pipe(
        switchMap((labels: string[]) => {
          if (!labels?.length) {
            return of({} as Record<string, string[]>);
          }
          const requests = labels.reduce(
            (acc, label) => {
              acc[label] = this.logsService
                .getLokiLabelValues(label, requestParams)
                .pipe(catchError(() => of([] as string[])));
              return acc;
            },
            {} as Record<string, ReturnType<LogsService['getLokiLabelValues']>>
          );
          return forkJoin(requests);
        }),
        catchError(() => of({} as Record<string, string[]>))
      )
      .subscribe((labelValues) => {
        this.labelValues = labelValues;
        this.rebuildFilterItems();
      });
  }

  /**
   * Fetch log lines via query_range and bind them to the table.
   */
  fetchLogs(params?: LokiQueryParams) {
    const queryParams: LokiQueryParams = {
      since: '1h',
      limit: 100,
      direction: 'backward',
      ...params,
      query: this.buildLogQLQuery()
    };

    this.logsService
      .getLokiQueryRange(queryParams)
      .pipe(
        map((response) => this.mapStreamsToRows(response)),
        catchError(() => of([] as CentralizedLogRow[]))
      )
      .subscribe((rows) => {
        this.allRows = rows;
        this.data = this.applyLevelFilter(this.allRows);
      });
  }

  /**
   * Toolbar refresh (same control as pools table): re-query Loki via
   * query_range using the currently selected filters.
   */
  refresh() {
    this.fetchLabelsAndValues();
    this.fetchLogs();
  }

  onComponentSelected(item: CentralizedLogFilterItem) {
    const next = (item?.value || item?.content || '').toString().trim();
    if (!next || next === this.selectedComponent) {
      return;
    }
    this.selectedComponent = next;
    this.markSelected(this.componentItems, this.selectedComponent);
    // Clear SI and remount so eligible daemons for the new component appear.
    this.clearServiceInstanceSelection(true);
    this.rebuildServiceInstanceItems();
    this.fetchLogs();
  }

  onComponentCleared() {
    // Component is required; clearing restores the MGR default.
    if (this.selectedComponent === this.defaultValues.component && !this.selectedServiceInstance) {
      this.markSelected(this.componentItems, this.selectedComponent);
      return;
    }
    this.selectedComponent = this.defaultValues.component;
    this.markSelected(this.componentItems, this.selectedComponent);
    this.clearServiceInstanceSelection(true);
    this.rebuildServiceInstanceItems();
    this.fetchLogs();
  }

  onServiceInstanceSelected(item: CentralizedLogFilterItem) {
    const next = (item?.value || item?.content || '').toString().trim();
    if (!next || next === this.selectedServiceInstance) {
      return;
    }
    this.selectedServiceInstance = next;
    this.markSelected(this.serviceInstanceItems, this.selectedServiceInstance);
    this.fetchLogs();
  }

  onServiceInstanceCleared() {
    if (!this.selectedServiceInstance) {
      return;
    }
    this.clearServiceInstanceSelection(true);
    this.rebuildServiceInstanceItems();
    this.fetchLogs();
  }

  onLevelSelected(item: CentralizedLogFilterItem) {
    this.selectedLevel = resolveCentralizedLogLevelSelection(item);
    this.markLevelSelected();
    this.data = this.applyLevelFilter(this.allRows);
  }

  onLevelCleared() {
    this.selectedLevel = null;
    this.markLevelSelected();
    this.data = this.applyLevelFilter(this.allRows);
  }

  /**
   * Build a LogQL stream selector from the active filters.
   */
  buildLogQLQuery(): string {
    const selectors: string[] = [
      `component="${this.selectedComponent || this.defaultValues.component}"`
    ];

    if (this.selectedServiceInstance) {
      const filename = this.findFilenameForServiceInstance(this.selectedServiceInstance);
      if (filename) {
        selectors.push(`filename="${filename}"`);
      }
    }

    return `{${selectors.join(', ')}}`;
  }

  /**
   * Return service instance (daemon) names eligible for the given (or selected) component.
   */
  getServiceInstancesForComponent(component?: string): string[] {
    const selected = component || this.selectedComponent || this.defaultValues.component;
    const filenames = this.labelValues['filename'] || [];
    const instances = filenames
      .map((filename) => this.extractServiceInstanceFromFilename(filename))
      .filter((instance) => this.isServiceInstanceForComponent(instance, selected));
    return Array.from(new Set(instances)).sort();
  }

  /**
   * Derive a service instance name from a Loki filename label.
   */
  extractServiceInstanceFromFilename(filename?: string): string {
    if (!filename) {
      return '-';
    }

    const baseName = filename.split('/').pop() || '';
    if (!baseName) {
      return '-';
    }

    if (baseName === 'ceph.log') {
      return 'cluster';
    }

    let match = baseName.match(/^ceph-client\.(.+)\.log$/);
    if (match?.[1]) {
      return match[1];
    }

    match = baseName.match(/^ceph-(.+)\.log$/);
    if (match?.[1]) {
      return match[1];
    }

    return '-';
  }

  private rebuildFilterItems() {
    this.rebuildComponentItems();
    this.rebuildServiceInstanceItems();
    this.rebuildLevelItems();
  }

  private rebuildComponentItems() {
    const components = this.allComponentValues();
    if (!components.includes(this.selectedComponent)) {
      this.selectedComponent = this.defaultValues.component;
    }
    this.componentItems = components.map((component) => ({
      content: component,
      value: component,
      selected: component === this.selectedComponent
    }));
  }

  private rebuildServiceInstanceItems() {
    const instances = this.getServiceInstancesForComponent(this.selectedComponent);
    if (this.selectedServiceInstance && !instances.includes(this.selectedServiceInstance)) {
      this.selectedServiceInstance = null;
    }
    // New array reference so Carbon dropdown-list picks up eligible daemons.
    this.serviceInstanceItems = instances.map((instance) => ({
      content: instance,
      value: instance,
      selected: instance === this.selectedServiceInstance
    }));
  }

  private rebuildLevelItems() {
    const rawLevels =
      this.labelValues['level']?.length > 0 ? this.labelValues['level'] : this.defaultLevels;

    const normalizedLevels = new Set<string>();
    for (const raw of rawLevels) {
      const normalized = normalizeCentralizedLogLevel(raw);
      if (normalized) {
        normalizedLevels.add(normalized);
      }
    }

    const levels = Array.from(normalizedLevels).sort((a, b) =>
      formatCentralizedLogLevelLabel(a).localeCompare(formatCentralizedLogLevelLabel(b))
    );

    if (this.selectedLevel && !levels.includes(this.selectedLevel)) {
      this.selectedLevel = null;
    }

    this.levelItems = [
      {
        content: $localize`All`,
        value: CENTRALIZED_LOG_LEVEL_ALL,
        selected: !this.selectedLevel
      },
      ...levels.map((normalized) => ({
        content: formatCentralizedLogLevelLabel(normalized),
        value: normalized,
        selected: this.selectedLevel === normalized
      }))
    ];
  }

  private markLevelSelected() {
    this.levelItems = this.levelItems.map((entry) => ({
      ...entry,
      selected: this.selectedLevel
        ? entry.value === this.selectedLevel
        : entry.value === CENTRALIZED_LOG_LEVEL_ALL
    }));
  }

  private clearServiceInstanceSelection(remount = false) {
    this.selectedServiceInstance = null;
    if (remount) {
      this.serviceInstanceComboKey += 1;
    }
  }

  private markSelected(items: CentralizedLogFilterItem[], selected: string | null) {
    items.forEach((item) => {
      item.selected = !!selected && (item.value === selected || item.content === selected);
    });
  }

  /**
   * Filter fetched rows by the selected level. Matching uses the canonical form
   * so API spellings (ERR, error, err, WARN, warning, ...) and dropdown labels align.
   * null selectedLevel means "All".
   */
  private applyLevelFilter(rows: CentralizedLogRow[]): CentralizedLogRow[] {
    if (!this.selectedLevel) {
      return rows;
    }
    const wanted = normalizeCentralizedLogLevel(this.selectedLevel);
    if (!wanted) {
      return rows;
    }
    return rows.filter((row) => normalizeCentralizedLogLevel(row.level) === wanted);
  }

  private allComponentValues(): string[] {
    const components = [...(this.labelValues['component'] || [])];
    if (!components.includes(this.defaultValues.component)) {
      components.unshift(this.defaultValues.component);
    }
    return Array.from(new Set(components)).sort();
  }

  private findFilenameForServiceInstance(instance: string): string | undefined {
    return (this.labelValues['filename'] || []).find(
      (filename) => this.extractServiceInstanceFromFilename(filename) === instance
    );
  }

  /**
   * Prefer the most reliable component source available:
   * 1. Explicit stream label from Loki response
   * 2. Currently selected component
   * 3. Hardcoded default ({@link defaultValues})
   */
  private resolveComponent(streamComponent?: string): string {
    return streamComponent || this.selectedComponent || this.defaultValues.component || '-';
  }

  private isServiceInstanceForComponent(instance: string, component: string): boolean {
    if (!instance || instance === '-' || !component) {
      return false;
    }
    return instance === component || instance.startsWith(`${component}.`);
  }

  private mapStreamsToRows(response: any): CentralizedLogRow[] {
    const streams = response?.result ?? [];
    const rows: CentralizedLogRow[] = [];

    for (const streamResult of streams) {
      const stream = streamResult?.stream || {};
      const level = normalizeCentralizedLogLevel(stream.level) || '-';
      const host = stream.host || '-';
      const component = this.resolveComponent(stream.component);
      const serviceInstance = stream.filename
        ? this.extractServiceInstanceFromFilename(stream.filename)
        : '-';

      for (const entry of streamResult?.values || []) {
        const timestamp = entry?.[0];
        const message = entry?.[1] ?? '';
        rows.push({
          timestamp: this.toUnixSeconds(timestamp),
          message,
          level,
          host,
          component,
          serviceInstance
        });
      }
    }

    return rows;
  }

  private toUnixSeconds(nsTimestamp: string): number | string {
    const seconds = Number(nsTimestamp) / 1e9;
    return Number.isNaN(seconds) ? nsTimestamp : seconds;
  }
}
