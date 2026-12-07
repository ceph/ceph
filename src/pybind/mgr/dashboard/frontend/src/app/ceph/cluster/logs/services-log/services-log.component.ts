import { Component, OnInit } from '@angular/core';

import { forkJoin, of } from 'rxjs';
import { catchError, map, switchMap } from 'rxjs/operators';

import { LogsService, LokiQueryParams } from '~/app/shared/api/logs.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { SharedModule } from '~/app/shared/shared.module';

export type ServicesLogRow = {
  timestamp: number | string;
  /** Original Loki log line. Never truncated or otherwise mutated. */
  message: string;
  level: string;
  host: string;
  component: string;
  serviceInstance: string;
};

@Component({
  selector: 'cd-services-log',
  standalone: true,
  imports: [SharedModule],
  templateUrl: './services-log.component.html',
  styleUrl: './services-log.component.scss'
})
export class ServicesLogComponent extends ListWithDetails implements OnInit {
  columns: CdTableColumn[] = [];
  data: ServicesLogRow[] = [];

  /**
   * Dynamically discovered Loki labels and their values.
   * Populated from /labels + /label/{name}/values so future table filters
   * always reflect whatever labels/values Loki currently exposes.
   */
  labelValues: Record<string, string[]> = {};

  /**
   * Default values used when no selectors are provided to query_range.
   */
  readonly defaultValues: Record<string, string> = { component: 'mgr' };

  /**
   * Currently selected component filter.
   * Prefer: user-provided labels -> this value -> {@link defaultValues}.
   */
  selectedComponent = this.defaultValues.component;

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

    this.fetchLabelsAndValues();
    this.fetchLogs();
  }

  /**
   * Load all Loki label names and their values for upcoming table filters.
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
      });
  }

  /**
   * Fetch log lines via query_range and bind them to the table.
   * Falls back to {@link defaultValues} when no label selectors are given.
   */
  fetchLogs(labels?: Record<string, string>, params?: LokiQueryParams) {
    const queryLabels = this.resolveQueryLabels(labels);
    this.selectedComponent =
      queryLabels.component || this.selectedComponent || this.defaultValues.component;

    const queryParams: LokiQueryParams = {
      since: '1h',
      limit: 100,
      direction: 'backward',
      ...params,
      query: this.buildLogQLQuery(queryLabels)
    };

    this.logsService
      .getLokiQueryRange(queryParams)
      .pipe(
        map((response) => this.mapStreamsToRows(response)),
        catchError(() => of([] as ServicesLogRow[]))
      )
      .subscribe((rows) => {
        this.data = rows;
      });
  }

  /**
   * Toolbar refresh (same control as pools table): re-query Loki via
   * query_range and replace the table rows with the newly fetched logs.
   */
  refresh() {
    this.fetchLogs();
  }

  /**
   * Build a LogQL stream selector from label filters.
   * Uses {@link defaultValues} when none are provided.
   */
  buildLogQLQuery(labels?: Record<string, string>): string {
    const queryLabels = this.resolveQueryLabels(labels);
    const selector = Object.entries(queryLabels)
      .map(([key, value]) => `${key}="${value}"`)
      .join(', ');
    return `{${selector}}`;
  }

  /**
   * Return service instance names for every filename eligible for the given
   * (or currently selected) component. Used by upcoming component filters.
   *
   * Eligibility uses the already-known component (user input / selected /
   * hardcoded default), not filename parsing. Filenames themselves only
   * contribute the service-instance identity.
   *
   * Filenames follow Alloy paths; instance identity is parsed generically, e.g.:
   * - /var/log/ceph/ceph-osd.0.log -> osd.0
   * - /var/log/ceph/ceph-client.ceph-exporter.foo.log -> ceph-exporter.foo
   */
  getServiceInstancesForComponent(component?: string): string[] {
    const selected =
      component || this.selectedComponent || this.defaultValues.component;
    const filenames = this.labelValues['filename'] || [];
    const instances = filenames
      .map((filename) => this.extractServiceInstanceFromFilename(filename))
      .filter((instance) => this.isServiceInstanceForComponent(instance, selected));
    return Array.from(new Set(instances)).sort();
  }

  /**
   * Derive a service instance name from a Loki filename label.
   *
   * Generic path-based parsing — no hardcoded component keywords — so newly
   * introduced Ceph log files keep working without UI changes:
   * - .../ceph.log                         -> cluster
   * - .../ceph-client.<instance...>.log    -> <instance...>
   * - .../ceph-<instance...>.log           -> <instance...>
   *
   * Guards missing/empty/unrecognized filenames with '-'.
   */
  extractServiceInstanceFromFilename(filename?: string): string {
    if (!filename) {
      return '-';
    }

    const baseName = filename.split('/').pop() || '';
    if (!baseName) {
      return '-';
    }

    // Cluster log: /var/log/ceph/ceph.log
    if (baseName === 'ceph.log') {
      return 'cluster';
    }

    // Client daemons: ceph-client.<instance...>.log
    // e.g. ceph-client.rgw.zone.1.log -> rgw.zone.1
    let match = baseName.match(/^ceph-client\.(.+)\.log$/);
    if (match?.[1]) {
      return match[1];
    }

    // Core daemons (and any future ceph-<type>.<id>.log files):
    // e.g. ceph-osd.0.log -> osd.0
    match = baseName.match(/^ceph-(.+)\.log$/);
    if (match?.[1]) {
      return match[1];
    }

    return '-';
  }

  private resolveQueryLabels(labels?: Record<string, string>): Record<string, string> {
    return labels && Object.keys(labels).length > 0 ? labels : this.defaultValues;
  }

  /**
   * Prefer the most reliable component source available:
   * 1. Explicit stream label from Loki response
   * 2. Currently selected / user-provided component
   * 3. Hardcoded default ({@link defaultValues})
   */
  private resolveComponent(streamComponent?: string): string {
    return (
      streamComponent ||
      this.selectedComponent ||
      this.defaultValues.component ||
      '-'
    );
  }

  /**
   * A filename-derived service instance belongs to a component when it equals
   * that component or is namespaced under it (e.g. osd.0 for component=osd).
   */
  private isServiceInstanceForComponent(instance: string, component: string): boolean {
    if (!instance || instance === '-' || !component) {
      return false;
    }
    return instance === component || instance.startsWith(`${component}.`);
  }

  /**
   * Project Loki streams into table rows without mutating the original response.
   *
   * level / host / component are taken from each stream's labels.
   * serviceInstance is derived only from stream.filename when that label exists.
   * message is the original Loki line content (truncation is display-only).
   */
  private mapStreamsToRows(response: any): ServicesLogRow[] {
    const streams = response?.result ?? [];
    const rows: ServicesLogRow[] = [];

    for (const streamResult of streams) {
      // Do not mutate streamResult / stream / values from the response.
      const stream = streamResult?.stream || {};
      const level = this.normalizeLevel(stream.level) || '-';
      const host = stream.host || '-';
      const component = this.resolveComponent(stream.component);
      const serviceInstance = stream.filename
        ? this.extractServiceInstanceFromFilename(stream.filename)
        : '-';

      for (const entry of streamResult?.values || []) {
        // Loki values are [nanosecondTimestamp, logLine].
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

  /**
   * Convert Loki nanosecond timestamps to unix seconds for CdDatePipe.
   * Leaves non-numeric values untouched.
   */
  private toUnixSeconds(nsTimestamp: string): number | string {
    const seconds = Number(nsTimestamp) / 1e9;
    return Number.isNaN(seconds) ? nsTimestamp : seconds;
  }

  /**
   * Normalize stream level labels to: debug | info | warning | error.
   */
  private normalizeLevel(value?: string): string | null {
    if (!value) {
      return null;
    }
    switch (value.toLowerCase()) {
      case 'dbg':
      case 'debug':
        return 'debug';
      case 'inf':
      case 'info':
        return 'info';
      case 'wrn':
      case 'warn':
      case 'warning':
        return 'warning';
      case 'err':
      case 'error':
        return 'error';
      default:
        return null;
    }
  }
}
