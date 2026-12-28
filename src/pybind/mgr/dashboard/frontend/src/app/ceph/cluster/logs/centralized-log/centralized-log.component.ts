import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  OnDestroy,
  OnInit
} from '@angular/core';

import { Subscription } from 'rxjs';

import { LogsService, LokiQueryParams, LokiQueryResponse } from '~/app/shared/api/logs.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { SharedModule } from '~/app/shared/shared.module';

export type CentralizedLogRow = {
  /** Stable unique key for cd-table (stream + ns timestamp + index). */
  id: string;
  timestamp: number | string;
  /** Original Loki log line. Never truncated or otherwise mutated. */
  message: string;
  level: string;
  host: string;
  component: string;
  serviceInstance: string;
};

@Component({
  selector: 'cd-centralized-log',
  standalone: true,
  imports: [SharedModule],
  templateUrl: './centralized-log.component.html',
  styleUrl: './centralized-log.component.scss',
  changeDetection: ChangeDetectionStrategy.OnPush
})
export class CentralizedLogComponent extends ListWithDetails implements OnInit, OnDestroy {
  columns: CdTableColumn[] = [];
  data: CentralizedLogRow[] = [];

  /**
   * Default values used when no selectors are provided to query_range.
   */
  readonly defaultValues: Record<string, string> = { component: 'mgr' };

  /**
   * Currently selected component filter.
   * Prefer: user-provided labels -> this value -> {@link defaultValues}.
   */
  selectedComponent = this.defaultValues.component;

  private logsSub?: Subscription;

  // Explicit constructor required for standalone DI when extending ListWithDetails
  // (NG2006: base class has an injectable ctor but no Angular decorator).
  constructor(
    private logsService: LogsService,
    private cdDatePipe: CdDatePipe,
    private cdr: ChangeDetectorRef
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
      { prop: 'host', name: $localize`Host`, flexGrow: 1 },
      { prop: 'component', name: $localize`Component`, flexGrow: 1 },
      { prop: 'serviceInstance', name: $localize`Service Instance`, flexGrow: 1 }
    ];

    // Initial load is owned by cd-table: autoReload=0 triggers reloadData()
    // once on init and emits (fetchData) with a CdTableFetchDataContext so
    // first-render Loki failures surface via context.error().
    // autoReload=-1 skips table init reloadData(); load once here.
    // this.fetchLogs();
  }

  ngOnDestroy() {
    this.logsSub?.unsubscribe();
  }

  /**
   * Fetch log lines via query_range and bind them to the table.
   * Falls back to {@link defaultValues} when no label selectors are given.
   */
  fetchLogs(
    labels?: Record<string, string>,
    params?: LokiQueryParams,
    context?: CdTableFetchDataContext
  ) {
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

    this.logsSub?.unsubscribe();
    this.logsSub = this.logsService.getLokiQueryRange(queryParams).subscribe({
      next: (response) => {
        this.data = this.mapStreamsToRows(response);
        this.cdr.markForCheck();
      },
      error: () => {
        if (context) {
          // Keep previously loaded rows visible; still show the table error panel.
          context.errorConfig.resetData = false;
          context.error();
        }
        this.cdr.markForCheck();
      }
    });
  }

  /**
   * Toolbar refresh (same control as pools table): re-query Loki via
   * query_range using the table fetch context so loading/error state settle.
   */
  refresh(context?: CdTableFetchDataContext) {
    this.fetchLogs(undefined, undefined, context);
  }

  /**
   * Build a LogQL stream selector from label filters.
   * Uses {@link defaultValues} when none are provided.
   */
  buildLogQLQuery(labels?: Record<string, string>): string {
    const queryLabels = this.resolveQueryLabels(labels);
    const selector = Object.entries(queryLabels)
      .map(([key, value]) => `${key}="${this.escapeLogQLValue(value)}"`)
      .join(', ');
    return `{${selector}}`;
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
   * Escape a value for use inside a double-quoted LogQL label matcher.
   */
  private escapeLogQLValue(value: string): string {
    return String(value).replace(/\\/g, '\\\\').replace(/"/g, '\\"');
  }

  /**
   * Prefer the most reliable component source available:
   * 1. Explicit stream label from Loki response
   * 2. Currently selected / user-provided component
   * 3. Hardcoded default ({@link defaultValues})
   */
  private resolveComponent(streamComponent?: string): string {
    return streamComponent || this.selectedComponent || this.defaultValues.component || '-';
  }

  /**
   * Project Loki streams into table rows without mutating the original response.
   *
   * host / component prefer stream labels.
   * level prefers stream.level, then falls back to parsing the log line
   * (managed Alloy pipelines often omit a level label).
   * serviceInstance is derived only from stream.filename when that label exists.
   * message is the original Loki line content (truncation is display-only).
   */
  private mapStreamsToRows(response: LokiQueryResponse): CentralizedLogRow[] {
    const streams = response?.result ?? [];
    const rows: CentralizedLogRow[] = [];

    for (const streamResult of streams) {
      // Do not mutate streamResult / stream / values from the response.
      const stream = streamResult?.stream || {};
      const host = stream.host || '-';
      const component = this.resolveComponent(stream.component);
      const serviceInstance = stream.filename
        ? this.extractServiceInstanceFromFilename(stream.filename)
        : '-';
      const streamKey = [component, host, stream.filename || '', serviceInstance].join('|');

      (streamResult?.values || []).forEach((entry, index) => {
        // Loki values are [nanosecondTimestamp, logLine].
        const nsTimestamp = entry?.[0];
        const message = entry?.[1] ?? '';
        const level =
          this.normalizeLevel(stream.level) || this.extractLevelFromMessage(message) || '-';
        rows.push({
          id: `${streamKey}|${nsTimestamp ?? ''}|${index}`,
          timestamp: this.toUnixSeconds(nsTimestamp),
          message,
          level,
          host,
          component,
          serviceInstance
        });
      });
    }

    return rows;
  }

  /**
   * Convert Loki nanosecond timestamps to unix seconds for CdDatePipe.
   * Leaves missing / non-numeric values as '-'.
   */
  private toUnixSeconds(nsTimestamp?: string): number | string {
    if (nsTimestamp === undefined || nsTimestamp === null || nsTimestamp === '') {
      return '-';
    }
    const seconds = Number(nsTimestamp) / 1e9;
    return Number.isNaN(seconds) ? nsTimestamp : seconds;
  }

  /**
   * Pull severity from a Ceph/Alloy log line when stream labels omit `level`.
   * Matches common markers: [ERR], ERR, error, [WRN], WARN, [INF], INFO, DBG, ...
   */
  private extractLevelFromMessage(message?: string): string | null {
    if (!message) {
      return null;
    }
    const match = message.match(
      /(?:^|[\s\[])(DBG|DEBUG|INF|INFO|WRN|WARN|WARNING|ERR|ERROR)(?:[\s\]]|$)/i
    );
    return this.normalizeLevel(match?.[1]);
  }

  /**
   * Normalize stream / message level labels to: debug | info | warning | error.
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
