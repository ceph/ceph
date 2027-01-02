import { DatePipe } from '@angular/common';
import {
  Component,
  Input,
  NgZone,
  OnDestroy,
  OnInit,
  ViewEncapsulation,
  ChangeDetectionStrategy
} from '@angular/core';

import { Options } from 'flatpickr/dist/types/options';
import moment from 'moment';
import { Observable } from 'rxjs';
import { map } from 'rxjs/operators';

import { CephServiceService } from '~/app/shared/api/ceph-service.service';
import { LogsService } from '~/app/shared/api/logs.service';
import { Icons } from '~/app/shared/enum/icons.enum';

@Component({
  selector: 'cd-logs',
  templateUrl: './logs.component.html',
  styleUrls: ['./logs.component.scss'],
  encapsulation: ViewEncapsulation.None,
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class LogsComponent implements OnInit, OnDestroy {
  @Input()
  showClusterLogs = true;
  @Input()
  showAuditLogs = true;
  @Input()
  showDaemonLogs = true;
  @Input()
  showNavLinks = true;
  @Input()
  showFilterTools = true;
  @Input()
  showDownloadCopyButton = true;
  @Input()
  defaultTab = '';
  @Input()
  scrollable = false;

  contentData: any;
  clog: Array<any>;
  audit_log: Array<any>;
  icons = Icons;
  clogText: string;
  auditLogText: string;
  lokiServiceStatus$: Observable<boolean>;
  alloyServiceStatus$: Observable<boolean>;

  interval: number;
  priorities: Array<{ name: string; value: string }> = [
    { name: 'Debug', value: '[DBG]' },
    { name: 'Info', value: '[INF]' },
    { name: 'Warning', value: '[WRN]' },
    { name: 'Error', value: '[ERR]' },
    { name: 'All', value: 'All' }
  ];
  priority = 'All';
  search = '';
  filterDate: (Date | string)[] = [];
  filterDateFlatpickrOptions: Partial<Options> = { maxDate: 'today' };
  startTime = { hour: 0, minute: 0 };
  endTime = { hour: 23, minute: 59 };

  constructor(
    private logsService: LogsService,
    private cephService: CephServiceService,
    private datePipe: DatePipe,
    private ngZone: NgZone
  ) {}

  ngOnInit() {
    this.getInfo();
    this.ngZone.runOutsideAngular(() => {
      this.getDaemonDetails();
      this.interval = window.setInterval(() => {
        this.ngZone.run(() => {
          this.getInfo();
        });
      }, 5000);
    });
  }

  ngOnDestroy() {
    clearInterval(this.interval);
  }

  getDaemonDetails() {
    this.lokiServiceStatus$ = this.cephService.getDaemons('loki').pipe(
      map((data: any) => {
        return data.length > 0 && data[0].status === 1;
      })
    );
    this.alloyServiceStatus$ = this.cephService.getDaemons('alloy').pipe(
      map((data: any) => {
        return data.length > 0 && data[0].status === 1;
      })
    );
  }

  getInfo() {
    this.logsService.getLogs().subscribe((data: any) => {
      this.contentData = data;
      this.clogText = this.logToText(this.contentData.clog);
      this.auditLogText = this.logToText(this.contentData.audit_log);
      this.filterLogs();
    });
  }

  abstractFilters(): any {
    const priority = this.priority;
    const key = this.search.toLowerCase();
    let yearMonthDay = '';
    if (this.filterDate?.length) {
      const value = this.filterDate[0];
      const parsed =
        value instanceof Date ? moment(value) : moment(value, 'YYYY-MM-DD', true);
      if (parsed.isValid()) {
        yearMonthDay = parsed.format('YYYY-MM-DD');
      }
    }

    const sHour = this.startTime?.hour ?? 0;
    const sMinutes = this.startTime?.minute ?? 0;
    const sTime = sHour * 60 + sMinutes;

    const eHour = this.endTime?.hour ?? 23;
    const eMinutes = this.endTime?.minute ?? 59;
    const eTime = eHour * 60 + eMinutes;

    return { priority, key, yearMonthDay, sTime, eTime };
  }

  filterExecutor(logs: Array<any>, filters: any): Array<any> {
    return logs.filter((line) => {
      const localDate = this.datePipe.transform(line.stamp, 'mediumTime');
      const hour = parseInt(localDate.split(':')[0], 10);
      const minutes = parseInt(localDate.split(':')[1], 10);
      let prio: string, y_m_d: string, timeSpan: number;

      prio = filters.priority === 'All' ? line.priority : filters.priority;
      y_m_d = filters.yearMonthDay ? filters.yearMonthDay : line.stamp;
      timeSpan = hour * 60 + minutes;
      return (
        line.priority === prio &&
        line.message.toLowerCase().indexOf(filters.key) !== -1 &&
        line.stamp.indexOf(y_m_d) !== -1 &&
        timeSpan >= filters.sTime &&
        timeSpan <= filters.eTime
      );
    });
  }

  filterLogs() {
    const filters = this.abstractFilters();
    this.clog = this.filterExecutor(this.contentData.clog, filters);
    this.audit_log = this.filterExecutor(this.contentData.audit_log, filters);
  }

  clearSearchKey() {
    this.search = '';
    this.filterLogs();
  }

  onFilterDateChange(value: (Date | string)[]) {
    this.filterDate = value?.length ? value : [];
    this.filterLogs();
  }

  clearDate() {
    this.filterDate = [];
    this.filterLogs();
  }
  resetFilter() {
    this.priority = 'All';
    this.search = '';
    this.filterDate = [];
    this.startTime = { hour: 0, minute: 0 };
    this.endTime = { hour: 23, minute: 59 };
    this.filterLogs();

    return false;
  }

  logToText(log: object) {
    let logText = '';
    for (const line of Object.keys(log)) {
      logText =
        logText +
        this.datePipe.transform(log[line].stamp, 'medium') +
        '\t' +
        log[line].priority +
        '\t' +
        log[line].message +
        '\n';
    }
    return logText;
  }

  trackByLogEntry(index: number, entry: any): string {
    return `${entry.stamp}-${index}`;
  }
}
