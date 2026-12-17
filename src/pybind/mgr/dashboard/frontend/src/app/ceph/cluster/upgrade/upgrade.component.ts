import { Component, OnDestroy, OnInit } from '@angular/core';
import { Observable, ReplaySubject, Subscription, of } from 'rxjs';
import { catchError, shareReplay, switchMap } from 'rxjs/operators';
import { DaemonService } from '~/app/shared/api/daemon.service';
import { HealthService } from '~/app/shared/api/health.service';
import { UpgradeService } from '~/app/shared/api/upgrade.service';

import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { Daemon } from '~/app/shared/models/daemon.interface';
import { Permission } from '~/app/shared/models/permissions';
import { UpgradeInfoInterface } from '~/app/shared/models/upgrade.interface';
import { NotificationService } from '~/app/shared/services/notification.service';
import { SummaryService } from '~/app/shared/services/summary.service';
import { ExecutingTask } from '~/app/shared/models/executing-task';
import { Router } from '@angular/router';
import { RefreshIntervalService } from '~/app/shared/services/refresh-interval.service';
import { VERSION_PREFIX } from '~/app/shared/constants/app.constants';

/**
 * Return the version to show on the upgrade page from the output of
 * "ceph --version".
 *
 * - A legacy development build (13.1.0-419-g251e2515b5 ...) gives only
 *   the release version: 13.1.0.
 * - A development build with SemVer build metadata
 *   (22.0.0-dev+169066.gcb03ba2e3 ...) gives the version without the build
 *   metadata and without the text after it: 22.0.0-dev.
 * - Other version strings, for example a release or a tagged pre-release,
 *   are left unchanged.
 */
export function displayVersion(summaryVersion: string): string {
  const versionString = summaryVersion.replace(VERSION_PREFIX, '').trim();
  const legacy = versionString.match(/^(\d+\.\d+\.\d+)-\d+-g[0-9a-f]+/i);
  if (legacy) {
    return legacy[1];
  }
  const semver = versionString.match(
    /^(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)\+[0-9A-Za-z.-]+(?:\s|$)/
  );
  return semver ? semver[1] : versionString;
}

@Component({
  selector: 'cd-upgrade',
  templateUrl: './upgrade.component.html',
  styleUrls: ['./upgrade.component.scss'],
  standalone: false
})
export class UpgradeComponent implements OnInit, OnDestroy {
  version: string;
  info$: Observable<UpgradeInfoInterface>;
  permission: Permission;
  healthData$: Observable<any>;
  daemons$: Observable<Daemon[]>;
  fsid$: Observable<any>;
  upgradableVersions: string[];
  errorMessage: string;
  executingTasks: ExecutingTask;
  interval = new Subscription();

  columns: CdTableColumn[] = [];

  upgradeStatus$: Observable<any>;
  subject = new ReplaySubject<void>();
  private subs = new Subscription();

  constructor(
    private summaryService: SummaryService,
    private upgradeService: UpgradeService,
    private healthService: HealthService,
    private daemonService: DaemonService,
    private notificationService: NotificationService,
    private router: Router,
    private refreshIntervalService: RefreshIntervalService
  ) {}

  ngOnInit(): void {
    this.upgradeStatus$ = this.subject.pipe(
      switchMap(() => this.upgradeService.status()),
      shareReplay(1)
    );

    this.columns = [
      {
        name: $localize`Service instance name`,
        prop: 'daemon_name',
        flexGrow: 1,
        filterable: true
      },
      {
        name: $localize`Version`,
        prop: 'version',
        flexGrow: 1,
        filterable: true
      }
    ];

    this.subs.add(
      this.summaryService.subscribe((summary) => {
        this.version = displayVersion(summary.version);
        this.executingTasks = summary.executing_tasks.filter((tasks) =>
          tasks.name.includes('progress/Upgrade')
        )[0];
      })
    );

    this.interval = this.refreshIntervalService.intervalData$.subscribe(() => {
      this.fetchStatus();
    });

    this.info$ = this.upgradeService.listCached().pipe(
      catchError((err) => {
        err.preventDefault();
        this.errorMessage = $localize`Not retrieving upgrades`;
        this.notificationService.show(
          NotificationType.error,
          this.errorMessage,
          err.error.detail || err.error.message
        );
        return of(null);
      })
    );

    this.healthData$ = this.healthService.getMinimalHealth();
    this.daemons$ = this.daemonService.list(this.upgradeService.upgradableServiceTypes);
    this.fsid$ = this.healthService.getClusterFsid();
  }

  startUpgradeModal() {
    this.upgradeService.startUpgradeModal();
  }

  fetchStatus() {
    this.subject.next();
  }

  upgradeNow(version: string) {
    this.upgradeService.start(version).subscribe({
      error: (error) => {
        this.notificationService.show(
          NotificationType.error,
          $localize`Failed to start the upgrade`,
          error
        );
      },
      complete: () => {
        this.notificationService.show(
          NotificationType.success,
          $localize`Started upgrading the cluster`
        );
        this.fetchStatus();
        this.router.navigate(['/upgrade/progress']);
      }
    });
  }

  ngOnDestroy() {
    this.interval?.unsubscribe();
    this.subs?.unsubscribe();
  }
}
