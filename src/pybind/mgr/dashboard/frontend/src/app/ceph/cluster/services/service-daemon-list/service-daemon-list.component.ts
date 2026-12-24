import { HttpParams, HttpResponse } from '@angular/common/http';
import {
  AfterViewInit,
  ChangeDetectorRef,
  Component,
  Input,
  OnChanges,
  OnDestroy,
  OnInit,
  Output,
  EventEmitter,
  QueryList,
  TemplateRef,
  ViewChild,
  ViewChildren,
  ChangeDetectionStrategy
} from '@angular/core';

import _ from 'lodash';
import { Observable, Subscription } from 'rxjs';
import { take, tap } from 'rxjs/operators';

import { CephServiceService } from '~/app/shared/api/ceph-service.service';
import { DaemonService } from '~/app/shared/api/daemon.service';
import { HostService } from '~/app/shared/api/host.service';
import { OrchestratorService } from '~/app/shared/api/orchestrator.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { Icons } from '~/app/shared/enum/icons.enum';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdTableAction } from '~/app/shared/models/cd-table-action';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { Daemon } from '~/app/shared/models/daemon.interface';
import { Permissions } from '~/app/shared/models/permissions';
import { CephServiceSpec, DaemonAction } from '~/app/shared/models/service.interface';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { RelativeDatePipe } from '~/app/shared/pipes/relative-date.pipe';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';
import { DeletionImpact } from '~/app/shared/enum/delete-confirmation-modal-impact.enum';

@Component({
  selector: 'cd-service-daemon-list',
  templateUrl: './service-daemon-list.component.html',
  styleUrls: ['./service-daemon-list.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class ServiceDaemonListComponent implements OnInit, OnChanges, AfterViewInit, OnDestroy {
  @ViewChild('statusTpl', { static: true })
  statusTpl: TemplateRef<any>;

  @ViewChild('listTpl', { static: true })
  listTpl: TemplateRef<any>;

  @ViewChild('cpuTpl', { static: true })
  cpuTpl: TemplateRef<any>;

  @ViewChildren('daemonsTable')
  daemonsTableTpls: QueryList<TemplateRef<TableComponent>>;

  @Input()
  serviceName?: string;

  @Input()
  hostname?: string;

  @Input()
  hiddenColumns: string[] = [];

  @Input()
  flag?: string;

  @Input()
  mode: 'daemons' | 'events' = 'daemons';

  total = 100;

  warningThreshold = 0.8;

  errorThreshold = 0.9;

  icons = Icons;

  daemons: Daemon[] = [];
  services: Array<CephServiceSpec> = [];
  columns: CdTableColumn[] = [];
  serviceColumns: CdTableColumn[] = [];
  tableActions: CdTableAction[];
  selection = new CdTableSelection();
  permissions: Permissions;

  @Output()
  editService = new EventEmitter<{ serviceName?: string; serviceType?: string }>();

  hasOrchestrator = false;
  showDocPanel = false;

  private static readonly DAEMON_ACTIONS_NEED_ORCHESTRATOR_FORCE = new Set<DaemonAction>([
    DaemonAction.STOP,
    DaemonAction.RESTART
  ]);

  private static readonly DAEMON_TYPES_NEED_ORCHESTRATOR_FORCE = new Set<string>([
    'alertmanager',
    'grafana',
    'nfs',
    'nvmeof',
    'prometheus',
    'rgw',
    'smb'
  ]);

  private daemonsTable: TableComponent;
  private daemonsTableTplsSub: Subscription;
  private serviceSub: Subscription;

  constructor(
    private hostService: HostService,
    private cephServiceService: CephServiceService,
    private orchService: OrchestratorService,
    private relativeDatePipe: RelativeDatePipe,
    private dimlessBinary: DimlessBinaryPipe,
    public actionLabels: ActionLabelsI18n,
    private authStorageService: AuthStorageService,
    private daemonService: DaemonService,
    private notificationService: NotificationService,
    private modalService: ModalCdsService,
    private cdRef: ChangeDetectorRef
  ) {}

  ngOnInit() {
    this.permissions = this.authStorageService.getPermissions();
    this.tableActions = [
      {
        permission: 'update',
        icon: Icons.start,
        click: () => this.daemonAction(DaemonAction.START),
        name: this.actionLabels.START,
        disable: () => this.actionDisabled(DaemonAction.START)
      },
      {
        permission: 'update',
        icon: Icons.stop,
        click: () => this.daemonAction(DaemonAction.STOP),
        name: this.actionLabels.STOP,
        disable: () => this.actionDisabled(DaemonAction.STOP)
      },
      {
        permission: 'update',
        icon: Icons.restart,
        click: () => this.daemonAction(DaemonAction.RESTART),
        name: this.actionLabels.RESTART,
        disable: () => this.actionDisabled(DaemonAction.RESTART)
      },
      {
        permission: 'update',
        icon: Icons.deploy,
        click: () => this.daemonAction(DaemonAction.REDEPLOY),
        name: this.actionLabels.REDEPLOY,
        disable: () => this.actionDisabled(DaemonAction.REDEPLOY)
      }
    ];
    this.columns = [
      {
        name: $localize`Hostname`,
        prop: 'hostname',
        flexGrow: 2,
        filterable: true
      },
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
      },
      {
        name: $localize`Status`,
        prop: 'status_desc',
        flexGrow: 1,
        filterable: true,
        cellTemplate: this.statusTpl
      },
      {
        name: $localize`Last Refreshed`,
        prop: 'last_refresh',
        pipe: this.relativeDatePipe,
        flexGrow: 1
      },
      {
        name: $localize`CPU Usage`,
        prop: 'cpu_percentage',
        flexGrow: 1,
        cellTemplate: this.cpuTpl
      },
      {
        name: $localize`Memory Usage`,
        prop: 'memory_usage',
        flexGrow: 1,
        pipe: this.dimlessBinary,
        cellClass: 'text-right'
      },
      {
        name: $localize`Service instance events`,
        prop: 'events',
        flexGrow: 2,
        cellTemplate: this.listTpl
      }
    ];

    this.serviceColumns = [
      {
        name: $localize`Service Events`,
        prop: 'events',
        flexGrow: 5,
        cellTemplate: this.listTpl
      }
    ];

    this.orchService.status().subscribe((data: { available: boolean }) => {
      this.hasOrchestrator = data.available;
      this.showDocPanel = !data.available;
    });

    this.columns = this.columns.filter((col: any) => {
      return !this.hiddenColumns.includes(col.prop);
    });

    setTimeout(() => {
      this.cdRef.detectChanges();
    }, 1000);
  }

  ngOnChanges() {
    if (!_.isUndefined(this.daemonsTable)) {
      this.daemonsTable.reloadData();
    }
  }

  ngAfterViewInit() {
    this.daemonsTableTplsSub = this.daemonsTableTpls.changes.subscribe(
      (tableRefs: QueryList<TableComponent>) => {
        this.daemonsTable = tableRefs.first;
      }
    );
  }

  ngOnDestroy() {
    if (this.daemonsTableTplsSub) {
      this.daemonsTableTplsSub.unsubscribe();
    }
    if (this.serviceSub) {
      this.serviceSub.unsubscribe();
    }
  }

  getStatusClass(row: Daemon): string {
    return _.get(
      {
        '-1': 'tag-danger',
        '0': 'tag-warning',
        '1': 'tag-success'
      },
      row.status,
      'tag-dark'
    );
  }

  getDaemons(context: CdTableFetchDataContext) {
    let observable: Observable<Daemon[]>;
    if (this.hostname) {
      observable = this.hostService.getDaemons(this.hostname);
    } else if (this.serviceName) {
      observable = this.cephServiceService.getDaemons(this.serviceName);
    } else {
      this.daemons = [];
      return;
    }
    observable.subscribe(
      (daemons: Daemon[]) => {
        this.daemons = daemons;
        this.sortDaemonEvents();
      },
      () => {
        this.daemons = [];
        context.error();
      }
    );
  }

  sortDaemonEvents() {
    this.daemons.forEach((daemon: any) => {
      daemon.events?.sort((event1: any, event2: any) => {
        return new Date(event2.created).getTime() - new Date(event1.created).getTime();
      });
    });
  }
  getServices(context: CdTableFetchDataContext) {
    this.serviceSub = this.cephServiceService
      .list(new HttpParams({ fromObject: { limit: -1, offset: 0 } }), this.serviceName)
      .observable.subscribe(
        (services: CephServiceSpec[]) => {
          this.services = services;
        },
        () => {
          this.services = [];
          context.error();
        }
      );
  }

  trackByFn(_index: any, item: any) {
    return item.created;
  }

  updateSelection(selection: CdTableSelection) {
    this.selection = selection;
  }

  daemonAction(actionType: DaemonAction) {
    const daemon = this.selection.first();
    if (!daemon?.daemon_name) {
      return;
    }
    if (
      ServiceDaemonListComponent.DAEMON_ACTIONS_NEED_ORCHESTRATOR_FORCE.has(actionType) &&
      ServiceDaemonListComponent.DAEMON_TYPES_NEED_ORCHESTRATOR_FORCE.has(daemon.daemon_type)
    ) {
      this.modalService.show(DeleteConfirmationModalComponent, {
        impact: DeletionImpact.medium,
        itemDescription: 'service instance',
        itemNames: [daemon.daemon_name],
        actionDescription: actionType,
        infoMessage: $localize`Stopping or restarting this ${daemon.daemon_type}:daemonType: service instance can disrupt clients or services that depend on it. The orchestrator may require acknowledging risk, confirm only if you accept it. This action uses the orchestrator force option.`,
        submitActionObservable: () =>
          this.executeDaemonActionObservable(daemon.daemon_name, actionType, true)
      });
      return;
    }
    this.executeDaemonAction(daemon.daemon_name, actionType);
  }

  /**
   * Observable used by DeleteConfirmationModal (submitActionObservable) so the modal closes on
   * complete; sync submitAction does not call hideModal().
   */
  private executeDaemonActionObservable(
    daemonName: string,
    actionType: DaemonAction,
    force?: boolean
  ): Observable<HttpResponse<object>> {
    return this.daemonService.action(daemonName, actionType, force).pipe(
      take(1),
      tap({
        next: (resp: HttpResponse<object>) => {
          this.notificationService.show(
            NotificationType.success,
            `Service instance ${actionType} scheduled`,
            resp.body?.toString() ?? ''
          );
        },
        error: (resp: unknown) => {
          const err = resp as { body?: { toString?: () => string }; message?: string };
          this.notificationService.show(
            NotificationType.error,
            'Service instance action failed',
            err?.body?.toString?.() ?? err?.message ?? ''
          );
        }
      })
    );
  }

  private executeDaemonAction(daemonName: string, actionType: DaemonAction, force?: boolean) {
    this.executeDaemonActionObservable(daemonName, actionType, force).subscribe();
  }

  actionDisabled(actionType: DaemonAction) {
    if (this.selection?.hasSelection) {
      const daemon = this.selection.selected[0];
      if (daemon.daemon_type === 'mon' || daemon.daemon_type === 'mgr') {
        return true; // don't allow actions on mon and mgr, dashboard requires them.
      }
      switch (actionType) {
        case DaemonAction.START:
          if (daemon.status_desc === 'running') {
            return true;
          }
          break;
        case DaemonAction.STOP:
          if (daemon.status_desc === 'stopped') {
            return true;
          }
          break;
      }
      return false;
    }
    return true; // if no selection then disable everything
  }
}
