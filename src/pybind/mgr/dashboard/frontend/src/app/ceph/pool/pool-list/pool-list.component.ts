import { Component, OnInit, TemplateRef, ViewChild, ViewEncapsulation } from '@angular/core';

import _ from 'lodash';
import { BehaviorSubject, EMPTY } from 'rxjs';
import { map, mergeMap } from 'rxjs/operators';

import { PgCategoryService } from '~/app/ceph/shared/pg-category.service';
import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { ErasureCodeProfileService } from '~/app/shared/api/erasure-code-profile.service';
import { PoolService } from '~/app/shared/api/pool.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { TableStatusViewCache } from '~/app/shared/classes/table-status-view-cache';
import { ConfirmationModalComponent } from '~/app/shared/components/confirmation-modal/confirmation-modal.component';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';
import { DeleteGuardModalComponent } from '~/app/shared/components/delete-guard-modal/delete-guard-modal.component';
import { ActionLabelsI18n, URLVerbs } from '~/app/shared/constants/app.constants';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { Icons } from '~/app/shared/enum/icons.enum';
import { ViewCacheStatus } from '~/app/shared/enum/view-cache-status.enum';
import { CdTableAction } from '~/app/shared/models/cd-table-action';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { ErasureCodeProfile } from '~/app/shared/models/erasure-code-profile';
import { ExecutingTask } from '~/app/shared/models/executing-task';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { TaskListService } from '~/app/shared/services/task-list.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { URLBuilderService } from '~/app/shared/services/url-builder.service';
import {
  EXPERIMENTAL_FEATURES_CONFIG,
  getActiveMigrationSourceIds,
  getPoolBusyReason,
  isPoolInActiveMigration,
  isPoolMigrationFlagEnabled,
  isReleaseAtLeast,
  MIN_POOL_MIGRATION_RELEASE,
  mapPoolApplications,
  Pool,
  PoolAction,
  PoolType,
  transformPgStatus
} from '../pool';
import { PoolStat, PoolStats } from '../pool-stat';
import { PoolMigrationClusterSettingsModalComponent } from '../pool-migration-cluster-settings-modal/pool-migration-cluster-settings-modal.component';
import { PoolBusyModalComponent } from '../pool-busy-modal/pool-busy-modal.component';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { DeletionImpact } from '~/app/shared/enum/delete-confirmation-modal-impact.enum';
import { Router } from '@angular/router';

const BASE_URL = 'pool';
const POOL_CONFIG = 'mon_allow_pool_delete';
const SHOW_INTERNAL_POOLS_KEY = 'dashboard_show_internal_pools';

interface PoolTaskMetadata {
  pool_name: string;
}

@Component({
  selector: 'cd-pool-list',
  templateUrl: './pool-list.component.html',
  providers: [
    TaskListService,
    { provide: URLBuilderService, useValue: new URLBuilderService(BASE_URL) }
  ],
  styleUrls: ['./pool-list.component.scss'],
  encapsulation: ViewEncapsulation.None,
  standalone: false
})
export class PoolListComponent extends ListWithDetails implements OnInit {
  @ViewChild(TableComponent)
  table!: TableComponent;
  @ViewChild('poolNameTpl', { static: true })
  poolNameTpl!: TemplateRef<any>;

  @ViewChild('poolConfigurationSourceTpl')
  poolConfigurationSourceTpl!: TemplateRef<any>;

  @ViewChild('poolEnableTpl', { static: true })
  poolEnableTpl!: TemplateRef<any>;

  @ViewChild('poolNoPermsTpl', { static: true })
  poolNoPermsTpl!: TemplateRef<any>;

  @ViewChild('osdReleaseTpl', { static: true })
  osdReleaseTpl!: TemplateRef<any>;

  allPools: Pool[] = [];
  pools: Pool[] = [];
  showInternalPools = localStorage.getItem(SHOW_INTERNAL_POOLS_KEY) === 'true';
  columns: CdTableColumn[] = [];
  selection = new CdTableSelection();
  executingTasks: ExecutingTask[] = [];
  permissions: Permissions;
  tableActions: CdTableAction[] = [];
  tableStatus = new TableStatusViewCache();
  cacheTiers: any[] = [];
  monAllowPoolDelete$ = new BehaviorSubject<boolean>(false);
  ecProfileList: ErasureCodeProfile[] = [];
  viewUrl = '/pool/view';

  constructor(
    private poolService: PoolService,
    private taskWrapper: TaskWrapperService,
    private ecpService: ErasureCodeProfileService,
    private authStorageService: AuthStorageService,
    public taskListService: TaskListService,
    private modalService: ModalCdsService,
    private pgCategoryService: PgCategoryService,
    private urlBuilder: URLBuilderService,
    private configurationService: ConfigurationService,
    public actionLabels: ActionLabelsI18n,
    private router: Router
  ) {
    super();
    this.permissions = this.authStorageService.getPermissions();
    this.tableActions = [
      {
        permission: 'create',
        icon: Icons.add,
        routerLink: () => this.urlBuilder.getCreate(),
        name: this.actionLabels.CREATE
      },
      {
        permission: 'update',
        icon: Icons.edit,
        click: () => this.editPool(),
        disable: (selection: CdTableSelection) => !selection.hasSingleSelection,
        name: this.actionLabels.EDIT
      },
      {
        permission: 'create',
        icon: Icons.exchange,
        click: () => this.migratePool(),
        disable: (selection: CdTableSelection) => !selection.hasSingleSelection,
        name: this.actionLabels.MIGRATE
      },
      {
        permission: 'delete',
        icon: Icons.destroy,
        click: () => this.deletePoolModal(),
        disable: (selection: CdTableSelection) => !selection.hasSingleSelection,
        name: this.actionLabels.DELETE
      }
    ];

    // Note, we need read permissions to get the 'mon_allow_pool_delete'
    // configuration option.
    if (this.permissions.configOpt.read) {
      this.configurationService.get(POOL_CONFIG).subscribe((data: any) => {
        if (_.has(data, 'value')) {
          const monSection = _.find(data.value, (v) => {
            return v.section === 'mon';
          }) || { value: false };
          this.monAllowPoolDelete$.next(monSection.value === 'true');
        }
      });
    }
  }

  ngOnInit() {
    this.columns = [
      {
        prop: 'pool_name',
        name: $localize`Name`,
        flexGrow: 2,
        cellTemplate: this.poolNameTpl
      },
      {
        prop: 'data_protection',
        name: $localize`Data Protection`,
        cellTransformation: CellTemplate.tag,
        customTemplateConfig: {
          class: 'tag-background-gray'
        },
        flexGrow: 1.3
      },
      {
        prop: 'application_metadata',
        name: $localize`Applications`,
        cellTransformation: CellTemplate.tag,
        customTemplateConfig: {
          class: 'tag-background-primary'
        },
        flexGrow: 1.5
      },
      {
        prop: 'pg_status',
        name: $localize`PG Status`,
        flexGrow: 3,
        className: 'pool-pg-status-col',
        cellClass: ({ row, column, value }): any => {
          return this.getPgStatusCellClass(row, column, value);
        }
      }
    ];

    this.taskListService.init(
      () =>
        this.ecpService.list().pipe(
          mergeMap((ecProfileList: ErasureCodeProfile[]) => {
            this.ecProfileList = ecProfileList;
            return this.poolService.getList();
          })
        ),
      (resp: Pool[]) => resp,
      (pools: Pool[]) => {
        this.allPools = this.transformPoolsData(pools);
        this.filterPools();
        this.tableStatus = new TableStatusViewCache();
      },
      () => {
        this.table.reset(); // Disable loading indicator.
        this.tableStatus = new TableStatusViewCache(ViewCacheStatus.ValueException);
      },
      (task) => task.name.startsWith(`${BASE_URL}/`),
      (pool: Pool, task) => (task.metadata as PoolTaskMetadata).pool_name === pool.pool_name,
      { default: (metadata: PoolTaskMetadata) => new Pool(metadata.pool_name) }
    );
  }

  updateSelection(selection: CdTableSelection) {
    this.selection = selection;
  }

  editPool() {
    const selected = this.selection.first();
    if (!selected) {
      return;
    }

    this.withLatestPoolState(selected.pool_name, (pool) => {
      const busyReason = getPoolBusyReason(pool, getActiveMigrationSourceIds(this.pools));
      if (busyReason) {
        this.modalService.show(PoolBusyModalComponent, {
          reason: busyReason,
          taskDescription: pool.cdExecuting,
          action: PoolAction.EDIT
        });
        return;
      }
      this.router.navigate([`/pool/${URLVerbs.EDIT}`, pool.pool_name]);
    });
  }

  deletePoolModal() {
    const selected = this.selection.first();
    if (!selected) {
      return;
    }

    this.withLatestPoolState(selected.pool_name, (pool) => {
      this.deletePoolModalForPool(pool);
    });
  }

  private deletePoolModalForPool(pool: Pool) {
    const busyReason = getPoolBusyReason(pool, getActiveMigrationSourceIds(this.pools));
    if (busyReason) {
      this.modalService.show(PoolBusyModalComponent, {
        reason: busyReason,
        taskDescription: pool.cdExecuting,
        action: PoolAction.DELETE
      });
      return;
    }

    const name = pool.pool_name;
    if (!this.monAllowPoolDelete$.getValue()) {
      if (this.permissions.configOpt.read && this.permissions.pool.read) {
        this.modalService.show(ConfirmationModalComponent, {
          titleText: $localize`Can't delete ${name}`,
          buttonText: $localize`Enable`,
          bodyTpl: this.poolEnableTpl,
          warning: true,
          onSubmit: () => this.enablePoolDeletion()
        });
      } else {
        this.modalService.show(DeleteGuardModalComponent, {
          resourceName: name,
          resourceType: $localize`Pool`,
          bodyTemplate: this.poolNoPermsTpl
        });
      }
      return;
    }
    this.modalService.show(DeleteConfirmationModalComponent, {
      impact: DeletionImpact.high,
      itemDescription: $localize`Pool`,
      itemNames: [name],
      submitActionObservable: () =>
        this.taskWrapper.wrapTaskAroundCall({
          task: new FinishedTask(`${BASE_URL}/${URLVerbs.DELETE}`, { pool_name: name }),
          call: this.poolService.delete(name)
        })
    });
  }

  /**
   * Migration prerequisites are verified in order. The first unmet one shows
   * its own modal and stops the flow.
   */
  migratePool() {
    this.poolService
      .getInfo()
      .pipe(
        mergeMap((info: any) => {
          if (!isReleaseAtLeast(info?.require_osd_release || '', MIN_POOL_MIGRATION_RELEASE)) {
            this.modalService.show(ConfirmationModalComponent, {
              titleText: $localize`Cannot migrate pool`,
              buttonText: $localize`Go to upgrade page`,
              bodyTpl: this.osdReleaseTpl,
              warning: true,
              onSubmit: () => {
                this.modalService.dismissAll();
                this.router.navigate(['/upgrade']);
              }
            });
            return EMPTY;
          }
          return this.configurationService
            .get(EXPERIMENTAL_FEATURES_CONFIG)
            .pipe(map((config) => ({ info, config })));
        })
      )
      .subscribe(({ info, config }) => {
        const flagValue = this.configurationService.getValue(config, 'global');
        const needsFlag = !isPoolMigrationFlagEnabled(flagValue);
        const needsMinCompatClient = !isReleaseAtLeast(
          info?.require_min_compat_client || '',
          MIN_POOL_MIGRATION_RELEASE
        );

        if (needsFlag || needsMinCompatClient) {
          this.modalService.show(PoolMigrationClusterSettingsModalComponent, {
            needsFlag,
            needsMinCompatClient,
            flagValue,
            onComplete: () => this.goToMigrateForm()
          });
          return;
        }
        this.goToMigrateForm();
      });
  }

  private goToMigrateForm() {
    const selected = this.selection.first();
    if (!selected) {
      return;
    }

    this.withLatestPoolState(selected.pool_name, (pool) => {
      const busyReason = getPoolBusyReason(pool, getActiveMigrationSourceIds(this.pools));
      if (busyReason) {
        this.modalService.show(PoolBusyModalComponent, {
          reason: busyReason,
          taskDescription: pool.cdExecuting,
          action: PoolAction.MIGRATE
        });
        return;
      }
      this.router.navigate([`/pool/${URLVerbs.MIGRATE}`, pool.pool_name]);
    });
  }

  /**
   * Re-fetch pools before gating actions on busy state so a recently finished
   * pg_num/pgp_num convergence is not missed because the table row is stale.
   */
  private withLatestPoolState(poolName: string, next: (pool: Pool) => void): void {
    this.poolService.getList().subscribe((pools: Pool[]) => {
      this.allPools = this.transformPoolsData(pools);
      this.filterPools();
      const pool = this.allPools.find((item) => item.pool_name === poolName);
      if (!pool) {
        return;
      }
      this.selection.selected = [pool];
      next(pool);
    });
  }

  enablePoolDeletion() {
    this.configurationService
      .create({
        name: POOL_CONFIG,
        value: [{ section: 'mon', value: true }],
        force_update: false
      })
      .subscribe(() => {
        this.monAllowPoolDelete$.next(true);
        this.modalService.dismissAll();
      });
  }

  getPgStatusCellClass(_row: any, _column: any, value: string): object {
    return {
      'text-right': true,
      [`pg-${this.pgCategoryService.getTypeByStates(value)}`]: true
    };
  }

  filterPools() {
    this.pools = this.showInternalPools
      ? [...this.allPools]
      : this.allPools.filter((pool) => !pool.pool_name.startsWith('.'));
  }

  onToggleInternalPools(checked: boolean) {
    this.showInternalPools = checked;
    localStorage.setItem(SHOW_INTERNAL_POOLS_KEY, String(checked));
    this.table?.onPageChange(1);
    this.filterPools();
  }

  getErasureCodeProfile(erasureCodeProfile: string) {
    let ecpInfo = '';
    _.forEach(this.ecProfileList, (ecpKey) => {
      if (ecpKey['name'] === erasureCodeProfile) {
        ecpInfo = `EC: ${ecpKey['k']}+${ecpKey['m']}`;
      }
    });
    return ecpInfo;
  }

  transformPoolsData(pools: Pool[]): Pool[] {
    const requiredStats = [
      'bytes_used',
      'max_avail',
      'avail_raw',
      'percent_used',
      'rd_bytes',
      'wr_bytes',
      'rd',
      'wr'
    ];
    const emptyStat: PoolStat = { latest: 0, rate: 0, rates: [] };
    const activeSourceIds = getActiveMigrationSourceIds(pools);

    _.forEach(pools, (pool: Pool) => {
      pool['pg_status'] = transformPgStatus(pool['pg_status']);
      const stats: PoolStats = {};
      _.forEach(requiredStats, (stat) => {
        stats[stat] = pool.stats?.[stat] ? pool.stats[stat] : emptyStat;
      });
      pool['stats'] = stats;
      pool['usage'] = stats.percent_used?.latest ?? 0;

      if (!pool.cdExecuting) {
        if (isPoolInActiveMigration(pool, activeSourceIds)) {
          pool['cdExecuting'] = 'Migrating';
        } else if (
          pool.pg_num + pool.pg_placement_num !==
          pool.pg_num_target + pool.pg_placement_num_target
        ) {
          pool['cdExecuting'] = 'Updating';
        }
      }

      pool['migrationTag'] = this.getMigrationTag(pool, activeSourceIds);

      ['rd_bytes', 'wr_bytes'].forEach((stat) => {
        const statData = pool.stats?.[stat] || emptyStat;
        statData.rates = statData.rates.map((point: any) => point[1]);
        const poolStats = pool.stats || (pool.stats = {} as PoolStats);
        poolStats[stat] = statData;
      });
      pool.cdIsBinary = true;

      if (pool['type'] === PoolType.ERASURE) {
        const erasureCodeProfile = pool['erasure_code_profile'];
        pool['data_protection'] = this.getErasureCodeProfile(erasureCodeProfile);
      }
      if (pool['type'] === PoolType.REPLICATED) {
        pool['data_protection'] = `replica: ×${pool['size']}`;
      }

      pool['application_metadata'] = mapPoolApplications(pool.application_metadata || []);
    });

    return pools;
  }

  getSelectionTiers() {
    if (typeof this.expandedRow !== 'undefined') {
      const cacheTierIds = this.expandedRow['tiers'];
      this.cacheTiers = this.pools.filter((pool) => cacheTierIds.includes(pool.pool));
    }
  }

  setExpandedRow(expandedRow: any) {
    super.setExpandedRow(expandedRow);
    this.getSelectionTiers();
  }

  private getMigrationTag(
    pool: Pool,
    activeSourceIds: Set<number>
  ): { label: string; cssClass: string } | null {
    if (!isPoolInActiveMigration(pool, activeSourceIds)) {
      return null;
    }

    const hasMigrationError = pool['pg_status']
      ?.toString()
      .match(/migration_(toofull|unfound|error)/);

    if (hasMigrationError) {
      return { label: $localize`Migration Error`, cssClass: 'tag-danger' };
    }
    // Only the stub that is the source of the current migration is tagged.
    if (pool.migration_src == null && pool.migration_target != null) {
      return { label: $localize`Migration stub`, cssClass: 'tag-background-gray' };
    }

    return { label: $localize`Migrating`, cssClass: 'tag-info' };
  }
}
