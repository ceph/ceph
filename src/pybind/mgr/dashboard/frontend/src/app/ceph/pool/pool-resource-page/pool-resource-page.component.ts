import { Component, OnDestroy, OnInit, ViewEncapsulation } from '@angular/core';
import { ActivatedRoute, ParamMap } from '@angular/router';

import _ from 'lodash';
import { forkJoin, of, Subscription } from 'rxjs';
import { finalize, switchMap } from 'rxjs/operators';

import { RefreshIntervalService } from '~/app/shared/services/refresh-interval.service';

import { PoolService } from '~/app/shared/api/pool.service';
import { ErasureCodeProfileService } from '~/app/shared/api/erasure-code-profile.service';
import { CdHelperClass } from '~/app/shared/classes/cd-helper.class';
import { OverviewField } from '~/app/shared/components/resource-overview-card/resource-overview-card.component';
import { ChartPoint } from '~/app/shared/models/area-chart-point';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { RbdConfigurationEntry } from '~/app/shared/models/configuration';
import { ErasureCodeProfile } from '~/app/shared/models/erasure-code-profile';
import { FormatterService } from '~/app/shared/services/formatter.service';
import {
  getPoolDataProtection,
  mapPoolApplications,
  Pool,
  PoolType,
  transformPgStatus
} from '../pool';
import { PoolStat, PoolStats } from '../pool-stat';
import { PoolOverviewModel } from '~/app/shared/models/pool-overview.model';
import { ENABLED_DISABLED_LABELS } from '~/app/shared/constants/app.constants';

type PoolResourceResult = [Pool, RbdConfigurationEntry[], ErasureCodeProfile[], Pool[]];
type RatePoint = [number, number] | number;

/** Lifecycle of the migration progress card. */
export enum PoolMigrationCardStatus {
  Active = 'active',
  Finished = 'finished'
}

/** Dedicated UI state for the migration progress card (independent of overviewModel). */
export interface PoolMigrationCard {
  status: PoolMigrationCardStatus;
  progress: number;
  objectsMigrated: number;
  objectsTotal: number;
  bytesMigrated: number;
  bytesTotal: number;
  migratingPgs: string;
  sourceName: string;
  targetName: string;
}

@Component({
  selector: 'cd-pool-resource-page',
  templateUrl: './pool-resource-page.component.html',
  styleUrls: ['./pool-resource-page.component.scss'],
  encapsulation: ViewEncapsulation.None,
  standalone: false
})
export class PoolResourcePageComponent implements OnInit, OnDestroy {
  readonly PoolMigrationCardStatus = PoolMigrationCardStatus;

  private sub = new Subscription();
  poolName = '';
  section = '';
  isOverviewLoading = false;
  poolOverviewFields: OverviewField[] = [];
  cacheTierColumns: Array<CdTableColumn> = [];
  poolDetails!: object;
  selectedPoolConfiguration: RbdConfigurationEntry[] = [];
  cacheTiers: Pool[] = [];
  overviewModel: PoolOverviewModel = {
    name: '',
    type: '',
    dataProtection: '',
    applications: [] as string[],
    pgStatus: '',
    crushRuleset: '',
    usageTotal: 0,
    usageUsed: null as number | null,
    usagePercent: '',
    usedCapacity: '',
    availableCapacity: '',
    totalCapacity: '',
    quotaLimit: '',
    isErasure: false,
    typeLabel: '',
    replicationSize: '',
    minSize: '',
    erasureK: '',
    erasureM: '',
    erasureTotal: '',
    erasurePlugin: '',
    failureDomain: '',
    readThroughput: '',
    readOps: '',
    readOpsChartData: [] as ChartPoint[],
    writeThroughput: '',
    writeOps: '',
    writeOpsChartData: [] as ChartPoint[],
    isMigrating: false,
    migrationObjectsMigrated: 0,
    migrationBytesMigrated: 0,
    migrationObjectsTotal: 0,
    migrationBytesTotal: 0,
    migrationProgress: 0,
    migrationMigratingPgs: '',
    migrationSourceName: '',
    migrationTargetName: ''
  };
  /**
   * Migration progress card. Kept separate from overviewModel so overview rebuilds
   * cannot hide a finished migration before the user dismisses it.
   */
  migrationCard: PoolMigrationCard | null = null;

  omittedPoolAttributes = ['cdExecuting', 'cdIsBinary', 'stats'];
  private readonly binaryUnits = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB', 'EiB', 'ZiB', 'YiB'];

  constructor(
    private route: ActivatedRoute,
    private poolService: PoolService,
    private erasureCodeProfileService: ErasureCodeProfileService,
    private formatter: FormatterService,
    private refreshIntervalService: RefreshIntervalService
  ) {
    this.cacheTierColumns = [
      { prop: 'pool_name', name: $localize`Name`, flexGrow: 3 },
      { prop: 'cache_mode', name: $localize`Cache Mode`, flexGrow: 2 },
      { prop: 'cache_min_evict_age', name: $localize`Min Evict Age`, flexGrow: 2 },
      { prop: 'cache_min_flush_age', name: $localize`Min Flush Age`, flexGrow: 2 },
      { prop: 'target_max_bytes', name: $localize`Target Max Bytes`, flexGrow: 2 },
      { prop: 'target_max_objects', name: $localize`Target Max Objects`, flexGrow: 2 }
    ];
  }

  ngOnInit(): void {
    this.section = this.route.snapshot.data['section'] ?? '';

    this.sub.add(
      this.route.parent?.paramMap
        .pipe(
          switchMap((pm: ParamMap) => {
            const name = pm.get('name') ?? '';
            if (name !== this.poolName) {
              this.poolName = name;
              // Restore any undismissed card (active or finished) so remounts don't drop it.
              this.migrationCard = this.restoreMigrationCard(name);
            }

            if (!this.poolName) {
              this.isOverviewLoading = false;
              this.poolOverviewFields = [];
              return of(null);
            }

            this.isOverviewLoading = true;
            this.poolOverviewFields = [];
            return forkJoin([
              this.poolService.get(this.poolName, true),
              this.poolService.getConfiguration(this.poolName),
              this.erasureCodeProfileService.list(),
              /* Fetch a list of pools ONLY for cache tiers */
              this.poolService.list([
                'pool',
                'pool_name',
                'cache_mode',
                'cache_min_evict_age',
                'cache_min_flush_age',
                'target_max_bytes',
                'target_max_objects'
              ])
            ]).pipe(finalize(() => (this.isOverviewLoading = false)));
          })
        )
        .subscribe((result: PoolResourceResult | null) => {
          if (!result) return;

          const [poolData, poolConf, ecProfiles, lightweightPoolList] = result;

          this.poolDetails = _.omit(poolData || {}, this.omittedPoolAttributes);
          this.selectedPoolConfiguration = poolConf || [];

          // Map the integer IDs from 'tiers' to the matching pools in the lightweight list
          const tierIds = Array.isArray(poolData?.tiers) ? poolData.tiers : [];
          this.cacheTiers = (lightweightPoolList || []).filter((item: Pool) =>
            tierIds.includes(item.pool)
          );

          const selectedErasureProfile = this.getErasureProfile(poolData, ecProfiles || []);
          this.poolOverviewFields = this.buildOverviewFields(poolData);
          this.overviewModel = this.buildOverviewModel(
            poolData,
            selectedErasureProfile,
            lightweightPoolList || []
          );
          this.updateMigrationCard(poolData, lightweightPoolList || []);

          CdHelperClass.updateChanged(this, {
            poolDetails: this.poolDetails,
            selectedPoolConfiguration: this.selectedPoolConfiguration,
            cacheTiers: this.cacheTiers,
            poolOverviewFields: this.poolOverviewFields,
            overviewModel: this.overviewModel
          });
        })
    );
    this.setupMigrationPolling();
  }

  ngOnDestroy(): void {
    this.sub.unsubscribe();
  }

  private setupMigrationPolling(): void {
    this.sub.add(
      this.refreshIntervalService.intervalData$
        .pipe(
          switchMap(() => {
            if (this.migrationCard?.status !== PoolMigrationCardStatus.Active || !this.poolName) {
              return of(null);
            }
            return this.poolService.get(this.poolName, true);
          })
        )
        .subscribe((poolData: Pool | null) => {
          if (!poolData) return;
          this.updateMigrationCard(poolData);
        })
    );
  }

  dismissMigration(): void {
    this.clearMigrationCard();
  }

  /**
   * Drive the migration card from live pool data.
   * - Active migration → show/update the card and persist (survives remount).
   * - Active (or restored active) → not migrating → freeze as finished until dismiss.
   * - Finished card → keep until the user clicks X.
   * - Never watched → stay hidden.
   */
  private updateMigrationCard(pool: Pool, pools: Pool[] = []): void {
    const stats = (pool.stats || {}) as PoolStats;
    const live = this.buildMigrationModel(pool, stats);
    const names = this.buildMigrationNames(pool, pools);
    const sourceName = names.migrationSourceName || this.migrationCard?.sourceName || '';
    const targetName = names.migrationTargetName || this.migrationCard?.targetName || this.poolName;

    if (live.isMigrating) {
      this.migrationCard = {
        status: PoolMigrationCardStatus.Active,
        progress: live.migrationProgress,
        objectsMigrated: live.migrationObjectsMigrated,
        objectsTotal: live.migrationObjectsTotal,
        bytesMigrated: live.migrationBytesMigrated,
        bytesTotal: live.migrationBytesTotal,
        migratingPgs: live.migrationMigratingPgs,
        sourceName,
        targetName
      };
      this.persistMigrationCard(this.migrationCard);
      return;
    }

    if (this.migrationCard?.status === PoolMigrationCardStatus.Active) {
      const objectsTotal = this.migrationCard.objectsTotal;
      const bytesTotal = this.migrationCard.bytesTotal;
      this.migrationCard = {
        ...this.migrationCard,
        status: PoolMigrationCardStatus.Finished,
        progress: 100,
        objectsMigrated: objectsTotal,
        bytesMigrated: bytesTotal,
        migratingPgs: '',
        sourceName,
        targetName
      };
      this.persistMigrationCard(this.migrationCard);
    }
  }

  private migrationStorageKey(poolName: string): string {
    return `cd.pool.migrationCard.${poolName}`;
  }

  private persistMigrationCard(card: PoolMigrationCard): void {
    if (!this.poolName) {
      return;
    }
    try {
      sessionStorage.setItem(this.migrationStorageKey(this.poolName), JSON.stringify(card));
    } catch {
      // Ignore quota / private-mode failures; in-memory card still works for this session.
    }
  }

  private restoreMigrationCard(poolName: string): PoolMigrationCard | null {
    if (!poolName) {
      return null;
    }
    try {
      const raw = sessionStorage.getItem(this.migrationStorageKey(poolName));
      if (!raw) {
        return null;
      }
      const card = JSON.parse(raw) as PoolMigrationCard;
      return card?.status === PoolMigrationCardStatus.Active ||
        card?.status === PoolMigrationCardStatus.Finished
        ? card
        : null;
    } catch {
      return null;
    }
  }

  private clearMigrationCard(): void {
    if (this.poolName) {
      try {
        sessionStorage.removeItem(this.migrationStorageKey(this.poolName));
      } catch {
        // ignore
      }
    }
    this.migrationCard = null;
  }

  private buildOverviewModel(
    pool?: Pool,
    erasureProfile?: ErasureCodeProfile,
    pools: Pool[] = []
  ): PoolOverviewModel {
    const poolData = (pool as Pool) || ({} as Pool);
    const stats = (poolData.stats || {}) as PoolStats;
    const usageUsed = this.getStatLatest(stats.bytes_used);
    const usageAvailable = this.getStatLatest(stats.avail_raw);
    const usageTotal =
      usageUsed !== null && usageAvailable !== null ? usageUsed + usageAvailable : null;
    const readOpsChartData = this.getRateChartData(stats.rd, $localize`Read Ops`);
    const writeOpsChartData = this.getRateChartData(stats.wr, $localize`Write Ops`);
    const isErasure = poolData.type === PoolType.ERASURE;
    const erasureK = _.isNumber(erasureProfile?.k) ? `${erasureProfile?.k}` : '';
    const erasureM = _.isNumber(erasureProfile?.m) ? `${erasureProfile?.m}` : '';
    const erasureTotal =
      _.isNumber(erasureProfile?.k) && _.isNumber(erasureProfile?.m)
        ? `${(erasureProfile?.k as number) + (erasureProfile?.m as number)}`
        : '';
    const typeLabel = isErasure ? $localize`Erasure Coded` : poolData.type || '';

    return {
      name: poolData.pool_name || this.poolName,
      type: poolData.type || '',
      typeLabel,
      dataProtection: getPoolDataProtection(poolData),
      applications: mapPoolApplications(poolData.application_metadata || []),
      pgStatus: transformPgStatus(poolData.pg_status),
      crushRuleset: poolData.crush_rule,
      usageTotal: usageTotal ?? 0,
      usageUsed,
      usagePercent:
        usageTotal && usageTotal > 0 && usageUsed !== null
          ? `${Math.round((usageUsed / usageTotal) * 1000) / 10}%`
          : '',
      usedCapacity: this.formatBytes(usageUsed),
      availableCapacity: this.formatBytes(usageAvailable),
      totalCapacity: this.formatBytes(usageTotal),
      quotaLimit:
        Number.isFinite(poolData.quota_max_bytes) && poolData.quota_max_bytes > 0
          ? this.formatBytes(poolData.quota_max_bytes)
          : '',
      isErasure,
      replicationSize: Number.isFinite(poolData.size) ? `${poolData.size}` : '',
      minSize: Number.isFinite(poolData.min_size) ? `${poolData.min_size}` : '',
      erasureK,
      erasureM,
      erasureTotal,
      erasurePlugin: erasureProfile?.plugin || '',
      failureDomain: erasureProfile?.['crush-failure-domain'] || '',
      readThroughput: this.formatRate(this.getStatRate(stats.rd_bytes), true) || '',
      readOps: this.formatRate(this.getStatRate(stats.rd), false) || '',
      readOpsChartData,
      writeThroughput: this.formatRate(this.getStatRate(stats.wr_bytes), true) || '',
      writeOps: this.formatRate(this.getStatRate(stats.wr), false) || '',
      writeOpsChartData,
      ...this.buildMigrationModel(poolData, stats),
      ...this.buildMigrationNames(poolData, pools)
    };
  }

  private buildMigrationNames(
    pool: Pool,
    pools: Pool[]
  ): Pick<PoolOverviewModel, 'migrationSourceName' | 'migrationTargetName'> {
    const nameOf = (id: number) => pools.find((item) => item.pool === id)?.pool_name ?? '';
    const poolName = pool.pool_name || this.poolName;

    if (pool.migration_src != null) {
      return { migrationSourceName: nameOf(pool.migration_src), migrationTargetName: poolName };
    }
    if (pool.migration_target != null) {
      return { migrationSourceName: poolName, migrationTargetName: nameOf(pool.migration_target) };
    }
    return { migrationSourceName: '', migrationTargetName: '' };
  }

  private buildMigrationModel(
    pool: Pool,
    stats: PoolStats
  ): Pick<
    PoolOverviewModel,
    | 'isMigrating'
    | 'migrationObjectsMigrated'
    | 'migrationBytesMigrated'
    | 'migrationObjectsTotal'
    | 'migrationBytesTotal'
    | 'migrationProgress'
    | 'migrationMigratingPgs'
  > {
    const isMigrating = pool.migration_src != null;
    const objMigrated = (stats as any)?.num_objects_migrated?.latest ?? 0;
    const bytesMigrated = (stats as any)?.num_bytes_migrated?.latest ?? 0;
    const objTotal = (stats as any)?.num_objects?.latest ?? 0;
    const bytesTotal = (stats as any)?.num_bytes?.latest ?? 0;
    const progress = objTotal > 0 ? Math.min(Math.round((objMigrated / objTotal) * 100), 100) : 0;

    return {
      isMigrating,
      migrationObjectsMigrated: objMigrated,
      migrationBytesMigrated: bytesMigrated,
      migrationObjectsTotal: objTotal,
      migrationBytesTotal: bytesTotal,
      migrationProgress: progress,
      migrationMigratingPgs: pool.migrating_pgs || ''
    };
  }

  private getErasureProfile(
    pool: Pool,
    profiles: ErasureCodeProfile[]
  ): ErasureCodeProfile | undefined {
    if (pool?.type !== PoolType.ERASURE || !pool?.erasure_code_profile) {
      return undefined;
    }

    return profiles.find((profile) => profile.name === pool.erasure_code_profile);
  }

  private buildOverviewFields(pool?: Pool): OverviewField[] {
    const poolData = (pool as Pool) || ({} as Pool);

    return [
      {
        label: $localize`Name`,
        value: poolData.pool_name || this.poolName
      },
      {
        label: $localize`Data Protection`,
        value: getPoolDataProtection(poolData)
      },
      {
        label: $localize`Applications`,
        values: mapPoolApplications(poolData.application_metadata || []),
        type: 'tags'
      },
      ...(poolData.type === PoolType.ERASURE
        ? [
            {
              label: $localize`EC optimizations`,
              helperText: $localize`Enables performance and capacity optimizations for this erasure-coded pool. Cannot be disabled once set.`,
              value: (poolData.flags_names || '').includes('ec_optimizations')
                ? ENABLED_DISABLED_LABELS.enabled
                : ENABLED_DISABLED_LABELS.disabled
            }
          ]
        : []),
      {
        label: $localize`PG Status`,
        value: transformPgStatus(poolData.pg_status)
      }
    ];
  }

  private getStatLatest(stat?: PoolStat): number | null {
    return Number.isFinite(stat?.latest) ? (stat as PoolStat).latest : null;
  }

  private getStatRate(stat?: PoolStat): number | null {
    return Number.isFinite(stat?.rate) ? (stat as PoolStat).rate : null;
  }

  private getRateChartData(stat: PoolStat | undefined, groupLabel: string): ChartPoint[] {
    if (!Array.isArray(stat?.rates)) {
      return [];
    }

    const fallbackStart = Date.now() - Math.max(stat.rates.length - 1, 0) * 60000;

    return stat.rates.reduce((points: ChartPoint[], point: RatePoint, index: number) => {
      const fallbackTimestamp = new Date(fallbackStart + index * 60000);

      if (Array.isArray(point)) {
        const rawTimestamp = Number(point[0]);
        const rawValue = Number(point[1]);

        if (Number.isFinite(rawValue)) {
          points.push({
            timestamp: Number.isFinite(rawTimestamp)
              ? new Date(rawTimestamp * 1000)
              : fallbackTimestamp,
            values: { [groupLabel]: rawValue }
          });
        }
        return points;
      }

      const rawValue = Number(point);

      if (Number.isFinite(rawValue)) {
        points.push({
          timestamp: fallbackTimestamp,
          values: { [groupLabel]: rawValue }
        });
      }

      return points;
    }, []);
  }

  private formatBytes(value?: number): string {
    return this.formatter.format_number(value, 1024, this.binaryUnits, 1);
  }

  private formatRate(value?: number, binary?: boolean): string {
    if (binary) {
      return `${this.formatter.format_number(value, 1024, this.binaryUnits, 1)}/s`;
    }

    if (value == null || !Number.isFinite(value)) {
      return '0/s';
    }

    return `${Math.round(value * 10) / 10}/s`;
  }
}
