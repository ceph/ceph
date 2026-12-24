import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  inject,
  OnInit,
  ViewChild
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { ActivatedRoute, ParamMap } from '@angular/router';

import { PlacementPipe } from '~/app/ceph/cluster/services/placement.pipe';
import { NfsService } from '~/app/shared/api/nfs.service';
import { OverviewField } from '~/app/shared/components/resource-overview-card/resource-overview-card.component';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { DimlessBinaryPerSecondPipe } from '~/app/shared/pipes/dimless-binary-per-second.pipe';
import { FormatterService } from '~/app/shared/services/formatter.service';
import {
  NfsClusterResourceStateService,
  NfsClusterState
} from '~/app/shared/services/nfs-cluster-resource-state.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { NfsRateLimitComponent } from '../nfs-rate-limit/nfs-rate-limit.component';
import {
  formatNfsProtocol,
  getClusterStatus,
  NFS_CLUSTER_STATUS_MAP,
  NFSBwIopConfig,
  NfsType,
  QOSType
} from '../models/nfs-cluster-config';
import { NFSCluster, NFSClusterPlacement } from '../models/nfs.model';

@Component({
  selector: 'cd-nfs-cluster-resource-page',
  templateUrl: './nfs-cluster-resource-page.component.html',
  styleUrls: ['./nfs-cluster-resource-page.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class NfsClusterResourcePageComponent implements OnInit {
  @ViewChild(NfsRateLimitComponent) nfsRateLimitComponent!: NfsRateLimitComponent;

  private destroyRef = inject(DestroyRef);
  private placementPipe = inject(PlacementPipe);

  section = '';
  clusterId = '';
  selection: NFSCluster | undefined;
  qos: NFSBwIopConfig | null = null;
  loadError = false;
  overviewFields: OverviewField[] = [];
  isPerformanceLimitsOpen = false;
  isSaving = false;
  nfsType = NfsType;

  constructor(
    public actionLabels: ActionLabelsI18n,
    private route: ActivatedRoute,
    private nfsService: NfsService,
    private notificationService: NotificationService,
    private nfsClusterResourceStateService: NfsClusterResourceStateService,
    private dimlessBinaryPerSecond: DimlessBinaryPerSecondPipe,
    private formatterService: FormatterService
  ) {}

  ngOnInit(): void {
    this.route.data.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((data) => {
      this.section = data['section'] ?? 'overview';
    });

    this.route
      .parent!.paramMap.pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((pm: ParamMap) => {
        this.clusterId = pm.get('cluster_id') ?? '';
        this.loadError = false;
      });

    this.nfsClusterResourceStateService.state$
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((state: NfsClusterState) => {
        this.qos = state.qos;
        this.applyCluster(state.cluster);
      });
  }

  private applyCluster(cluster: NFSCluster | null): void {
    if (!this.clusterId) {
      this.selection = undefined;
      this.loadError = false;
      this.overviewFields = [];
      return;
    }

    this.selection = cluster || undefined;
    this.loadError = !cluster;
    this.overviewFields = cluster ? this.buildOverviewFields(cluster) : [];
  }

  openPerformanceLimits(): void {
    this.isPerformanceLimitsOpen = true;
  }

  closePerformanceLimits(): void {
    this.isPerformanceLimitsOpen = false;
  }

  savePerformanceLimits(): void {
    if (!this.selection || !this.nfsRateLimitComponent || this.qos === null) {
      return;
    }

    if (!this.nfsRateLimitComponent.showValidationErrors()) {
      return;
    }

    this.isSaving = true;

    const ratelimitBw: NFSBwIopConfig = this.nfsRateLimitComponent.getRateLimitFormValue();
    const ratelimitOpsValue: NFSBwIopConfig = this.nfsRateLimitComponent.getRateLimitOpsFormValue();

    const payload: NFSBwIopConfig = {
      ...ratelimitBw,
      ...ratelimitOpsValue,
      cluster_id: this.selection.name,
      qos_type: ratelimitBw?.qos_type || ratelimitOpsValue?.qos_type,
      enable_bw: !!ratelimitBw?.enable_qos,
      enable_ops: !!ratelimitOpsValue?.enable_ops,
      disable_qos: !ratelimitBw?.enable_qos,
      disable_ops: !ratelimitOpsValue?.enable_ops
    };
    delete payload.enable_qos;

    this.nfsService.applyClusterQos(payload).subscribe({
      next: () => {
        const notificationTitle = $localize`Cluster QoS Type Configured for '${this.selection.name}'`;
        this.notificationService.show(NotificationType.success, notificationTitle);
        this.nfsClusterResourceStateService.load(this.clusterId);
        this.isSaving = false;
        this.closePerformanceLimits();
      },
      error: () => {
        this.isSaving = false;
      }
    });
  }

  private buildOverviewFields(cluster: NFSCluster): OverviewField[] {
    const reportedStatus = getClusterStatus(cluster.backend);
    const clusterStatus = cluster.error && reportedStatus === 'Unknown' ? 'Error' : reportedStatus;
    const haEnabled =
      !!cluster.ingress_mode ||
      ['active-active', 'active-passive'].includes(cluster.deployment_type || '');

    const iopsOn = this.qos?.enable_iops_control ?? false;
    const bwOn = this.qos?.enable_bw_control ?? false;

    return [
      { label: $localize`Name`, value: cluster.name },
      {
        label: $localize`Status`,
        value: clusterStatus,
        type: 'status',
        status: NFS_CLUSTER_STATUS_MAP[clusterStatus].status
      },
      { label: $localize`Protocol`, value: this.formatProtocol(cluster) },
      {
        label: $localize`Service port`,
        value: cluster.port ?? cluster.backend?.find((backend) => backend.port != null)?.port ?? '-'
      },
      {
        label: $localize`High availability`,
        value: haEnabled ? $localize`Enabled` : $localize`Disabled`,
        type: 'status',
        status: haEnabled ? 'success' : 'danger'
      },
      ...(haEnabled
        ? [
            { label: $localize`Virtual IP address`, value: cluster.virtual_ip || '-' },
            { label: $localize`Ingress mode`, value: cluster.ingress_mode || '-' }
          ]
        : []),
      {
        label: $localize`Monitoring port`,
        value:
          cluster.monitoring_port ??
          cluster.backend?.find((backend) => backend.monitoring_port != null)?.monitoring_port ??
          '-'
      },
      ...(cluster.enable_rdma
        ? [{ label: $localize`RDMA port`, value: cluster.rdma_port ?? '-' }]
        : []),
      {
        label: $localize`Service instances`,
        value: this.serviceInstancesSummary(cluster)
      },
      { label: $localize`Placement`, value: this.formatPlacement(cluster.placement) },
      {
        label: $localize`IOPS Limit`,
        value: iopsOn ? $localize`Enabled` : $localize`Disabled`,
        tooltip: this.buildIopsTooltip()
      },
      {
        label: $localize`Bandwidth limit`,
        value: bwOn ? $localize`Enabled` : $localize`Disabled`,
        tooltip: this.buildBandwidthTooltip()
      }
    ];
  }

  private serviceInstancesSummary(cluster: NFSCluster): string {
    const total =
      cluster.placement?.count ?? cluster.placement?.hosts?.length ?? cluster.backend?.length ?? 0;
    const running = (cluster.backend ?? []).filter(
      (b) => b.status?.toLowerCase() === 'running'
    ).length;
    return total ? `${running} / ${total}` : '-';
  }

  private buildIopsTooltip(): string | undefined {
    if (!this.qos?.enable_iops_control) {
      return undefined;
    }
    const lines: string[] = [];
    const qosType = this.qos.qos_type || QOSType.PerShare;

    if (qosType === QOSType.PerShare || qosType === QOSType.PerSharePerClient) {
      if (this.qos.max_export_iops != null) {
        lines.push($localize`Shares max. IOPs: ${this.qos.max_export_iops}`);
      }
    }
    if (qosType === QOSType.PerClient || qosType === QOSType.PerSharePerClient) {
      if (this.qos.max_client_iops != null) {
        lines.push($localize`Clients max. IOPs: ${this.qos.max_client_iops}`);
      }
    }

    return lines.length > 0 ? lines.join('\n') : undefined;
  }

  private buildBandwidthTooltip(): string | undefined {
    if (!this.qos?.enable_bw_control) {
      return undefined;
    }
    const lines: string[] = [];
    const qosType = this.qos.qos_type || QOSType.PerShare;

    if (qosType === QOSType.PerShare || qosType === QOSType.PerSharePerClient) {
      lines.push($localize`Shares max. bandwidth:`);
      lines.push($localize`Read: ${this.formatBandwidth(this.qos.max_export_read_bw)}`);
      lines.push($localize`Write: ${this.formatBandwidth(this.qos.max_export_write_bw)}`);
    }
    if (qosType === QOSType.PerClient || qosType === QOSType.PerSharePerClient) {
      lines.push($localize`Clients max. bandwidth:`);
      lines.push($localize`Read: ${this.formatBandwidth(this.qos.max_client_read_bw)}`);
      lines.push($localize`Write: ${this.formatBandwidth(this.qos.max_client_write_bw)}`);
    }

    return lines.length > 0 ? lines.join('\n') : undefined;
  }

  private formatBandwidth(value: any): string {
    if (value == null || value === '') {
      return '-';
    }
    const bytes = typeof value === 'number' ? value : this.formatterService.toBytes(String(value));
    if (bytes == null || isNaN(bytes)) {
      return String(value);
    }
    return this.dimlessBinaryPerSecond.transform(bytes);
  }

  private formatProtocol(cluster: NFSCluster): string {
    return formatNfsProtocol(cluster.enable_nfsv3);
  }

  private formatPlacement(placement?: NFSClusterPlacement): string {
    if (!placement || !Object.keys(placement).length) {
      return '-';
    }
    const display = this.placementPipe.transform({ placement });
    return display || '-';
  }
}
