import { Component, Input, NO_ERRORS_SCHEMA } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { ActivatedRoute, convertToParamMap } from '@angular/router';
import { BehaviorSubject, of } from 'rxjs';

@Component({
  selector: 'cd-nfs-list',
  template: '',
  standalone: false
})
class NfsListStubComponent {
  static instances = 0;

  @Input()
  clusterId: string;

  constructor() {
    NfsListStubComponent.instances += 1;
  }
}

import { PlacementPipe } from '~/app/ceph/cluster/services/placement.pipe';
import { NfsClusterResourceStateService } from '~/app/shared/services/nfs-cluster-resource-state.service';
import { NfsClusterResourcePageComponent } from './nfs-cluster-resource-page.component';
import { NfsService } from '~/app/shared/api/nfs.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { DimlessBinaryPerSecondPipe } from '~/app/shared/pipes/dimless-binary-per-second.pipe';
import { FormatterService } from '~/app/shared/services/formatter.service';
import { NFSBwIopConfig } from '../models/nfs-cluster-config';
import { NFSCluster } from '../models/nfs.model';
import { IngressMode } from '../nfs.constant';

describe('NfsClusterResourcePageComponent', () => {
  let component: NfsClusterResourcePageComponent;
  let fixture: ComponentFixture<NfsClusterResourcePageComponent>;
  let stateSubject: BehaviorSubject<{ cluster: NFSCluster | null; qos: NFSBwIopConfig | null }>;
  let nfsServiceSpy: {
    applyClusterQos: jest.Mock;
  };
  let notificationServiceSpy: { show: jest.Mock };
  let nfsClusterResourceStateServiceSpy: {
    state$: any;
    load: jest.Mock;
  };

  const activeCluster: NFSCluster = {
    name: 'demo-nfs-cluster',
    virtual_ip: null,
    port: 2049,
    monitoring_port: 9587,
    deployment_type: 'standalone',
    backend: [
      {
        hostname: 'host1',
        ip: '1.2.3.4',
        port: 2049,
        monitoring_port: 9587,
        status: 'running'
      }
    ],
    placement: { count: 10 }
  };

  /** Helper: emit a new cluster (with no QoS) into the state subject. */
  function emitCluster(cluster: NFSCluster | null) {
    stateSubject.next({ cluster, qos: null });
  }

  beforeEach(async () => {
    stateSubject = new BehaviorSubject({ cluster: activeCluster, qos: null });
    NfsListStubComponent.instances = 0;

    nfsServiceSpy = {
      applyClusterQos: jest.fn().mockReturnValue(of({}))
    };

    notificationServiceSpy = {
      show: jest.fn()
    };

    nfsClusterResourceStateServiceSpy = {
      state$: stateSubject.asObservable(),
      load: jest.fn()
    };

    await TestBed.configureTestingModule({
      declarations: [NfsClusterResourcePageComponent, NfsListStubComponent],
      providers: [
        PlacementPipe,
        ActionLabelsI18n,
        DimlessBinaryPerSecondPipe,
        FormatterService,
        {
          provide: NfsClusterResourceStateService,
          useValue: nfsClusterResourceStateServiceSpy
        },
        {
          provide: NfsService,
          useValue: nfsServiceSpy
        },
        {
          provide: NotificationService,
          useValue: notificationServiceSpy
        },
        {
          provide: ActivatedRoute,
          useValue: {
            data: of({ section: 'overview' }),
            parent: {
              paramMap: of(convertToParamMap({ cluster_id: 'demo-nfs-cluster' }))
            }
          }
        }
      ],
      schemas: [NO_ERRORS_SCHEMA]
    }).compileComponents();

    fixture = TestBed.createComponent(NfsClusterResourcePageComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should read section from route data', () => {
    expect(component.section).toBe('overview');
  });

  it('should build overview fields after init', () => {
    expect(component.overviewFields.find((f) => f.label === 'Name')?.value).toBe(
      'demo-nfs-cluster'
    );
    expect(component.overviewFields.find((f) => f.label === 'Status')?.value).toBe('Running');
    expect(component.overviewFields.find((f) => f.label === 'Status')?.status).toBe('success');
    expect(component.overviewFields.find((f) => f.label === 'Service port')?.value).toBe(2049);
    expect(component.overviewFields.find((f) => f.label === 'Monitoring port')?.value).toBe(9587);
    expect(component.overviewFields.find((f) => f.label === 'Protocol')?.value).toBe('NFSv4');
    expect(component.overviewFields.find((f) => f.label === 'Placement')?.value).toBe('count:10');
    expect(component.overviewFields.find((f) => f.label === 'Service instances')?.value).toBe(
      '1 / 10'
    );
    const haField = component.overviewFields.find((f) => f.label === 'High availability');
    expect(haField?.value).toBe('Disabled');
    expect(haField?.type).toBe('status');
    expect(haField?.status).toBe('danger');
  });

  it('should format hosts and label placement like the cluster table', () => {
    emitCluster({
      ...activeCluster,
      placement: { count: 2, hosts: ['host1', 'host2'] }
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Placement')?.value).toBe(
      'host1;host2;count:2'
    );

    emitCluster({
      ...activeCluster,
      placement: { label: 'nfs' }
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Placement')?.value).toBe('label:nfs');
  });

  it('should map Unknown cluster status to info status tone', () => {
    emitCluster({
      name: 'test1',
      virtual_ip: null,
      deployment_type: 'standalone',
      backend: [],
      placement: { count: 1 }
    });
    fixture.detectChanges();

    const statusField = component.overviewFields.find((f) => f.label === 'Status');
    expect(statusField?.value).toBe('Unknown');
    expect(statusField?.type).toBe('status');
    expect(statusField?.status).toBe('info');
  });

  it('should show ingress details when high availability is enabled', () => {
    emitCluster({
      ...activeCluster,
      virtual_ip: '10.20.0.100',
      deployment_type: 'active-active',
      ingress_mode: IngressMode.HaproxyProtocol
    });
    fixture.detectChanges();

    expect(component.overviewFields.find((f) => f.label === 'Virtual IP address')?.value).toBe(
      '10.20.0.100'
    );
    expect(component.overviewFields.find((f) => f.label === 'Ingress mode')?.value).toBe(
      IngressMode.HaproxyProtocol
    );
  });

  it('should show NFSv3 and NFSv4 when enable_nfsv3 is set', () => {
    emitCluster({ ...activeCluster, enable_nfsv3: true });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Protocol')?.value).toBe(
      'NFSv3, NFSv4'
    );
  });

  it('should use backend port when top-level port is missing', () => {
    emitCluster({
      name: 'standalone-nfs',
      virtual_ip: null,
      deployment_type: 'standalone',
      backend: [
        {
          hostname: 'host1',
          ip: '1.2.3.4',
          port: 12049,
          monitoring_port: 9588,
          status: 'running'
        }
      ],
      placement: {}
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Service port')?.value).toBe(12049);
    expect(component.overviewFields.find((f) => f.label === 'Monitoring port')?.value).toBe(9588);
  });

  it('should show RDMA port only when RDMA is enabled', () => {
    expect(component.overviewFields.find((f) => f.label === 'RDMA port')).toBeUndefined();

    emitCluster({
      ...activeCluster,
      enable_rdma: true,
      rdma_port: 20049
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'RDMA port')?.value).toBe(20049);
  });

  it('should show dash when no service port is available', () => {
    emitCluster({
      name: 'standalone-nfs',
      virtual_ip: null,
      deployment_type: 'standalone',
      backend: [{ hostname: 'host1', ip: '1.2.3.4', status: 'running' }],
      placement: {}
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Service port')?.value).toBe('-');
  });

  it('should show host_pattern placement as a string', () => {
    emitCluster({ ...activeCluster, placement: { host_pattern: 'nfs-*' } });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Placement')?.value).toBe(
      'host_pattern:nfs-*'
    );
  });

  it('should show host_pattern placement from pattern object', () => {
    emitCluster({
      ...activeCluster,
      placement: { host_pattern: { pattern: 'nfs-.*', pattern_type: 'regex' } }
    });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Placement')?.value).toBe(
      'host_pattern:nfs-.*'
    );
  });

  it('should recreate the shares list when the cluster name changes', () => {
    expect(NfsListStubComponent.instances).toBe(1);

    emitCluster({
      ...activeCluster,
      port: 2050
    });
    fixture.detectChanges();
    expect(NfsListStubComponent.instances).toBe(1);

    emitCluster({
      ...activeCluster,
      name: 'other-cluster'
    });
    fixture.detectChanges();
    expect(NfsListStubComponent.instances).toBe(2);
    expect(fixture.nativeElement.querySelector('cd-nfs-list')).toBeTruthy();
  });

  it('should show cluster settings when cluster info fails', () => {
    emitCluster({
      name: 'demo-nfs-cluster',
      virtual_ip: null,
      backend: [],
      placement: {},
      error: 'failed to describe service'
    });
    fixture.detectChanges();

    expect(component.loadError).toBe(false);
    expect(component.selection?.error).toBe('failed to describe service');
    expect(component.overviewFields.find((field) => field.label === 'Status')?.value).toBe('Error');
    expect(component.overviewFields.find((field) => field.label === 'Protocol')?.value).toBe(
      'NFSv4'
    );
    expect(component.overviewFields.find((field) => field.label === 'Placement')?.value).toBe('-');
    expect(fixture.nativeElement.querySelector('cd-resource-overview-card')).toBeTruthy();
    expect(fixture.nativeElement.textContent).toContain('failed to describe service');
  });

  it('should keep cluster details when cluster info includes an error', () => {
    emitCluster({
      ...activeCluster,
      backend: [{ hostname: 'host1', ip: '1.2.3.4', status: 'error' }],
      placement: { hosts: ['host1'] },
      error: 'failed to resolve host2'
    });
    fixture.detectChanges();

    expect(component.overviewFields.find((field) => field.label === 'Name')?.value).toBe(
      'demo-nfs-cluster'
    );
    expect(component.overviewFields.find((field) => field.label === 'Status')?.value).toBe(
      'Stopped'
    );
    expect(component.overviewFields.find((field) => field.label === 'Service port')?.value).toBe(
      2049
    );
    expect(component.overviewFields.find((field) => field.label === 'Placement')?.value).toBe(
      'host1'
    );
    expect(fixture.nativeElement.textContent).toContain('failed to resolve host2');
  });

  it('should show IOPS Limit Disabled when qos is null', () => {
    expect(component.overviewFields.find((f) => f.label === 'IOPS Limit')?.value).toBe('Disabled');
    expect(component.overviewFields.find((f) => f.label === 'Bandwidth limit')?.value).toBe(
      'Disabled'
    );
  });

  it('should show IOPS Limit Enabled when enable_iops_control is true', () => {
    stateSubject.next({ cluster: activeCluster, qos: { enable_iops_control: true } });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'IOPS Limit')?.value).toBe('Enabled');
  });

  it('should build IOPS tooltip for PerShare qos_type', () => {
    stateSubject.next({
      cluster: activeCluster,
      qos: {
        enable_iops_control: true,
        qos_type: 'PerShare',
        max_export_iops: 5400
      }
    });
    fixture.detectChanges();
    const iopsField = component.overviewFields.find((f) => f.label === 'IOPS Limit');
    expect(iopsField?.value).toBe('Enabled');
    expect(iopsField?.tooltip).toBe('Shares max. IOPs: 5400');
  });

  it('should build IOPS tooltip for PerShare_PerClient qos_type', () => {
    stateSubject.next({
      cluster: activeCluster,
      qos: {
        enable_iops_control: true,
        qos_type: 'PerShare_PerClient',
        max_export_iops: 5400,
        max_client_iops: 8000
      }
    });
    fixture.detectChanges();
    const iopsField = component.overviewFields.find((f) => f.label === 'IOPS Limit');
    expect(iopsField?.value).toBe('Enabled');
    expect(iopsField?.tooltip).toBe('Shares max. IOPs: 5400\nClients max. IOPs: 8000');
  });

  it('should show Bandwidth limit Enabled when enable_bw_control is true', () => {
    stateSubject.next({ cluster: activeCluster, qos: { enable_bw_control: true } });
    fixture.detectChanges();
    expect(component.overviewFields.find((f) => f.label === 'Bandwidth limit')?.value).toBe(
      'Enabled'
    );
  });

  it('should build Bandwidth tooltip for PerShare_PerClient qos_type', () => {
    stateSubject.next({
      cluster: activeCluster,
      qos: {
        enable_bw_control: true,
        qos_type: 'PerShare_PerClient',
        max_export_read_bw: 500 * 1024 * 1024,
        max_export_write_bw: 600 * 1024 * 1024,
        max_client_read_bw: 500 * 1024 * 1024,
        max_client_write_bw: 600 * 1024 * 1024
      }
    });
    fixture.detectChanges();
    const bwField = component.overviewFields.find((f) => f.label === 'Bandwidth limit');
    expect(bwField?.value).toBe('Enabled');
    expect(bwField?.tooltip).toBe(
      'Shares max. bandwidth:\nRead: 500 MiB/s\nWrite: 600 MiB/s\nClients max. bandwidth:\nRead: 500 MiB/s\nWrite: 600 MiB/s'
    );
  });

  it('should toggle performance limits side panel', () => {
    expect(component.isPerformanceLimitsOpen).toBe(false);
    component.openPerformanceLimits();
    expect(component.isPerformanceLimitsOpen).toBe(true);
    component.closePerformanceLimits();
    expect(component.isPerformanceLimitsOpen).toBe(false);
  });

  it('should save performance limits and reload state on success', () => {
    // {} means QoS loaded but unconfigured; null would mean the GET failed.
    stateSubject.next({ cluster: activeCluster, qos: {} });
    component.openPerformanceLimits();
    component.nfsRateLimitComponent = {
      showValidationErrors: jest.fn().mockReturnValue(true),
      getRateLimitFormValue: jest.fn().mockReturnValue({
        enable_qos: true,
        qos_type: 'PerShare',
        max_export_read_bw: 1024,
        max_export_write_bw: 2048
      }),
      getRateLimitOpsFormValue: jest.fn().mockReturnValue({
        enable_ops: false,
        qos_type: 'PerShare',
        max_export_iops: 0
      })
    } as any;

    component.savePerformanceLimits();

    expect(nfsServiceSpy.applyClusterQos).toHaveBeenCalledWith({
      cluster_id: 'demo-nfs-cluster',
      qos_type: 'PerShare',
      max_export_read_bw: 1024,
      max_export_write_bw: 2048,
      max_export_iops: 0,
      enable_bw: true,
      enable_ops: false,
      disable_qos: false,
      disable_ops: true
    });
    expect(notificationServiceSpy.show).toHaveBeenCalledWith(
      NotificationType.success,
      expect.any(String)
    );
    expect(nfsClusterResourceStateServiceSpy.load).toHaveBeenCalledWith('demo-nfs-cluster');
    expect(component.isPerformanceLimitsOpen).toBe(false);
  });

  it('should not save performance limits if validation fails', () => {
    component.openPerformanceLimits();
    component.nfsRateLimitComponent = {
      showValidationErrors: jest.fn().mockReturnValue(false),
      getRateLimitFormValue: jest.fn(),
      getRateLimitOpsFormValue: jest.fn()
    } as any;

    component.savePerformanceLimits();

    expect(nfsServiceSpy.applyClusterQos).not.toHaveBeenCalled();
    expect(component.isPerformanceLimitsOpen).toBe(true);
  });

  it('should not save performance limits when QoS failed to load', () => {
    component.qos = null;
    component.openPerformanceLimits();
    component.nfsRateLimitComponent = {
      showValidationErrors: jest.fn().mockReturnValue(true),
      getRateLimitFormValue: jest.fn(),
      getRateLimitOpsFormValue: jest.fn()
    } as any;

    component.savePerformanceLimits();

    expect(nfsServiceSpy.applyClusterQos).not.toHaveBeenCalled();
  });

  it('should set loadError when cluster is missing', () => {
    emitCluster(null);
    fixture.detectChanges();
    expect(component.loadError).toBe(true);
    expect(component.selection).toBeUndefined();
    expect(component.overviewFields.length).toBe(0);
  });
});
