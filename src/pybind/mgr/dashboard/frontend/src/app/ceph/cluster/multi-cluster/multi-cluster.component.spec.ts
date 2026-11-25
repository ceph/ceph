import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import { of } from 'rxjs';

import { MultiClusterComponent } from './multi-cluster.component';
import { MultiClusterService } from '~/app/shared/api/multi-cluster.service';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { SharedModule } from '~/app/shared/shared.module';

describe('MultiClusterComponent', () => {
  let component: MultiClusterComponent;
  let fixture: ComponentFixture<MultiClusterComponent>;
  let multiClusterService: MultiClusterService;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [HttpClientTestingModule, SharedModule],
      declarations: [MultiClusterComponent],
      providers: [NgbActiveModal, DimlessBinaryPipe]
    }).compileComponents();

    fixture = TestBed.createComponent(MultiClusterComponent);
    component = fixture.componentInstance;
    multiClusterService = TestBed.inject(MultiClusterService);
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('getConnectionStatus', () => {
    beforeEach(() => {
      component.clusterDetailsArray = [
        { name: 'fsid-1', user: 'admin1' },
        { name: 'fsid-1', user: 'admin2' },
        { name: 'fsid-2', user: 'admin' }
      ];
    });

    it('returns 0 if any connection for the fsid is connected (status 0)', () => {
      component.clusterTokenStatus = {
        'fsid-1-admin1': { status: 1 },
        'fsid-1-admin2': { status: 0 }
      };
      expect(component['getConnectionStatus']('fsid-1')).toBe(0);
    });

    it('returns the status of the first connection when none is connected (status 0)', () => {
      component.clusterTokenStatus = {
        'fsid-1-admin1': { status: 1 },
        'fsid-1-admin2': { status: 2 }
      };
      expect(component['getConnectionStatus']('fsid-1')).toBe(1);
    });

    it('returns undefined when no token status exists for the fsid', () => {
      component.clusterTokenStatus = {
        'fsid-2-admin': { status: 0 }
      };
      expect(component['getConnectionStatus']('fsid-1')).toBeUndefined();
    });

    it('returns undefined when clusterDetailsArray is empty or undefined', () => {
      component.clusterDetailsArray = [];
      component.clusterTokenStatus = {
        'fsid-1-admin1': { status: 0 }
      };
      expect(component['getConnectionStatus']('fsid-1')).toBeUndefined();
    });
  });

  describe('checkFederateMetricsStatus', () => {
    it('attempts passwordless reconnection when federation metric is down', () => {
      const reConnectSpy = spyOn(multiClusterService, 'reConnectCluster').and.returnValue(of(true));
      component.clusterDetailsArray = [
        {
          name: 'fsid-1',
          cluster_alias: 'remote-1',
          user: 'admin',
          url: 'https://1.2.3.4:8443',
          prometheus_url: 'https://1.2.3.4:9090',
          ssl_verify: true,
          ssl_certificate: 'cert1'
        }
      ];

      const federatedMetrics = [
        {
          metric: {
            instance: '1.2.3.4:9090'
          },
          value: [1234567890, '0']
        }
      ];

      component.checkFederateMetricsStatus(federatedMetrics);

      expect(reConnectSpy).toHaveBeenCalledWith(
        'https://1.2.3.4:8443',
        'admin',
        null,
        true,
        'cert1',
        'fsid-1'
      );
    });
  });
});
