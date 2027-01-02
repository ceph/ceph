import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { CommonModule, DatePipe } from '@angular/common';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { ActivatedRoute, convertToParamMap, Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import { of } from 'rxjs';
import { CheckboxModule, GridModule, InputModule, SelectModule } from 'carbon-components-angular';

import { MultiClusterFormComponent } from './multi-cluster-form.component';
import { MultiClusterService } from '~/app/shared/api/multi-cluster.service';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { NotificationService } from '~/app/shared/services/notification.service';
import { SharedModule } from '~/app/shared/shared.module';

describe('MultiClusterFormComponent', () => {
  let component: MultiClusterFormComponent;
  let fixture: ComponentFixture<MultiClusterFormComponent>;
  let multiClusterService: MultiClusterService;
  let router: Router;
  let activatedRoute: ActivatedRoute;

  const MOCK_CONFIG_RESP = {
    hub_url: 'https://hub.example.com',
    config: {
      'remote-cluster-1': [
        {
          name: 'fsid-1',
          user: 'admin1',
          cluster_alias: 'remote-1-user1',
          url: 'https://1.2.3.4:8443',
          ssl_verify: true,
          ssl_certificate: 'cert1'
        },
        {
          name: 'fsid-1',
          user: 'admin2',
          cluster_alias: 'remote-1-user2',
          url: 'https://1.2.3.4:8443',
          ssl_verify: false,
          ssl_certificate: 'cert2'
        },
        {
          name: 'fsid-2',
          user: 'admin',
          cluster_alias: 'remote-2',
          url: 'https://5.6.7.8:8443',
          ssl_verify: true,
          ssl_certificate: ''
        }
      ]
    }
  };

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [
        SharedModule,
        CommonModule,
        FormsModule,
        CheckboxModule,
        GridModule,
        ReactiveFormsModule,
        InputModule,
        SelectModule,
        RouterTestingModule,
        HttpClientTestingModule
      ],
      declarations: [MultiClusterFormComponent],
      providers: [
        NgbActiveModal,
        NotificationService,
        CdDatePipe,
        DatePipe,
        {
          provide: ActivatedRoute,
          useValue: {
            snapshot: {
              paramMap: convertToParamMap({ name: 'fsid-1', user: 'admin2' })
            }
          }
        }
      ]
    }).compileComponents();

    fixture = TestBed.createComponent(MultiClusterFormComponent);
    component = fixture.componentInstance;
    multiClusterService = TestBed.inject(MultiClusterService);
    router = TestBed.inject(Router);
    activatedRoute = TestBed.inject(ActivatedRoute);
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('route params and cluster matching', () => {
    it('matches the cluster by both name and user when two users share one fsid', () => {
      let configCallback: (resp: any) => void;
      spyOn(multiClusterService, 'subscribe').and.callFake((fn: any) => {
        configCallback = fn;
        return of().subscribe();
      });

      component.ngOnInit();
      configCallback(MOCK_CONFIG_RESP);

      expect(component.cluster).toBeDefined();
      expect(component.cluster.name).toBe('fsid-1');
      expect(component.cluster.user).toBe('admin2');
      expect(component.cluster.cluster_alias).toBe('remote-1-user2');
    });

    it('patches Edit form with the matching user connection', () => {
      let configCallback: (resp: any) => void;
      spyOn(multiClusterService, 'subscribe').and.callFake((fn: any) => {
        configCallback = fn;
        return of().subscribe();
      });
      jest.spyOn(router, 'url', 'get').mockReturnValue('/multi-cluster/manage-clusters/edit');
      component.prepareFormForAction();

      component.ngOnInit();
      configCallback(MOCK_CONFIG_RESP);

      expect(component.action).toBe('Edit');
      expect(component.remoteClusterForm.getValue('clusterAlias')).toBe('remote-1-user2');
      expect(component.remoteClusterForm.getValue('username')).toBe('admin2');
      expect(component.remoteClusterForm.get('username').disabled).toBe(true);
      expect(component.remoteClusterForm.getValue('remoteClusterUrl')).toBe('https://1.2.3.4:8443');
      expect(component.remoteClusterForm.get('remoteClusterUrl').disabled).toBe(true);
      expect(component.remoteClusterForm.getValue('ssl')).toBe(false);
      expect(component.remoteClusterForm.getValue('ssl_cert')).toBe('cert2');
    });

    it('patches Reconnect form and disables clusterAlias, username, and url', () => {
      let configCallback: (resp: any) => void;
      spyOn(multiClusterService, 'subscribe').and.callFake((fn: any) => {
        configCallback = fn;
        return of().subscribe();
      });
      jest.spyOn(router, 'url', 'get').mockReturnValue('/multi-cluster/manage-clusters/reconnect');
      component.prepareFormForAction();

      component.ngOnInit();
      configCallback(MOCK_CONFIG_RESP);

      expect(component.action).toBe('Reconnect');
      expect(component.remoteClusterForm.getValue('clusterAlias')).toBe('remote-1-user2');
      expect(component.remoteClusterForm.get('clusterAlias').disabled).toBe(true);
      expect(component.remoteClusterForm.getValue('username')).toBe('admin2');
      expect(component.remoteClusterForm.get('username').disabled).toBe(true);
      expect(component.remoteClusterForm.getValue('remoteClusterUrl')).toBe('https://1.2.3.4:8443');
      expect(component.remoteClusterForm.get('remoteClusterUrl').disabled).toBe(true);
    });

    it('selects the other user when ActivatedRoute params point to admin1', () => {
      (activatedRoute.snapshot as any).paramMap = convertToParamMap({
        name: 'fsid-1',
        user: 'admin1'
      });
      let configCallback: (resp: any) => void;
      spyOn(multiClusterService, 'subscribe').and.callFake((fn: any) => {
        configCallback = fn;
        return of().subscribe();
      });

      component.ngOnInit();
      configCallback(MOCK_CONFIG_RESP);

      expect(component.cluster).toBeDefined();
      expect(component.cluster.name).toBe('fsid-1');
      expect(component.cluster.user).toBe('admin1');
      expect(component.cluster.cluster_alias).toBe('remote-1-user1');
    });
  });

  describe('checkClusterConnectionStatus', () => {
    it('sets cluster_connection_status keyed by <fsid>-<user>', () => {
      component.clustersData = [
        { name: 'fsid-1', user: 'admin1', cluster_alias: 'remote-1' },
        { name: 'fsid-1', user: 'admin2', cluster_alias: 'remote-1' },
        { name: 'fsid-1', user: 'admin3', cluster_alias: 'remote-1' },
        { name: 'local-fsid', user: 'admin', cluster_alias: 'local-cluster' }
      ] as any;
      component.clusterTokenStatus = {
        'fsid-1-admin1': { status: 0, time_left: 3600 },
        'fsid-1-admin2': { status: 1, time_left: 0 }
      };

      component.checkClusterConnectionStatus();

      expect(component.clustersData[0].cluster_connection_status).toBe(0);
      expect(component.clustersData[0].ttl).toBe(3600);
      expect(component.clustersData[1].cluster_connection_status).toBe(1);
      expect(component.clustersData[1].ttl).toBe(0);
      expect(component.clustersData[2].cluster_connection_status).toBe(2);
      expect(component.clustersData[3].cluster_connection_status).toBe(0);
    });
  });
});
