import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { By } from '@angular/platform-browser';
import { RouterTestingModule } from '@angular/router/testing';

import { SimplebarAngularModule } from 'simplebar-angular';
import { of } from 'rxjs';

import { Permission, Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import {
  Features,
  FeatureTogglesMap,
  FeatureTogglesService
} from '~/app/shared/services/feature-toggles.service';
import { PrometheusAlertService } from '~/app/shared/services/prometheus-alert.service';
import { SummaryService } from '~/app/shared/services/summary.service';
import { MultiClusterService } from '~/app/shared/api/multi-cluster.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { NavigationComponent } from './navigation.component';
import { NotificationsComponent } from '../notifications/notifications.component';
import { AdministrationComponent } from '../administration/administration.component';
import { IdentityComponent } from '../identity/identity.component';
import { NgbModule } from '@ng-bootstrap/ng-bootstrap';
import { DashboardHelpComponent } from '../dashboard-help/dashboard-help.component';
import { DialogModule, GridModule, ThemeModule, UIShellModule } from 'carbon-components-angular';

function everythingPermittedExcept(disabledPermissions: string[] = []): any {
  const permissions: Permissions = new Permissions({});
  Object.keys(permissions).forEach(
    (key) => (permissions[key] = new Permission(disabledPermissions.includes(key) ? [] : ['read']))
  );
  return permissions;
}

function onlyPermitted(enabledPermissions: string[] = []): any {
  const permissions: Permissions = new Permissions({});
  enabledPermissions.forEach((key) => (permissions[key] = new Permission(['read'])));
  return permissions;
}

function everythingEnabledExcept(features: Features[] = []): FeatureTogglesMap {
  const featureTogglesMap: FeatureTogglesMap = new FeatureTogglesMap();
  features.forEach((key) => (featureTogglesMap[key] = false));
  return featureTogglesMap;
}

function onlyEnabled(features: Features[] = []): FeatureTogglesMap {
  const featureTogglesMap: FeatureTogglesMap = new FeatureTogglesMap();
  Object.keys(featureTogglesMap).forEach(
    (key) => (featureTogglesMap[key] = features.includes(<Features>key))
  );
  return featureTogglesMap;
}

describe('NavigationComponent', () => {
  let component: NavigationComponent;
  let fixture: ComponentFixture<NavigationComponent>;

  configureTestBed({
    declarations: [
      NavigationComponent,
      NotificationsComponent,
      AdministrationComponent,
      DashboardHelpComponent,
      IdentityComponent
    ],
    imports: [
      HttpClientTestingModule,
      SharedModule,
      RouterTestingModule,
      SimplebarAngularModule,
      NgbModule,
      UIShellModule,
      ThemeModule,
      DialogModule,
      GridModule
    ],
    providers: [AuthStorageService, SummaryService, FeatureTogglesService, PrometheusAlertService]
  });

  beforeEach(() => {
    spyOn(TestBed.inject(AuthStorageService), 'getPermissions').and.callFake(() =>
      everythingPermittedExcept()
    );

    spyOn(TestBed.inject(FeatureTogglesService), 'get').and.callFake(() =>
      of(everythingEnabledExcept())
    );
    spyOn(TestBed.inject(SummaryService), 'subscribe').and.callFake((next) =>
      of({ health: { status: 'HEALTH_OK' } }).subscribe(next)
    );
    spyOn(TestBed.inject(PrometheusAlertService), 'getGroupedAlerts').and.callFake(() => of([]));
    fixture = TestBed.createComponent(NavigationComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  afterEach(() => {
    fixture.destroy();
  });

  describe('Test Permissions', () => {
    const testCases: [string[], string[]][] = [
      [
        ['hosts'],
        [
          '.tc_submenuitem_cluster_hosts',
          '.tc_submenuitem_cluster_inventory',
          '.tc_submenuitem_admin_services'
        ]
      ],
      [['monitor'], ['.tc_submenuitem_cluster_monitor']],
      [['osd'], ['.tc_submenuitem_cluster_osds', '.tc_submenuitem_cluster_crush']],
      [
        ['configOpt'],
        [
          '.tc_submenuitem_admin_configuration',
          '.tc_submenuitem_admin_modules',
          '.tc_submenuitem_admin_users',
          '.tc_submenuitem_admin_upgrade'
        ]
      ],
      [['log'], ['.tc_submenuitem_observe_log']],
      [['prometheus'], ['.tc_submenuitem_observe_monitoring']],
      [['pool'], ['.tc_submenuitem_cluster_pool']],
      [['rbdImage'], ['.tc_submenuitem_block_images']],
      [['rbdMirroring'], ['.tc_submenuitem_block_mirroring']],
      [['iscsi'], ['.tc_submenuitem_block_iscsi']],
      [['rbdImage', 'rbdMirroring', 'iscsi'], ['.tc_menuitem_block']],
      [['nfs'], ['.tc_submenuitem_file_nfs']],
      [['cephfs'], ['.tc_submenuitem_file_cephfs']],
      [
        ['rgw'],
        [
          '.tc_menuitem_rgw',
          '.tc_submenuitem_rgw_daemons',
          '.tc_submenuitem_rgw_users',
          '.tc_submenuitem_rgw_buckets',
          '.tc_submenuitem_rgw_notification'
        ]
      ]
    ];

    for (const [disabledPermissions, selectors] of testCases) {
      it(`When disabled permissions: ${JSON.stringify(
        disabledPermissions
      )} => hidden: "${selectors}"`, () => {
        component.permissions = everythingPermittedExcept(disabledPermissions);
        component.enabledFeature$ = of(everythingEnabledExcept());

        fixture.detectChanges();
        for (const selector of selectors) {
          expect(fixture.debugElement.query(By.css(selector))).toBeFalsy();
        }
      });
    }

    for (const [enabledPermissions, selectors] of testCases) {
      it(`When enabled permissions: ${JSON.stringify(
        enabledPermissions
      )} => visible: "${selectors}"`, () => {
        component.permissions = onlyPermitted(enabledPermissions);
        component.enabledFeature$ = of(everythingEnabledExcept());

        fixture.detectChanges();
        for (const selector of selectors) {
          expect(fixture.debugElement.query(By.css(selector))).toBeTruthy();
        }
      });
    }
  });

  describe('Test FeatureToggles', () => {
    const testCases: [Features[], string[]][] = [
      [['rbd'], ['.tc_submenuitem_block_images']],
      [['mirroring'], ['.tc_submenuitem_block_mirroring']],
      [['iscsi'], ['.tc_submenuitem_block_iscsi']],
      [['rbd', 'mirroring', 'iscsi'], ['.tc_menuitem_block']],
      [['nfs'], ['.tc_submenuitem_file_nfs']],
      [['cephfs'], ['.tc_submenuitem_file_cephfs']],
      [
        ['rgw'],
        [
          '.tc_menuitem_rgw',
          '.tc_submenuitem_rgw_daemons',
          '.tc_submenuitem_rgw_users',
          '.tc_submenuitem_rgw_buckets',
          '.tc_submenuitem_rgw_notification'
        ]
      ]
    ];

    for (const [disabledFeatures, selectors] of testCases) {
      it(`When disabled features: ${JSON.stringify(
        disabledFeatures
      )} => hidden: "${selectors}"`, () => {
        component.enabledFeature$ = of(everythingEnabledExcept(disabledFeatures));
        component.permissions = everythingPermittedExcept();

        fixture.detectChanges();
        for (const selector of selectors) {
          expect(fixture.debugElement.query(By.css(selector))).toBeFalsy();
        }
      });
    }

    for (const [enabledFeatures, selectors] of testCases) {
      it(`When enabled features: ${JSON.stringify(
        enabledFeatures
      )} => visible: "${selectors}"`, () => {
        component.enabledFeature$ = of(onlyEnabled(enabledFeatures));
        component.permissions = everythingPermittedExcept();

        fixture.detectChanges();
        for (const selector of selectors) {
          expect(fixture.debugElement.query(By.css(selector))).toBeTruthy();
        }
      });
    }
  });

  describe('Test Side Navigation Text', () => {
    it('should display correct text for navigation items', () => {
      fixture.detectChanges();

      const expectedTexts = {
        '.tc_menuitem_overview': 'Overview',
        '.tc_submenuitem_multiCluster_overview': 'Overview',
        '.tc_submenuitem_multiCluster_manage_clusters': 'Manage clusters',
        '.tc_submenuitem_cluster_pool': 'Pools',
        '.tc_submenuitem_cluster_hosts': 'Hosts',
        '.tc_submenuitem_cluster_inventory': 'Physical disks',
        '.tc_submenuitem_admin_services': 'Services',
        '.tc_submenuitem_cluster_monitor': 'Monitors',
        '.tc_submenuitem_cluster_osds': 'OSDs',
        '.tc_submenuitem_cluster_crush': 'CRUSH map',
        '.tc_submenuitem_admin_configuration': 'Configuration',
        '.tc_submenuitem_admin_modules': 'Manager modules',
        '.tc_submenuitem_admin_users': 'Ceph users',
        '.tc_submenuitem_admin_upgrade': 'Upgrade',
        '.tc_submenuitem_observe_log': 'Logs',
        '.tc_submenuitem_observe_monitoring': 'Alerts',
        '.tc_submenuitem_block_images': 'Images',
        '.tc_submenuitem_block_mirroring': 'Mirroring',
        '.tc_submenuitem_block_iscsi': 'iSCSI',
        '.tc_submenuitem_block_nvme': 'NVMe/TCP',
        '.tc_submenuitem_rgw_overview': 'Overview',
        '.tc_submenuitem_rgw_users': 'User management',
        '.tc_submenuitem_rgw_buckets': 'Buckets',
        '.tc_submenuitem_rgw_notification': 'Notification destination',
        '.tc_submenuitem_rgw_multi-site': 'Multi-site',
        '.tc_submenuitem_rgw_daemons': 'Gateways',
        '.tc_submenuitem_rgw_nfs': 'NFS',
        '.tc_submenuitem_rgw_smb': 'SMB',
        '.tc_submenuitem_rgw_configuration': 'Configuration',
        '.tc_submenuitem_file_cephfs': 'File systems',
        '.tc_submenuitem_file_nfs': 'NFS'
      };

      for (const [selector, expectedText] of Object.entries(expectedTexts)) {
        const element = fixture.debugElement.query(By.css(selector));
        expect(element).toBeTruthy();
        expect(element.nativeElement.textContent.trim()).toBe(expectedText);
      }
    });
  });

  describe('Administration settings icon wrapper', () => {
    it('should hide the wrapper for a read-only user (no write user perms, no configOpt.read)', () => {
      component.permissions = everythingPermittedExcept(['user', 'configOpt']);
      fixture.detectChanges();
      expect(fixture.debugElement.query(By.css('.tc_administration'))).toBeFalsy();
    });

    it('should show the wrapper when user has write permission', () => {
      const permissions: Permissions = new Permissions({});
      Object.keys(permissions).forEach((key) => (permissions[key] = new Permission(['read'])));
      permissions.user = new Permission(['read', 'create']);
      component.permissions = permissions;
      fixture.detectChanges();
      expect(fixture.debugElement.query(By.css('.tc_administration'))).toBeTruthy();
    });

    it('should show the wrapper when configOpt is readable', () => {
      const permissions: Permissions = new Permissions({});
      Object.keys(permissions).forEach((key) => (permissions[key] = new Permission(['read'])));
      permissions.user = new Permission(['read']);
      permissions.configOpt = new Permission(['read']);
      component.permissions = permissions;
      fixture.detectChanges();
      expect(fixture.debugElement.query(By.css('.tc_administration'))).toBeTruthy();
    });
  });

  describe('Cluster selection', () => {
    it('should send the identity (name, url, user) of the selected cluster', () => {
      const multiClusterService = TestBed.inject(MultiClusterService);
      const setCluster = spyOn(multiClusterService, 'setCluster').and.returnValue(of({}));
      spyOn(multiClusterService, 'refreshMultiCluster');
      const cluster = { name: 'fsid', url: 'https://remote:8443', user: 'admin' };
      component.onClusterSelection(cluster);
      expect(setCluster).toHaveBeenCalledWith(cluster);
      localStorage.removeItem('cluster_api_url');
      localStorage.removeItem('current_cluster_name');
    });

    it('should select the cluster by name when several share the URL and user', () => {
      const multiClusterService = TestBed.inject(MultiClusterService);
      const shared = { url: 'https://remote:8443', user: 'admin', cluster_alias: 'remote' };
      spyOn(multiClusterService, 'subscribe').and.callFake((next: any) => {
        next({
          current_name: 'fsid-b',
          current_url: shared.url,
          current_user: shared.user,
          config: {
            'fsid-a': [{ ...shared, name: 'fsid-a' }],
            'fsid-b': [{ ...shared, name: 'fsid-b' }]
          }
        });
        return of().subscribe();
      });
      component.ngOnInit();
      expect(component.clustersMap.size).toBe(2);
      expect(component.selectedCluster['name']).toBe('fsid-b');
    });
  });
});
