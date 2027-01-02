import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { RouterTestingModule } from '@angular/router/testing';

import { NgbNavModule } from '@ng-bootstrap/ng-bootstrap';

import { TableActionsComponent } from '~/app/shared/datatable/table-actions/table-actions.component';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed, PermissionHelper } from '~/testing/unit-test-helper';
import { PrometheusTabsComponent } from '../prometheus-tabs/prometheus-tabs.component';
import { ActiveAlertListComponent } from './active-alert-list.component';
import { PrometheusAlertService } from '~/app/shared/services/prometheus-alert.service';
import { of } from 'rxjs';

describe('ActiveAlertListComponent', () => {
  let component: ActiveAlertListComponent;
  let fixture: ComponentFixture<ActiveAlertListComponent>;

  configureTestBed({
    declarations: [ActiveAlertListComponent, PrometheusTabsComponent],
    imports: [
      BrowserAnimationsModule,
      HttpClientTestingModule,
      NgbNavModule,
      RouterTestingModule,
      SharedModule
    ]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(ActiveAlertListComponent);
    component = fixture.componentInstance;
    let prometheusAlertService = TestBed.inject(PrometheusAlertService);
    spyOn(prometheusAlertService, 'getGroupedAlerts').and.callFake(() => of([]));
  });

  it('should create', () => {
    fixture.detectChanges();
    expect(component).toBeTruthy();
  });

  it('should test all TableActions combinations', () => {
    component.ngOnInit();
    const permissionHelper: PermissionHelper = new PermissionHelper(component.permission);
    const tableActions: TableActionsComponent = permissionHelper.setPermissionsAndGetActions(
      component.tableActions
    );

    expect(tableActions).toEqual({
      'create,update,delete': {
        actions: ['Create Silence'],
        primary: {
          multiple: 'Create Silence',
          executing: 'Create Silence',
          single: 'Create Silence',
          no: 'Create Silence'
        }
      },
      'create,update': {
        actions: ['Create Silence'],
        primary: {
          multiple: 'Create Silence',
          executing: 'Create Silence',
          single: 'Create Silence',
          no: 'Create Silence'
        }
      },
      'create,delete': {
        actions: ['Create Silence'],
        primary: {
          multiple: 'Create Silence',
          executing: 'Create Silence',
          single: 'Create Silence',
          no: 'Create Silence'
        }
      },
      create: {
        actions: ['Create Silence'],
        primary: {
          multiple: 'Create Silence',
          executing: 'Create Silence',
          single: 'Create Silence',
          no: 'Create Silence'
        }
      },
      'update,delete': {
        actions: [],
        primary: { multiple: '', executing: '', single: '', no: '' }
      },
      update: { actions: [], primary: { multiple: '', executing: '', single: '', no: '' } },
      delete: { actions: [], primary: { multiple: '', executing: '', single: '', no: '' } },
      'no-permissions': {
        actions: [],
        primary: { multiple: '', executing: '', single: '', no: '' }
      }
    });
  });

  describe('alertDocUrls', () => {
    beforeEach(() => component.ngOnInit());

    it('should be empty and hasDocUrls false by default (no upstream doc URL)', () => {
      expect(component.hasDocUrls).toBe(false);
      expect(component.alertDocUrls).toEqual({});
    });

    it('should remain empty when alerts arrive and hasDocUrls is false', () => {
      component['prometheusAlertService'].alerts = [
        { labels: { alertname: 'CephHealthError' } } as any
      ];
      component['prometheusAlertService']['totalSubject'].next(1);
      expect(component.alertDocUrls).toEqual({});
    });

    it('should populate map when hasDocUrls is true and alerts arrive', () => {
      spyOn(component['docService'], 'alertDocUrl').and.returnValue(
        'https://example.com/docs#managing-alerts__cephhealtherror'
      );
      component.hasDocUrls = true;
      component['prometheusAlertService'].alerts = [
        { labels: { alertname: 'CephHealthError' } } as any
      ];
      component['prometheusAlertService']['totalSubject'].next(1);
      expect(component.alertDocUrls['CephHealthError']).toContain('cephhealtherror');
    });
  });

  describe('alert table columns and expanded row views', () => {
    beforeEach(() => {
      component.ngOnInit();
    });

    it('should configure columns and innerColumns correctly for alert descriptions', () => {
      const summaryCol = component.columns.find((c) => c.name === 'Summary');
      expect(summaryCol).toBeDefined();
      expect(summaryCol.prop).toBe('annotations.summary');

      const innerDescCol = component.innerColumns.find((c) => c.name === 'Description');
      expect(innerDescCol).toBeDefined();
      expect(innerDescCol.prop).toBe('annotations.description');
      expect(innerDescCol.flexGrow).toBe(3);

      expect(component.multilineTextKeys).toContain('description');
    });

    it('should handle single alert with dynamic message in expandedRow', () => {
      const singleAlert = {
        fingerprint: 'fp-mon-clock-skew',
        labels: {
          alertname: 'CephHealthCheckGeneric',
          severity: 'warning',
          name: 'MON_CLOCK_SKEW'
        },
        annotations: {
          summary: 'Health check MON_CLOCK_SKEW failed',
          description: 'clock skew detected on mon.a. 1 monitors have clock skew'
        },
        status: { state: 'active' },
        alert_count: 1
      };

      component.setExpandedRow(singleAlert);
      expect(component.expandedRow).toEqual(singleAlert);
      expect(component.expandedRow.alert_count).toBe(1);
      expect(component.expandedRow.annotations.description).toBe(
        'clock skew detected on mon.a. 1 monitors have clock skew'
      );
    });

    it('should handle grouped alert with multiple sub-alerts in expandedRow', () => {
      const subalerts = [
        {
          fingerprint: 'fp-osd-0',
          labels: {
            alertname: 'CephOSDDown',
            severity: 'critical',
            message: 'osd.0 is down'
          },
          annotations: {
            summary: '1 or more Ceph OSDs down',
            description: 'osd.0 is down. 2 OSDs are down'
          },
          status: { state: 'active' },
          startsAt: '2025-01-01T00:00:00Z'
        },
        {
          fingerprint: 'fp-osd-1',
          labels: {
            alertname: 'CephOSDDown',
            severity: 'critical',
            message: 'osd.1 is down'
          },
          annotations: {
            summary: '1 or more Ceph OSDs down',
            description: 'osd.1 is down. 2 OSDs are down'
          },
          status: { state: 'active' },
          startsAt: '2025-01-01T00:01:00Z'
        }
      ];

      const groupedAlert = {
        fingerprint: 'fp-osd-0',
        labels: {
          alertname: 'CephOSDDown',
          severity: 'critical'
        },
        annotations: {
          summary: '1 or more Ceph OSDs down'
        },
        status: { state: 'active' },
        alert_count: 2,
        subalerts: subalerts
      };

      component.setExpandedRow(groupedAlert);
      expect(component.expandedRow.alert_count).toBe(2);
      expect(component.expandedRow.subalerts.length).toBe(2);
      expect(component.expandedRow.subalerts[0].annotations.description).toBe(
        'osd.0 is down. 2 OSDs are down'
      );
      expect(component.expandedRow.subalerts[1].annotations.description).toBe(
        'osd.1 is down. 2 OSDs are down'
      );
    });

    it('should filter alerts by state and severity properly', () => {
      const stateFilter = component.filters.find((f) => f.name === 'State');
      const severityFilter = component.filters.find((f) => f.name === 'Severity');

      const activeAlert = {
        status: { state: 'active' },
        labels: { severity: 'critical' }
      };
      const suppressedAlert = {
        status: { state: 'suppressed' },
        labels: { severity: 'warning' }
      };

      expect(stateFilter.filterPredicate(activeAlert, 'Active')).toBe(true);
      expect(stateFilter.filterPredicate(activeAlert, 'Suppressed')).toBe(false);
      expect(stateFilter.filterPredicate(suppressedAlert, 'Suppressed')).toBe(true);
      expect(stateFilter.filterPredicate(suppressedAlert, 'All')).toBe(true);

      expect(severityFilter.filterPredicate(activeAlert, 'Critical')).toBe(true);
      expect(severityFilter.filterPredicate(activeAlert, 'Warning')).toBe(false);
      expect(severityFilter.filterPredicate(suppressedAlert, 'Warning')).toBe(true);
      expect(severityFilter.filterPredicate(suppressedAlert, 'All')).toBe(true);
    });
  });
});
