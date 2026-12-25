import { HttpClientTestingModule } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';

import { configureTestBed, PrometheusHelper } from '~/testing/unit-test-helper';
import { NotificationType } from '../enum/notification-type.enum';
import { CdNotificationConfig } from '../models/cd-notification';
import { PrometheusCustomAlert } from '../models/prometheus-alerts';
import { SharedModule } from '../shared.module';
import { NotificationService } from './notification.service';
import { PrometheusAlertFormatter } from './prometheus-alert-formatter';

describe('PrometheusAlertFormatter', () => {
  let service: PrometheusAlertFormatter;
  let notificationService: NotificationService;
  let prometheus: PrometheusHelper;

  configureTestBed({
    imports: [SharedModule, HttpClientTestingModule],
    providers: [PrometheusAlertFormatter]
  });

  beforeEach(() => {
    prometheus = new PrometheusHelper();
    service = TestBed.inject(PrometheusAlertFormatter);
    notificationService = TestBed.inject(NotificationService);
    spyOn(notificationService, 'show').and.stub();
  });

  it('should create', () => {
    expect(service).toBeTruthy();
  });

  describe('sendNotifications', () => {
    it('should not call queue notifications with no notification', () => {
      service.sendNotifications([]);
      expect(notificationService.show).not.toHaveBeenCalled();
    });

    it('should call queue notifications with notifications', () => {
      const notifications = [new CdNotificationConfig(NotificationType.success, 'test')];
      service.sendNotifications(notifications);
      expect(notificationService.show).toHaveBeenCalledWith(notifications[0]);
    });
  });

  describe('convertToCustomAlert', () => {
    it('converts PrometheusAlert', () => {
      expect(service.convertToCustomAlerts([prometheus.createAlert('Something')])).toEqual([
        {
          status: 'active',
          name: 'Something',
          description: 'Something is active',
          url: 'http://Something',
          fingerprint: 'Something',
          labels: {
            alertname: 'Something',
            instance: 'someInstance',
            job: 'someJob',
            severity: 'someSeverity'
          }
        } as PrometheusCustomAlert
      ]);
    });

    it('converts PrometheusNotificationAlert', () => {
      expect(
        service.convertToCustomAlerts([prometheus.createNotificationAlert('Something')])
      ).toEqual([
        {
          fingerprint: false,
          status: 'active',
          name: 'Something',
          description: 'Something is firing',
          url: 'http://Something',
          labels: {
            alertname: 'Something'
          }
        } as PrometheusCustomAlert
      ]);
    });

    it('converts multiple health detail sub-alerts with distinct dynamic messages', () => {
      const alert1 = prometheus.createAlert('CephOSDDown');
      alert1.annotations.description = 'osd.0 is down. 2 OSDs are down.';
      alert1.labels['message'] = 'osd.0 is down';
      alert1.fingerprint = 'fp-osd-0';

      const alert2 = prometheus.createAlert('CephOSDDown');
      alert2.annotations.description = 'osd.1 is down. 2 OSDs are down.';
      alert2.labels['message'] = 'osd.1 is down';
      alert2.fingerprint = 'fp-osd-1';

      const result = service.convertToCustomAlerts([alert1, alert2]);
      expect(result.length).toBe(2);
      expect(result[0].description).toBe('osd.0 is down. 2 OSDs are down.');
      expect(result[0].fingerprint).toBe('fp-osd-0');
      expect(result[1].description).toBe('osd.1 is down. 2 OSDs are down.');
      expect(result[1].fingerprint).toBe('fp-osd-1');
    });
  });

  it('converts custom alert into notification', () => {
    const alert: PrometheusCustomAlert = {
      status: 'active',
      name: 'Some alert',
      description: 'Some alert is active',
      url: 'http://some-alert',
      fingerprint: '42',
      labels: {
        alertname: 'Some alert',
        instance: 'someInstance',
        job: 'someJob',
        severity: 'someSeverity'
      }
    };

    const expected = new CdNotificationConfig(
      NotificationType.error,
      'Some alert (active)',
      'Some alert is active <a href="http://some-alert" target="_blank">' +
        '<svg cdsIcon="analytics" size="16" ></svg></a>',
      undefined,
      'Prometheus'
    );

    // formatter adds metadata
    expected['prometheusAlert'] = {
      alertName: 'Some alert',
      status: 'active',
      severity: 'someSeverity',
      instance: 'someInstance',
      job: 'someJob',
      description: 'Some alert is active',
      sourceUrl: 'http://some-alert',
      fingerprint: '42'
    };

    expect(service.convertAlertToNotification(alert)).toEqual(expected);
  });

  it('converts warning alert into warning notification', () => {
    const alert: PrometheusCustomAlert = {
      status: 'active',
      name: 'Warning alert',
      description: 'Warning alert is active',
      url: 'http://warning-alert',
      fingerprint: '43',
      labels: {
        alertname: 'Warning alert',
        instance: 'someInstance',
        job: 'someJob',
        severity: 'warning'
      }
    };

    const expected = new CdNotificationConfig(
      NotificationType.warning,
      'Warning alert (active)',
      'Warning alert is active <a href="http://warning-alert" target="_blank">' +
        '<svg cdsIcon="analytics" size="16" ></svg></a>',
      undefined,
      'Prometheus'
    );

    expected['prometheusAlert'] = {
      alertName: 'Warning alert',
      status: 'active',
      severity: 'warning',
      instance: 'someInstance',
      job: 'someJob',
      description: 'Warning alert is active',
      sourceUrl: 'http://warning-alert',
      fingerprint: '43'
    };

    expect(service.convertAlertToNotification(alert)).toEqual(expected);
  });

  it('converts health detail alert with dynamic message into notification with source link and metadata', () => {
    const alert: PrometheusCustomAlert = {
      status: 'active',
      name: 'CephOSDDown',
      description: 'osd.0 is down. 1 OSDs are down.',
      url: 'http://alertmanager:9093/graph?q=CephOSDDown',
      fingerprint: 'osd-down-0',
      labels: {
        alertname: 'CephOSDDown',
        severity: 'critical',
        message: 'osd.0 is down',
        instance: 'ceph-mon-0'
      }
    };

    const notification = service.convertAlertToNotification(alert);
    expect(notification.type).toBe(NotificationType.error);
    expect(notification.title).toBe('CephOSDDown (active)');
    expect(notification.message).toContain('osd.0 is down. 1 OSDs are down.');
    expect(notification.message).toContain('href="http://alertmanager:9093/graph?q=CephOSDDown"');
    expect(notification['prometheusAlert']).toEqual({
      alertName: 'CephOSDDown',
      status: 'active',
      severity: 'critical',
      instance: 'ceph-mon-0',
      job: undefined,
      description: 'osd.0 is down. 1 OSDs are down.',
      sourceUrl: 'http://alertmanager:9093/graph?q=CephOSDDown',
      fingerprint: 'osd-down-0'
    });
  });

  it('converts health detail alert with multiline message into notification', () => {
    const multilineDesc =
      'DAEMON_OLD: 2 daemons are running an old version\nmon.a on host-1\nmon.b on host-2';
    const alert: PrometheusCustomAlert = {
      status: 'active',
      name: 'CephHealthCheckGeneric',
      description: multilineDesc,
      url: 'http://alertmanager:9093/graph?q=CephHealthCheckGeneric',
      fingerprint: 'generic-daemon-old',
      labels: {
        alertname: 'CephHealthCheckGeneric',
        severity: 'warning',
        name: 'DAEMON_OLD'
      }
    };

    const notification = service.convertAlertToNotification(alert);
    expect(notification.type).toBe(NotificationType.warning);
    expect(notification.title).toBe('CephHealthCheckGeneric (active)');
    expect(notification.message).toContain(multilineDesc);
    expect(notification['prometheusAlert'].description).toBe(multilineDesc);
  });

  it('handles alert without url or description gracefully in convertAlertToNotification', () => {
    const alert: PrometheusCustomAlert = {
      status: 'active',
      name: 'CephHealthCheckGeneric',
      description: undefined,
      url: undefined,
      fingerprint: 'gen-1',
      labels: {
        alertname: 'CephHealthCheckGeneric',
        severity: 'warning'
      }
    };

    const notification = service.convertAlertToNotification(alert);
    expect(notification.type).toBe(NotificationType.warning);
    expect(notification.title).toBe('CephHealthCheckGeneric (active)');
    expect(notification.message).toBe('');
    expect(notification['prometheusAlert'].description).toBeUndefined();
    expect(notification['prometheusAlert'].sourceUrl).toBeUndefined();
  });
});
