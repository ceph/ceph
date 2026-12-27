import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import _ from 'lodash';

import { of as observableOf } from 'rxjs';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { NotificationService } from '~/app/shared/services/notification.service';
import { SharedModule } from '~/app/shared/shared.module';

import { RgwMultisiteZonegroupFormComponent } from './rgw-multisite-zonegroup-form.component';
import { configureTestBed } from '~/testing/unit-test-helper';

describe('RgwMultisiteZonegroupFormComponent', () => {
  let component: RgwMultisiteZonegroupFormComponent;
  let fixture: ComponentFixture<RgwMultisiteZonegroupFormComponent>;
  let rgwZonegroupService: RgwZonegroupService;

  configureTestBed({
    imports: [SharedModule, ReactiveFormsModule, RouterTestingModule, HttpClientTestingModule],
    providers: [NgbActiveModal],
    declarations: [RgwMultisiteZonegroupFormComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwMultisiteZonegroupFormComponent);
    component = fixture.componentInstance;
    component.actionLabels = { CREATE: 'create', EDIT: 'edit' } as any;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
  describe('master zonegroup per realm', () => {
    beforeEach(() => {
      component.action = 'create';
      component.realmList = [
        { id: 'realm-default', name: 'default-realm' },
        { id: 'realm-new', name: 'qa-test' }
      ] as any;
      component.zonegroupList = [
        { id: 'zg-1', name: 'zg1', is_master: true, realm_id: 'realm-default' }
      ] as any;
      component.defaultsInfo['defaultRealmName'] = 'default-realm';
    });

    it('should disable master when the selected realm already has a master zonegroup', () => {
      component.onRealmChange('default-realm');
      const control = component.multisiteZonegroupForm.get('master_zonegroup');
      expect(component.disableMaster).toBe(true);
      expect(control.value).toBe(false);
      expect(control.disabled).toBe(true);
    });

    it('should force master for the first zonegroup of a realm without a master', () => {
      component.onRealmChange('qa-test');
      const control = component.multisiteZonegroupForm.get('master_zonegroup');
      expect(component.disableMaster).toBe(false);
      expect(control.value).toBe(true);
      expect(control.disabled).toBe(true);
    });

    it('should re-evaluate master when the realm selection changes', () => {
      component.onRealmChange('default-realm');
      component.onRealmChange('qa-test');
      expect(component.multisiteZonegroupForm.get('master_zonegroup').value).toBe(true);
      expect(component.disableMaster).toBe(false);
    });
  });

  describe('submit form', () => {
    let notificationService: NotificationService;

    beforeEach(() => {
      spyOn(TestBed.inject(Router), 'navigate').and.stub();
      notificationService = TestBed.inject(NotificationService);
      spyOn(notificationService, 'show');
      rgwZonegroupService = TestBed.inject(RgwZonegroupService);
    });

    it('should validate name', () => {
      component.action = 'create';
      component.createForm();
      const control = component.multisiteZonegroupForm.get('zonegroupName');
      expect(_.isFunction(control.validator)).toBeTruthy();
    });

    it('should not validate name', () => {
      component.action = 'edit';
      component.createForm();
      const control = component.multisiteZonegroupForm.get('zonegroupName');
      expect(control.asyncValidator).toBeNull();
    });

    it('tests create success notification', () => {
      spyOn(rgwZonegroupService, 'create').and.returnValue(observableOf([]));
      component.actionLabels = { CREATE: 'create', EDIT: 'edit' } as any;
      component.action = 'create';
      component.multisiteZonegroupForm.markAsDirty();
      component.multisiteZonegroupForm._get('zonegroupName').setValue('zg-1');
      component.multisiteZonegroupForm
        ._get('zonegroup_endpoints')
        .setValue('http://192.1.1.1:8004');
      component.submit();
      expect(notificationService.show).toHaveBeenCalledWith(
        NotificationType.success,
        "Zonegroup: 'zg-1' created successfully"
      );
    });

    it('tests update success notification', () => {
      spyOn(rgwZonegroupService, 'update').and.returnValue(observableOf([]));
      component.action = 'edit';
      component.actionLabels = { EDIT: 'edit', CREATE: 'create', DELETE: 'delete' } as any;
      component.info = {
        data: {
          name: 'zg-1',
          zones: [{ id: 'z1', name: 'zone-1' }],
          master_zone: 'z1',
          endpoints: [],
          placement_targets: []
        }
      };
      component.zgZoneNames = ['zone-1'];
      component.zonegroupZoneNames = ['zone-1'];
      component.multisiteZonegroupForm._get('zonegroupName').setValue('zg-1');
      component.multisiteZonegroupForm
        ._get('zonegroup_endpoints')
        .setValue('http://192.1.1.1:8004,http://192.12.12.12:8004');
      component.multisiteZonegroupForm.markAsDirty();
      component.submit();
      expect(notificationService.show).toHaveBeenCalledWith(
        NotificationType.success,
        "Zonegroup: 'zg-1' updated successfully"
      );
    });
  });
});
