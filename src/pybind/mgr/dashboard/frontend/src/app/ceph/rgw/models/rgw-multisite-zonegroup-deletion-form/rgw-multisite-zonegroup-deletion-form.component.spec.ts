import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RouterTestingModule } from '@angular/router/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import { of, throwError } from 'rxjs';

import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import { Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { RgwZonegroup } from '../rgw-multisite';

import { RgwMultisiteZonegroupDeletionFormComponent } from './rgw-multisite-zonegroup-deletion-form.component';

describe('RgwMultisiteZonegroupDeletionFormComponent', () => {
  let component: RgwMultisiteZonegroupDeletionFormComponent;
  let fixture: ComponentFixture<RgwMultisiteZonegroupDeletionFormComponent>;

  configureTestBed({
    declarations: [RgwMultisiteZonegroupDeletionFormComponent],
    imports: [SharedModule, HttpClientTestingModule, RouterTestingModule],
    providers: [NgbActiveModal]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwMultisiteZonegroupDeletionFormComponent);
    component = fixture.componentInstance;
    component.zonegroup = Object.assign(new RgwZonegroup(), { parent: '' });
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('pool deletion prerequisites', () => {
    beforeEach(() => {
      component.includedPools = new Set(['z.rgw.log', 'z.rgw.meta']);
      component.pools = [
        { pool_name: 'z.rgw.log', flags_names: 'hashpspool' },
        { pool_name: 'z.rgw.meta', flags_names: 'hashpspool,nodelete' },
        { pool_name: 'other', flags_names: 'nodelete' }
      ];
    });

    it('should list the included pools with the nodelete flag only', () => {
      expect(component.noDeletePools).toEqual(['z.rgw.meta']);
    });

    it('should not disable delete when the pools are not going to be deleted', () => {
      component.zonegroupForm.get('deletePools').setValue(false);
      expect(component.disableSubmit()).toBe(false);
    });

    it('should disable delete if pools should be deleted but one has the nodelete flag', () => {
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit()).toBe(true);
    });

    it('should not disable delete when there are no pools to delete', () => {
      component.includedPools = new Set();
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit()).toBe(false);
    });

    it('should enable delete when no pool has the nodelete flag', () => {
      component.pools = [{ pool_name: 'z.rgw.log', flags_names: 'hashpspool' }];
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit()).toBe(false);
    });

    it('should flag the submit button when the deletion fails', () => {
      const zonegroupService = TestBed.inject(RgwZonegroupService);
      spyOn(zonegroupService, 'delete').and.returnValue(throwError(() => new Error('failed')));
      const setErrors = spyOn(component.zonegroupForm, 'setErrors');
      component.submit();
      expect(setErrors).toHaveBeenCalledWith({ cdSubmitButton: true });
    });

    it('should load monAllowPoolDelete$ when config-opt read permission is granted', () => {
      const configService = TestBed.inject(ConfigurationService);
      spyOn(TestBed.inject(AuthStorageService), 'getPermissions').and.returnValue(
        new Permissions({ 'config-opt': ['read'] })
      );
      spyOn(configService, 'getMonAllowPoolDelete').and.returnValue(of(false));
      let result: boolean;

      component.ngOnInit();
      component.monAllowPoolDelete$.subscribe((val) => (result = val));

      expect(configService.getMonAllowPoolDelete).toHaveBeenCalled();
      expect(result).toBe(false);
    });

    it('should default monAllowPoolDelete$ to true without config-opt read permission', () => {
      const configService = TestBed.inject(ConfigurationService);
      spyOn(TestBed.inject(AuthStorageService), 'getPermissions').and.returnValue(
        new Permissions({})
      );
      spyOn(configService, 'getMonAllowPoolDelete');
      let result: boolean;

      component.ngOnInit();
      component.monAllowPoolDelete$.subscribe((val) => (result = val));

      expect(configService.getMonAllowPoolDelete).not.toHaveBeenCalled();
      expect(result).toBe(true);
    });
  });
});
