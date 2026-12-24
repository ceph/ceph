import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RouterTestingModule } from '@angular/router/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';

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
      component.monAllowPoolDelete = false;
      component.zonegroupForm.get('deletePools').setValue(false);
      expect(component.disableSubmit).toBe(false);
    });

    it('should disable delete if pools should be deleted but mon_allow_pool_delete is off', () => {
      component.pools = [{ pool_name: 'z.rgw.log', flags_names: 'hashpspool' }];
      component.monAllowPoolDelete = false;
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(true);
    });

    it('should disable delete if pools should be deleted but one has the nodelete flag', () => {
      component.monAllowPoolDelete = true;
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(true);
    });

    it('should not require the prerequisites when there are no pools to delete', () => {
      component.includedPools = new Set();
      component.monAllowPoolDelete = false;
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(false);
    });

    it('should enable delete when all prerequisites are met', () => {
      component.pools = [{ pool_name: 'z.rgw.log', flags_names: 'hashpspool' }];
      component.monAllowPoolDelete = true;
      component.zonegroupForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(false);
    });
  });
});
