import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RouterTestingModule } from '@angular/router/testing';

import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { RgwMultisiteZoneDeletionFormComponent } from './rgw-multisite-zone-deletion-form.component';

describe('RgwMultisiteZoneDeletionFormComponent', () => {
  let component: RgwMultisiteZoneDeletionFormComponent;
  let fixture: ComponentFixture<RgwMultisiteZoneDeletionFormComponent>;

  configureTestBed({
    declarations: [RgwMultisiteZoneDeletionFormComponent],
    imports: [SharedModule, HttpClientTestingModule, RouterTestingModule],
    providers: []
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwMultisiteZoneDeletionFormComponent);
    component = fixture.componentInstance;
    component.zone = {
      name: 'zone',
      parent: 'parent',
      second_parent: 'second_parent'
    };
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('pool deletion prerequisites', () => {
    beforeEach(() => {
      component.includedPools = new Set(['zone.rgw.log', 'zone.rgw.meta']);
      component.pools = [
        { pool_name: 'zone.rgw.log', flags_names: 'hashpspool' },
        { pool_name: 'zone.rgw.meta', flags_names: 'hashpspool,nodelete' },
        { pool_name: 'other', flags_names: 'nodelete' }
      ];
    });

    it('should list the included pools with the nodelete flag only', () => {
      expect(component.noDeletePools).toEqual(['zone.rgw.meta']);
    });

    it('should not disable delete when the pools are not going to be deleted', () => {
      component.monAllowPoolDelete = false;
      component.zoneForm.get('deletePools').setValue(false);
      expect(component.disableSubmit).toBe(false);
    });

    it('should disable delete if pools should be deleted but mon_allow_pool_delete is off', () => {
      component.pools = [{ pool_name: 'zone.rgw.log', flags_names: 'hashpspool' }];
      component.monAllowPoolDelete = false;
      component.zoneForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(true);
    });

    it('should disable delete if pools should be deleted but one has the nodelete flag', () => {
      component.monAllowPoolDelete = true;
      component.zoneForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(true);
    });

    it('should enable delete when all prerequisites are met', () => {
      component.pools = [{ pool_name: 'zone.rgw.log', flags_names: 'hashpspool' }];
      component.monAllowPoolDelete = true;
      component.zoneForm.get('deletePools').setValue(true);
      expect(component.disableSubmit).toBe(false);
    });
  });
});
