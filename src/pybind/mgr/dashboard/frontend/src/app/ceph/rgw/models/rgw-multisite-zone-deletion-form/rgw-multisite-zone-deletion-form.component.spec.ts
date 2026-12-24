import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RouterTestingModule } from '@angular/router/testing';
import { of } from 'rxjs';

import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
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
      component.zoneForm.get('deletePools').setValue(false);
      expect(component.disableSubmit()).toBe(false);
    });

    it('should disable delete if pools should be deleted but one has the nodelete flag', () => {
      component.zoneForm.get('deletePools').setValue(true);
      expect(component.disableSubmit()).toBe(true);
    });

    it('should enable delete when no pool has the nodelete flag', () => {
      component.pools = [{ pool_name: 'zone.rgw.log', flags_names: 'hashpspool' }];
      component.zoneForm.get('deletePools').setValue(true);
      expect(component.disableSubmit()).toBe(false);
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
