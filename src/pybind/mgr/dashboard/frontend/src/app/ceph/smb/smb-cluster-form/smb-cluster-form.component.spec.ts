import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { SmbClusterFormComponent } from './smb-cluster-form.component';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { SharedModule } from '~/app/shared/shared.module';
import { RouterTestingModule } from '@angular/router/testing';
import { FormArray, ReactiveFormsModule, Validators } from '@angular/forms';

import { ComboBoxModule, GridModule, InputModule, SelectModule } from 'carbon-components-angular';
import { AUTHMODE, CLIENT_COMPAT } from '../smb.model';
import { FOO_USERSGROUPS } from '../smb-usersgroups-form/smb-usersgroups-form.component.spec';
import { of } from 'rxjs';
import { By } from '@angular/platform-browser';
import { USER } from '~/app/shared/constants/app.constants';
import {
  SMB_CEPHFS_CONTEXT,
  SMB_CONTEXT,
  SMB_RGW_CONTEXT,
  SmbContext
} from '~/app/shared/constants/smb.constant';

describe('SmbClusterFormComponent', () => {
  let component: SmbClusterFormComponent;
  let fixture: ComponentFixture<SmbClusterFormComponent>;

  const setup = async (ctx: SmbContext = SMB_CEPHFS_CONTEXT) => {
    await TestBed.configureTestingModule({
      imports: [
        BrowserAnimationsModule,
        SharedModule,
        HttpClientTestingModule,
        RouterTestingModule,
        ReactiveFormsModule,
        GridModule,
        InputModule,
        SelectModule,
        ComboBoxModule
      ],
      declarations: [SmbClusterFormComponent],
      providers: [{ provide: SMB_CONTEXT, useValue: ctx }]
    }).compileComponents();

    fixture = TestBed.createComponent(SmbClusterFormComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  };

  beforeEach(async () => {
    await setup();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should have cluster_id and domain_settings as required fields', () => {
    fixture.detectChanges();

    const clusterIdControl = component.smbForm.get('cluster_id');
    const domainSettingsControl = component.smbForm.get('domain_settings');

    const isClusterId = [clusterIdControl.validator].includes(Validators.required);
    const isDomainSettings = [domainSettingsControl.validator].includes(Validators.required);

    expect(isClusterId).toBe(false);
    expect(isDomainSettings).toBe(true);
  });

  it('should add and remove user group settings', () => {
    const defaultLength = component.joinSources.length;
    component.addUserGroupSetting();
    expect(component.joinSources.length).toBe(defaultLength + 1);
    component.removeUserGroupSetting(0);
    expect(component.joinSources.length).toBe(defaultLength);
  });

  it('should add and remove custom dns settings (custom_dns)', () => {
    const defaultLength = component.custom_dns.length;
    component.addCustomDns();
    expect(component.custom_dns.length).toBe(defaultLength + 1);
    component.removeCustomDNS(0);
    expect(component.custom_dns.length).toBe(defaultLength);
  });

  it('should change the form when authmode is changed', () => {
    const authModeControl = component.smbForm.get('auth_mode');
    authModeControl?.setValue(USER);
    component.onAuthModeChange();
    fixture.detectChanges();
    const joinSourcesControl = component.smbForm.get('joinSources') as FormArray;
    expect(joinSourcesControl.length).toBe(1);
  });

  it('should check submit request', () => {
    component.smbForm.get('auth_mode').setValue(AUTHMODE.ActiveDirectory);
    component.smbForm.get('domain_settings').setValue('test-realm');
    component.smbForm.get('cluster_id').setValue('cluster-id');
    component.submitAction();
  });

  it('should set placement.label as a single string', () => {
    const placement = component.getPlacementSpec({
      placement: 'label',
      label: 'smb',
      count: 1
    });
    expect(placement).toEqual({ count: 1, label: 'smb' });
  });

  it('should coerce label array to a single string', () => {
    const placement = component.getPlacementSpec({
      placement: 'label',
      label: ['smb', 'other'],
      count: 1
    });
    expect(placement).toEqual({ count: 1, label: 'smb' });
  });

  it('should have client_compat control defaulting to false', () => {
    const clientCompatControl = component.smbForm.get('client_compat');
    expect(clientCompatControl).toBeTruthy();
    expect(clientCompatControl.value).toBe(false);
  });

  it('should include client_compat macos in request when toggled on', () => {
    component.smbForm.get('auth_mode').setValue(AUTHMODE.ActiveDirectory);
    component.smbForm.get('domain_settings').setValue('test-realm');
    component.smbForm.get('cluster_id').setValue('cluster-id');
    component.smbForm.get('client_compat').setValue(true);
    const request = (component as any).buildRequest();
    expect(request.cluster_resource.client_compat).toBe(CLIENT_COMPAT.MacOS);
  });

  it('should include client_compat default in request when toggled off', () => {
    component.smbForm.get('auth_mode').setValue(AUTHMODE.ActiveDirectory);
    component.smbForm.get('domain_settings').setValue('test-realm');
    component.smbForm.get('cluster_id').setValue('cluster-id');
    component.smbForm.get('client_compat').setValue(false);
    const request = (component as any).buildRequest();
    expect(request.cluster_resource.client_compat).toBe(CLIENT_COMPAT.Default);
  });

  it('should detect cephfs backend', () => {
    expect(component.isCephfs).toBe(true);
  });

  describe('rgw smb', () => {
    beforeEach(async () => {
      TestBed.resetTestingModule();
      await setup(SMB_RGW_CONTEXT);
    });

    it('should detect rgw backend', () => {
      expect(component.isCephfs).toBe(false);
    });

    it('should not include client_compat in the request', () => {
      component.smbForm.get('auth_mode').setValue(AUTHMODE.ActiveDirectory);
      component.smbForm.get('domain_settings').setValue('test-realm');
      component.smbForm.get('cluster_id').setValue('cluster-id');
      const request = (component as any).buildRequest();
      expect(request.cluster_resource.client_compat).toBeUndefined();
    });

    it('should preserve client_compat on edit', () => {
      component.isEdit = true;
      component.clusterResponse = {
        client_compat: CLIENT_COMPAT.MacOS
      } as any;
      component.smbForm.get('auth_mode').setValue(AUTHMODE.ActiveDirectory);
      component.smbForm.get('domain_settings').setValue('test-realm');
      component.smbForm.get('cluster_id').setValue('cluster-id');
      const request = (component as any).buildRequest();
      expect(request.cluster_resource.client_compat).toBe(CLIENT_COMPAT.MacOS);
    });
  });

  it('should delete domain', () => {
    component.deleteDomainSettingsModal();
    expect(component).toBeTruthy();
  });

  it('should get usersgroups resources on user authmode', () => {
    component.smbForm.get('auth_mode').setValue(AUTHMODE.User);
    component.usersGroups$ = of([FOO_USERSGROUPS]);
    fixture.whenStable().then(() => {
      const options = fixture.debugElement.queryAll(By.css('select option'));

      expect(options.length).toBe(1);
      expect(options[0].nativeElement.value).toBe('foo');
      expect(options[0].nativeElement.textContent).toBe('foo');
    });
  });
});
