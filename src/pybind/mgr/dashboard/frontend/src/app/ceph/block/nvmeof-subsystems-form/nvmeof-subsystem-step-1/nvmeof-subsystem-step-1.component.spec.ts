import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { RouterTestingModule } from '@angular/router/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { NO_ERRORS_SCHEMA } from '@angular/core';

import { NgbActiveModal, NgbTypeaheadModule } from '@ng-bootstrap/ng-bootstrap';

import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { SharedModule } from '~/app/shared/shared.module';
import { NvmeofSubsystemsStepOneComponent } from './nvmeof-subsystem-step-1.component';
import { FormHelper } from '~/testing/unit-test-helper';
import { NvmeofService } from '~/app/shared/api/nvmeof.service';
import { ComboBoxModule, GridModule, InputModule, RadioModule } from 'carbon-components-angular';

import { of } from 'rxjs';

describe('NvmeofSubsystemsStepOneComponent', () => {
  let component: NvmeofSubsystemsStepOneComponent;
  let fixture: ComponentFixture<NvmeofSubsystemsStepOneComponent>;

  let nvmeofService: NvmeofService;

  let form: CdFormGroup;
  let formHelper: FormHelper;
  const mockGroupName = 'default';

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      declarations: [NvmeofSubsystemsStepOneComponent],
      imports: [
        HttpClientTestingModule,
        SharedModule,
        ReactiveFormsModule,
        RouterTestingModule,
        NgbTypeaheadModule,
        InputModule,
        GridModule,
        ComboBoxModule,
        RadioModule
      ],
      providers: [NgbActiveModal],
      schemas: [NO_ERRORS_SCHEMA]
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(NvmeofSubsystemsStepOneComponent);
    component = fixture.componentInstance;

    nvmeofService = TestBed.inject(NvmeofService);
    spyOn(nvmeofService, 'getHostsForGroup').and.returnValue(of([]));
    spyOn(nvmeofService, 'listGatewayGroups').and.returnValue(of([[]]));
    component.group = mockGroupName;
    component.ngOnInit();
    form = component.formGroup;
    formHelper = new FormHelper(form);
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('should test form', () => {
    beforeEach(() => {
      nvmeofService = TestBed.inject(NvmeofService);
      spyOn(nvmeofService, 'createSubsystem').and.stub();
    });

    it('should give error on invalid nqn', () => {
      formHelper.setValue('nqn', 'nqn:2001-07.com.ceph:');
      formHelper.expectError('nqn', 'nqnPattern');
    });

    it('should require subnet mask when auto-fetch is selected and validated', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.AUTO_FETCH);
      formHelper.setValue('subnetMask', '');
      form.get('subnetMask')?.updateValueAndValidity();

      expect(form.get('subnetMask')?.hasError('required')).toBeTruthy();
    });

    it('should not require subnet mask when add manually is selected', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.MANUAL);
      formHelper.setValue('subnetMask', '');
      form.get('subnetMask')?.updateValueAndValidity();

      expect(form.get('subnetMask')?.hasError('required')).toBeFalsy();
    });

    it('should require listeners when add manually is selected and none are chosen', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.MANUAL);
      formHelper.setValue('listeners', []);
      form.get('listeners')?.updateValueAndValidity();

      expect(form.get('listeners')?.hasError('required')).toBeTruthy();
    });

    it('should not require listeners when auto-fetch is selected', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.AUTO_FETCH);
      formHelper.setValue('listeners', []);
      form.get('listeners')?.updateValueAndValidity();

      expect(form.get('listeners')?.hasError('required')).toBeFalsy();
    });

    it('should not require subnet mask when useGroupNetworkMask is true', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.AUTO_FETCH);
      formHelper.setValue('useGroupNetworkMask', true);
      formHelper.setValue('subnetMask', '');
      form.get('subnetMask')?.updateValueAndValidity();

      expect(form.get('subnetMask')?.hasError('required')).toBeFalsy();
      expect(form.get('subnetMask')?.hasError('cidrNetwork')).toBeFalsy();
    });

    it('should reject invalid CIDR when subnet mask is required', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.AUTO_FETCH);
      formHelper.setValue('useGroupNetworkMask', false);
      formHelper.setValue('subnetMask', '192.168.1.0/2888');
      form.get('subnetMask')?.updateValueAndValidity();

      expect(form.get('subnetMask')?.hasError('cidrNetwork')).toBeTruthy();
    });

    it('should accept a valid CIDR subnet mask', () => {
      formHelper.setValue('listenerMode', component.LISTENER_MODE.AUTO_FETCH);
      formHelper.setValue('useGroupNetworkMask', false);
      formHelper.setValue('subnetMask', '192.168.1.0/24');
      form.get('subnetMask')?.updateValueAndValidity();

      expect(form.get('subnetMask')?.hasError('cidrNetwork')).toBeFalsy();
      expect(form.get('subnetMask')?.valid).toBeTruthy();
    });

    it('should populate gwGroupNetworkMasks and set useGroupNetworkMask when group has listener_network_masks', () => {
      const mockGwGroup = {
        service_id: mockGroupName,
        spec: {
          group: mockGroupName,
          listener_network_masks: ['10.0.0.0/24', '192.168.1.0/24']
        }
      };
      (nvmeofService.listGatewayGroups as jasmine.Spy).and.returnValue(of([[mockGwGroup]]));

      component.setHosts();

      expect(component.hasGroupNetworkMask).toBe(true);
      expect(component.gwGroupNetworkMasks).toEqual(['10.0.0.0/24', '192.168.1.0/24']);
      expect(component.formGroup.get('useGroupNetworkMask')?.value).toBe(true);
    });

    it('should fetch gateway groups once and share with getHostsForGroup', () => {
      (nvmeofService.listGatewayGroups as jasmine.Spy).calls.reset();
      (nvmeofService.getHostsForGroup as jasmine.Spy).calls.reset();

      component.listenersOnly = false;
      component.setHosts();

      expect(nvmeofService.listGatewayGroups).toHaveBeenCalledTimes(1);
      expect(nvmeofService.getHostsForGroup).toHaveBeenCalledWith(
        mockGroupName,
        jasmine.any(Object)
      );
    });

    it('should not fetch gateway groups separately when listenersOnly is true', () => {
      (nvmeofService.listGatewayGroups as jasmine.Spy).calls.reset();
      (nvmeofService.getHostsForGroup as jasmine.Spy).calls.reset();

      component.listenersOnly = true;
      component.setHosts();

      expect(nvmeofService.listGatewayGroups).not.toHaveBeenCalled();
      expect(nvmeofService.getHostsForGroup).toHaveBeenCalledWith(mockGroupName, undefined);
    });
  });
});
