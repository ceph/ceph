import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { By } from '@angular/platform-browser';
import { RouterTestingModule } from '@angular/router/testing';

import { CephModule } from '~/app/ceph/ceph.module';
import { CoreModule } from '~/app/core/core.module';
import { HostService } from '~/app/shared/api/host.service';
import { OsdService } from '~/app/shared/api/osd.service';
import { ConfirmationModalComponent } from '~/app/shared/components/confirmation-modal/confirmation-modal.component';
import { AppConstants } from '~/app/shared/constants/app.constants';
import { ModalService } from '~/app/shared/services/modal.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { CreateClusterComponent } from './create-cluster.component';
import { CreateClusterStep2Component } from './create-cluster-step-2/create-cluster-step-2.component';
import { CreateClusterStep3Component } from './create-cluster-step-3/create-cluster-step-3.component';

describe('CreateClusterComponent', () => {
  let component: CreateClusterComponent;
  let fixture: ComponentFixture<CreateClusterComponent>;
  let hostService: HostService;
  let osdService: OsdService;
  let modalServiceShowSpy: jasmine.Spy;
  const projectConstants: typeof AppConstants = AppConstants;

  configureTestBed({
    imports: [HttpClientTestingModule, RouterTestingModule, SharedModule, CoreModule, CephModule]
  });

  beforeEach(() => {
    TestBed.overrideComponent(CreateClusterStep3Component, {
      set: { template: '<div class="create-cluster-step-3"></div>' }
    });

    fixture = TestBed.createComponent(CreateClusterComponent);
    component = fixture.componentInstance;
    hostService = TestBed.inject(HostService);
    osdService = TestBed.inject(OsdService);
    modalServiceShowSpy = spyOn(TestBed.inject(ModalService), 'show').and.returnValue({
      close: jest.fn()
    });
    fixture.detectChanges();
  });

  const openTearsheet = () => {
    component.createCluster();
    fixture.detectChanges();
  };

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should have project name in welcome screen', () => {
    component.startClusterCreation = true;
    fixture.detectChanges();

    const nativeEl = fixture.debugElement.nativeElement;
    expect(nativeEl.textContent).toContain(`Welcome to ${projectConstants.projectName}`);
  });

  // @TODO: Opening modals in unit testing is broken since carbon.
  // Need to fix it properly
  it.skip('should show confirmation modal when cluster creation is skipped', () => {
    component.skipClusterCreation();
    expect(modalServiceShowSpy.calls.any()).toBeTruthy();
    expect(modalServiceShowSpy.calls.first().args[0]).toBe(ConfirmationModalComponent);
  });

  it('should show the tearsheet when cluster creation is started', () => {
    openTearsheet();
    const nativeEl = fixture.debugElement.nativeElement;
    expect(nativeEl.querySelector('cd-tearsheet')).not.toBe(null);
  });

  it('should have Add Hosts step component when cluster creation is started', () => {
    openTearsheet();
    const nativeEl = fixture.debugElement.nativeElement;
    expect(nativeEl.querySelector('cd-create-cluster-step-1')).not.toBe(null);
  });

  it('should show the host list in the first step', () => {
    openTearsheet();
    const nativeEl = fixture.debugElement.nativeElement;
    expect(nativeEl.querySelector('cd-hosts')).not.toBe(null);
  });

  it('should ensure osd creation did not happen when no devices are selected', () => {
    component.simpleDeployment = false;
    const osdServiceSpy = spyOn(osdService, 'create').and.callThrough();
    component.onSubmit();
    fixture.detectChanges();
    expect(osdServiceSpy).toHaveBeenCalledTimes(0);
  });

  it('should not create OSDs when Create OSDs step was skipped via Next', () => {
    openTearsheet();
    const osdServiceSpy = spyOn(osdService, 'create').and.callThrough();
    spyOn(component.tearsheet, 'getStepValueByLabel').and.returnValue({
      skipped: true,
      created: false,
      selectedOption: null,
      simpleDeployment: true
    });

    component.onSubmit();
    fixture.detectChanges();

    expect(component.stepsToSkip['Create OSDs']).toBe(true);
    expect(osdServiceSpy).toHaveBeenCalledTimes(0);
  });

  it('should not create OSDs from recommended defaults when step has no explicit intent', () => {
    openTearsheet();
    const osdServiceSpy = spyOn(osdService, 'create').and.callThrough();
    component.selectedOption = { option: 'cost_capacity', encrypted: false };
    component.simpleDeployment = true;
    spyOn(component.tearsheet, 'getStepValueByLabel').and.returnValue(null);

    component.onSubmit();
    fixture.detectChanges();

    expect(osdServiceSpy).toHaveBeenCalledTimes(0);
  });

  it('should ensure osd creation did happen when devices are selected', () => {
    openTearsheet();
    const osdServiceSpy = spyOn(osdService, 'create').and.callThrough();
    osdService.osdDevices['totalDevices'] = 1;
    const driveGroup = { spec: { service_id: 'dg1' }, setName: jest.fn(), setFeature: jest.fn() };
    spyOn(component.tearsheet, 'getStepValueByLabel').and.returnValue({
      skipped: false,
      created: false,
      simpleDeployment: false,
      selectedOption: { option: 'cost_capacity', encrypted: false },
      driveGroup
    });

    component.onSubmit();
    fixture.detectChanges();
    expect(osdServiceSpy).toHaveBeenCalledTimes(1);
  });

  it('should ensure host list call happened', () => {
    const hostServiceSpy = spyOn(hostService, 'list').and.callThrough();
    component.onSubmit();
    expect(hostServiceSpy).toHaveBeenCalledTimes(1);
  });

  it('should fire cluster submit when tearsheet Add Storage is clicked on review step', () => {
    const submitSpy = spyOn(component, 'onSubmit').and.callThrough();
    const hostServiceSpy = spyOn(hostService, 'list').and.callThrough();

    openTearsheet();
    component.onSubmit();
    fixture.detectChanges();

    expect(submitSpy).toHaveBeenCalled();
    expect(hostServiceSpy).toHaveBeenCalled();
  });

  it('should default Create OSDs step to skipped so Next acts as skip', () => {
    const stepFixture = TestBed.createComponent(CreateClusterStep2Component);
    stepFixture.detectChanges();
    expect(stepFixture.componentInstance.formGroup.get('skipped').value).toBe(true);
    expect(stepFixture.componentInstance.formGroup.get('created').value).toBe(false);
  });

  it('should not render a Skip button in the Create OSDs step', () => {
    const stepFixture = TestBed.createComponent(CreateClusterStep2Component);
    stepFixture.detectChanges();
    expect(stepFixture.debugElement.query(By.css('#skipStepBtn'))).toBeNull();
  });

  it('should mark Create OSDs skipped when validating leave without creating', () => {
    openTearsheet();
    const stepFixture = TestBed.createComponent(CreateClusterStep2Component);
    stepFixture.detectChanges();
    const osdStep = stepFixture.componentInstance;
    osdStep.formGroup.patchValue({
      skipped: false,
      created: false,
      selectedOption: { option: 'cost_capacity', encrypted: false }
    });
    component.osdStep = osdStep;

    component.onValidateStep({ step: 1 });

    expect(osdStep.formGroup.get('skipped').value).toBe(true);
    expect(osdStep.formGroup.get('selectedOption').value).toBeNull();
  });

  it('should clear Create OSDs skip when step has explicit create intent', () => {
    openTearsheet();
    component.stepsToSkip['Create OSDs'] = true;
    spyOn(component.tearsheet, 'getStepValueByLabel').and.returnValue({
      skipped: false,
      created: false,
      simpleDeployment: true,
      selectedOption: { option: 'cost_capacity', encrypted: false }
    });

    component['previousStepIndex'] = 1;
    component.onStepChanged({ current: 2 });

    expect(component.stepsToSkip['Create OSDs']).toBe(false);
  });

  it('should mark Create OSDs skipped when leaving step without create intent', () => {
    openTearsheet();
    component['previousStepIndex'] = 1;
    spyOn(component.tearsheet, 'getStepValueByLabel').and.returnValue({
      skipped: true,
      created: false
    });

    component.onStepChanged({ current: 2 });

    expect(component.stepsToSkip['Create OSDs']).toBe(true);
  });
});
