import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { NgbActiveModal, NgbTypeaheadModule } from '@ng-bootstrap/ng-bootstrap';

import { SharedModule } from '~/app/shared/shared.module';
import {
  NvmeofSubsystemsFormComponent,
  SubsystemPayload
} from './nvmeof-subsystems-form.component';
import { NvmeofService } from '~/app/shared/api/nvmeof.service';
import { NvmeofSubsystemsStepOneComponent } from './nvmeof-subsystem-step-1/nvmeof-subsystem-step-1.component';
import {
  ComboBoxModule,
  FileUploaderModule,
  GridModule,
  InputModule,
  RadioModule,
  TagModule
} from 'carbon-components-angular';
import { NvmeofSubsystemsStepThreeComponent } from './nvmeof-subsystem-step-3/nvmeof-subsystem-step-3.component';
import { AUTHENTICATION, HOST_TYPE } from '~/app/shared/models/nvmeof';
import { NvmeofSubsystemsStepTwoComponent } from './nvmeof-subsystem-step-2/nvmeof-subsystem-step-2.component';
import { NvmeofSubsystemsStepFourComponent } from './nvmeof-subsystem-step-4/nvmeof-subsystem-step-4.component';
import { of, throwError } from 'rxjs';
import { NvmeofStateService } from '../nvmeof-state.service';

describe('NvmeofSubsystemsFormComponent', () => {
  let component: NvmeofSubsystemsFormComponent;
  let fixture: ComponentFixture<NvmeofSubsystemsFormComponent>;
  let nvmeofService: NvmeofService;
  let nvmeofStateService: { requestRefresh: jest.Mock };
  const mockTimestamp = 1720693470789;
  const mockGroupName = 'default';
  const mockPayload: SubsystemPayload = {
    nqn: '',
    gw_group: mockGroupName,
    subsystemDchapKey: 'Q2VwaE52bWVvRkNoYXBTeW50aGV0aWNLZXkxMjM0NTY=',
    addedHosts: [],
    hostType: HOST_TYPE.ALL,
    listeners: [],
    hostDchapKeyList: [],
    authType: AUTHENTICATION.Bidirectional
  };

  beforeEach(async () => {
    spyOn(Date, 'now').and.returnValue(mockTimestamp);
    nvmeofStateService = { requestRefresh: jest.fn() };
    await TestBed.configureTestingModule({
      declarations: [
        NvmeofSubsystemsFormComponent,
        NvmeofSubsystemsStepOneComponent,
        NvmeofSubsystemsStepThreeComponent,
        NvmeofSubsystemsStepTwoComponent,
        NvmeofSubsystemsStepFourComponent
      ],
      providers: [
        NgbActiveModal,
        {
          provide: ActivatedRoute,
          useValue: {
            queryParams: of({ group: mockGroupName })
          }
        },
        { provide: NvmeofStateService, useValue: nvmeofStateService }
      ],
      imports: [
        HttpClientTestingModule,
        NgbTypeaheadModule,
        ReactiveFormsModule,
        RouterTestingModule,
        SharedModule,
        InputModule,
        GridModule,
        RadioModule,
        TagModule,
        FileUploaderModule,
        ComboBoxModule
      ]
    }).compileComponents();

    fixture = TestBed.createComponent(NvmeofSubsystemsFormComponent);
    component = fixture.componentInstance;
    component.ngOnInit();
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('should test form', () => {
    beforeEach(() => {
      nvmeofService = TestBed.inject(NvmeofService);
      spyOn(nvmeofService, 'createSubsystem').and.returnValue(of({}));
      spyOn(nvmeofService, 'addSubsystemInitiators').and.returnValue(of({}));
      spyOn(nvmeofService, 'createListeners').and.returnValue(of({}));
    });

    it('should be creating request correctly', () => {
      const expectedNqn = 'nqn.2001-07.com.ceph:' + mockTimestamp;
      mockPayload['nqn'] = expectedNqn;
      component.onSubmit(mockPayload);
      expect(nvmeofService.createSubsystem).toHaveBeenCalledWith({
        nqn: expectedNqn,
        gw_group: mockGroupName,
        dhchap_key: 'Q2VwaE52bWVvRkNoYXBTeW50aGV0aWNLZXkxMjM0NTY='
      });
    });

    it('should include network_mask in createSubsystem request when listenerMode is auto-fetch and subnetMask is set', () => {
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: '',
        listeners: [],
        authType: AUTHENTICATION.Unidirectional,
        hostDchapKeyList: [],
        listenerMode: 'auto-fetch',
        subnetMask: '192.168.1.0/24'
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.createSubsystem).toHaveBeenCalledWith({
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        dhchap_key: '',
        network_mask: ['192.168.1.0/24']
      });
    });

    it('should set use_group_config_network_masks when useGroupNetworkMask is true', () => {
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: '',
        listeners: [],
        authType: AUTHENTICATION.Unidirectional,
        hostDchapKeyList: [],
        listenerMode: 'auto-fetch',
        useGroupNetworkMask: true,
        // UI may still carry the group's masks for display; create must not
        // snapshot them into network_mask.
        groupNetworkMasks: ['192.168.100.0/24']
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.createSubsystem).toHaveBeenCalledWith({
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        dhchap_key: '',
        use_group_config_network_masks: true
      });
    });

    it('should not include network_mask in createSubsystem request when listenerMode is manual', () => {
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: '',
        listeners: [],
        authType: AUTHENTICATION.Unidirectional,
        hostDchapKeyList: [],
        listenerMode: 'manual',
        subnetMask: '192.168.1.0/24'
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.createSubsystem).toHaveBeenCalledWith({
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        dhchap_key: ''
      });
    });

    it('should call createListeners when listenerMode is manual and listeners are provided', () => {
      const listeners = [{ content: 'host1', addr: '10.0.0.1' }];
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: '',
        listeners,
        authType: AUTHENTICATION.Unidirectional,
        hostDchapKeyList: [],
        listenerMode: 'manual'
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.createListeners).toHaveBeenCalledWith(
        'test-nqn.default',
        mockGroupName,
        listeners
      );
    });

    it('should not call createListeners when listenerMode is auto-fetch', () => {
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: '',
        listeners: [{ content: 'host1', addr: '10.0.0.1' }],
        authType: AUTHENTICATION.Unidirectional,
        hostDchapKeyList: [],
        listenerMode: 'auto-fetch',
        subnetMask: '10.0.0.0/24'
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.createListeners).not.toHaveBeenCalled();
    });

    it('should add initiators with wildcard when hostType is ALL', () => {
      const payload: SubsystemPayload = {
        nqn: 'test-nqn',
        gw_group: mockGroupName,
        addedHosts: [],
        hostType: HOST_TYPE.ALL,
        subsystemDchapKey: 'Q2VwaE52bWVvRkNoYXBTeW50aGV0aWNLZXkxMjM0NTY=',
        listeners: [],
        authType: AUTHENTICATION.Bidirectional,
        hostDchapKeyList: []
      };

      component.group = mockGroupName;
      component.onSubmit(payload);

      expect(nvmeofService.addSubsystemInitiators).toHaveBeenCalledWith('test-nqn.default', {
        allow_all: true,
        hosts: [],
        gw_group: mockGroupName
      });
    });

    it('should hide authentication step when host type is ALL', () => {
      component.onHostTypeChanged(HOST_TYPE.ALL);

      expect(component.showAuthStep).toBeFalsy();
      expect(component.steps.some((step) => step.label === 'Authentication')).toBeFalsy();
    });

    it('should show authentication step when host type is SPECIFIC', () => {
      component.onHostTypeChanged(HOST_TYPE.ALL);
      component.onHostTypeChanged(HOST_TYPE.SPECIFIC);

      expect(component.showAuthStep).toBeTruthy();
      expect(component.steps.some((step) => step.label === 'Authentication')).toBeTruthy();
    });

    it('should request list refresh after successful create', () => {
      const router = TestBed.inject(Router);
      spyOn(router, 'navigate').and.returnValue(Promise.resolve(true));
      mockPayload['nqn'] = 'test-nqn';
      component.group = mockGroupName;

      component.onSubmit(mockPayload);

      expect(nvmeofStateService.requestRefresh).toHaveBeenCalledTimes(1);
    });

    it('should not request list refresh after failed create', () => {
      (nvmeofService.createSubsystem as jasmine.Spy).and.returnValue(
        throwError(() => ({ error: { detail: 'create failed' }, preventDefault() {} }))
      );
      const router = TestBed.inject(Router);
      spyOn(router, 'navigate').and.returnValue(Promise.resolve(true));
      mockPayload['nqn'] = 'test-nqn';
      component.group = mockGroupName;

      component.onSubmit(mockPayload);

      expect(nvmeofStateService.requestRefresh).not.toHaveBeenCalled();
    });
  });
});
