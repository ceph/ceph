import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { Validators } from '@angular/forms';
import { configureTestBed } from '~/testing/unit-test-helper';
import { RouterTestingModule } from '@angular/router/testing';
import { FormatterService } from '~/app/shared/services/formatter.service';
import { NfsType, QOSType } from '../models/nfs-cluster-config';
import { NfsRateLimitComponent } from './nfs-rate-limit.component';

describe('NfsRateLimitComponent', () => {
  let component: NfsRateLimitComponent;
  let fixture: ComponentFixture<NfsRateLimitComponent>;

  configureTestBed({
    imports: [HttpClientTestingModule, RouterTestingModule, NfsRateLimitComponent],
    providers: [FormatterService]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(NfsRateLimitComponent);
    component = fixture.componentInstance;
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('loadConditionCheck', () => {
    beforeEach(() => {
      component.isEdit = true;
    });
    it('should handle type "cluster" with QoS enabled', () => {
      component.type = NfsType.cluster;
      component.nfsClusterData = { enable_bw_control: true } as any;
      spyOn(component, 'setFormData');
      component.loadConditionCheck();
      expect(component.allowQoS).toBeTruthy();
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsClusterData);
    });

    it('should handle type "export" with cluster QoS enabled', () => {
      component.type = NfsType.export;
      component.nfsClusterData = { enable_bw_control: true } as any;
      spyOn(component, 'setFormData');
      component.loadConditionCheck();
      expect(component.allowQoS).toBeTruthy();
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsExportdata);
    });

    it('should handle type "export" with export QoS enabled and cluster QoS disabled', () => {
      component.type = NfsType.export;
      component.nfsClusterData = { enable_bw_control: false } as any;
      component.nfsExportdata = { enable_bw_control: true } as any;
      spyOn(component, 'registerQoSChange');
      spyOn(component, 'setFormData');
      spyOn(component, 'showDisabledField');
      component.loadConditionCheck();
      expect(component.allowQoS).toBeTruthy();
      expect(component.registerQoSChange).toHaveBeenCalledWith(component.nfsClusterData.qos_type);
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsExportdata);
      expect(component.showDisabledField).toHaveBeenCalled();
    });

    it('should handle type "export" with both cluster and export QoS disabled', () => {
      component.type = NfsType.export;
      component.nfsClusterData = { enable_bw_control: false } as any;
      component.nfsExportdata = { enable_bw_control: false } as any;
      component.loadConditionCheck();
      expect(component.allowQoS).toBeFalsy();
    });

    it('should handle type "cluster" with IOPS enabled', () => {
      component.type = NfsType.cluster;
      component.nfsClusterData = { enable_iops_control: true } as any;
      spyOn(component, 'setFormData');

      component.loadConditionCheck();

      expect(component.allowIops).toBeTruthy();
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsClusterData);
    });

    it('should handle type "export" with IOPS enabled for export and cluster disabled', () => {
      component.type = NfsType.export;
      component.nfsClusterData = { enable_iops_control: false } as any;
      component.nfsExportdata = { enable_iops_control: true } as any;
      spyOn(component, 'registerQoSChange');
      spyOn(component, 'setFormData');
      spyOn(component, 'showDisabledIopsField');

      component.loadConditionCheck();

      expect(component.allowIops).toBeTruthy();
      expect(component.registerQoSChange).toHaveBeenCalledWith(component.nfsClusterData.qos_type);
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsExportdata);
      expect(component.showDisabledIopsField).toHaveBeenCalled();
    });

    it('should call setFormData only once for export when both bandwidth and IOPS are enabled', () => {
      component.type = NfsType.export;
      component.nfsClusterData = {
        enable_bw_control: true,
        enable_iops_control: true,
        qos_type: QOSType.PerShare
      } as any;
      spyOn(component, 'setFormData');

      component.loadConditionCheck();

      expect(component.allowQoS).toBeTruthy();
      expect(component.allowIops).toBeTruthy();
      expect(component.setFormData).toHaveBeenCalledTimes(1);
      expect(component.setFormData).toHaveBeenCalledWith(component.nfsExportdata);
    });
  });

  describe('setValidation', () => {
    beforeEach(() => {
      component.createForm();
    });

    it('should require qos_type when bandwidth or IOPS is enabled', () => {
      component.rateLimitForm.controls['qos_type'].setValue('');
      component.rateLimitForm.controls['enable_qos'].setValue(true);
      component.setValidation();
      expect(component.rateLimitForm.controls['qos_type'].hasError('required')).toBe(true);

      component.rateLimitForm.controls['enable_qos'].setValue(false);
      component.rateLimitForm.controls['enable_ops'].setValue(true);
      component.setValidation();
      expect(component.rateLimitForm.controls['qos_type'].hasError('required')).toBe(true);

      component.rateLimitForm.controls['qos_type'].setValue(QOSType.PerShare);
      component.setValidation();
      expect(component.rateLimitForm.controls['qos_type'].hasError('required')).toBe(false);

      component.rateLimitForm.controls['enable_ops'].setValue(false);
      component.setValidation();
      expect(component.rateLimitForm.controls['qos_type'].hasError('required')).toBe(false);
    });

    it('should set validators for PerShare QoS type and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
      component.rateLimitForm.controls['enable_qos'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_export_read_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_export_write_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_write_bw'], 'removeValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_read_bw'], 'removeValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_export_read_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_export_write_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_write_bw'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_read_bw'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
    });

    it('should set validators for PerClient QoS type and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.controls['enable_qos'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_client_read_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_write_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_export_read_bw'], 'removeValidators');
      jest.spyOn(component.rateLimitForm.controls['max_export_write_bw'], 'removeValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_client_read_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_write_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_export_read_bw'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_export_write_bw'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
    });

    it('should set validators for PerShare_PerClient QoS type and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerShare_PerClient');
      component.rateLimitForm.controls['enable_qos'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_export_read_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_export_write_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_read_bw'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_write_bw'], 'addValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_export_read_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_export_write_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_read_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_write_bw'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
    });

    it('should set validators for PerShare QoS type for IOPS and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
      component.rateLimitForm.controls['enable_ops'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_export_iops'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_iops'], 'removeValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_export_iops'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_iops'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
    });

    it('should set validators for PerClient QoS type for IOPS and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.controls['enable_ops'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_client_iops'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_export_iops'], 'removeValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_client_iops'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_export_iops'].removeValidators
      ).toHaveBeenCalledWith(Validators.required);
    });

    it('should set validators for PerShare_PerClient QoS type for IOPS and remove for others', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerShare_PerClient');
      component.rateLimitForm.controls['enable_ops'].setValue(true);
      jest.spyOn(component.rateLimitForm.controls['max_export_iops'], 'addValidators');
      jest.spyOn(component.rateLimitForm.controls['max_client_iops'], 'addValidators');
      component.setValidation();
      expect(
        component.rateLimitForm.controls['max_export_iops'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
      expect(
        component.rateLimitForm.controls['max_client_iops'].addValidators
      ).toHaveBeenCalledWith(Validators.required);
    });
  });

  describe('registerQoSChange', () => {
    it('should set validation when QoS type changes', () => {
      component.isEdit = true;
      component.nfsClusterData = { qos_type: 'oldType' } as any;
      jest.spyOn(component, 'setValidation');

      component.registerQoSChange('newType');

      expect(component.setValidation).toHaveBeenCalled();
    });

    it('should set validation when QoS type is unchanged', () => {
      component.isEdit = true;
      component.nfsClusterData = { qos_type: 'sameType' } as any;
      jest.spyOn(component, 'setValidation');

      component.registerQoSChange('sameType');

      expect(component.setValidation).toHaveBeenCalled();
    });
  });

  describe('setFormData', () => {
    beforeEach(() => {
      component.createForm();
    });

    it('should set form data correctly', () => {
      const data = {
        enable_bw_control: true,
        enable_iops_control: false,
        qos_type: 'PerShare',
        max_export_read_bw: 1048576,
        max_export_write_bw: 2097152
      };
      component.setFormData(data);
      expect(component.rateLimitForm.get('enable_qos')?.value).toBe(data.enable_bw_control);
      expect(component.rateLimitForm.get('enable_ops')?.value).toBe(data.enable_iops_control);
      expect(component.rateLimitForm.get('qos_type')?.value).toBe(data.qos_type);
      expect(component.rateLimitForm.get('max_export_read_bw')?.value).toBe(1);
      expect(component.rateLimitForm.get('max_export_read_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_export_write_bw')?.value).toBe(2);
      expect(component.rateLimitForm.get('max_export_write_bw_unit')?.value).toBe('MiB/s');
    });

    it('should handle KiB/s values', () => {
      const data = {
        enable_bw_control: true,
        enable_iops_control: false,
        qos_type: 'PerShare',
        max_export_read_bw: 5120,
        max_export_write_bw: 10240
      };
      component.setFormData(data);
      expect(component.rateLimitForm.get('max_export_read_bw')?.value).toBe(5);
      expect(component.rateLimitForm.get('max_export_read_bw_unit')?.value).toBe('KiB/s');
      expect(component.rateLimitForm.get('max_export_write_bw')?.value).toBe(10);
      expect(component.rateLimitForm.get('max_export_write_bw_unit')?.value).toBe('KiB/s');
    });

    it('should handle IOPS data', () => {
      const data = {
        enable_bw_control: false,
        enable_iops_control: true,
        qos_type: 'PerShare',
        max_export_iops: 500,
        max_client_iops: 1000
      };
      component.setFormData(data);
      expect(component.rateLimitForm.get('max_export_iops')?.value).toBe(500);
      expect(component.rateLimitForm.get('max_client_iops')?.value).toBe(1000);
    });

    it('should preserve combined bandwidth settings without requiring split fields', () => {
      const data = {
        enable_bw_control: true,
        enable_iops_control: false,
        qos_type: 'PerShare',
        combined_rw_bw_control: true,
        max_export_combined_bw: 1048576
      };
      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerShare);
      component.setFormData(data);

      expect(component.combinedBwCtrl).toBe(true);
      expect(component.rateLimitForm.get('max_export_read_bw')?.valid).toBe(true);
      expect(component.rateLimitForm.get('max_export_write_bw')?.valid).toBe(true);
      expect(component._getRateLimitArgs()).toEqual(
        expect.objectContaining({
          enable_qos: true,
          combined_rw_bw_control: true,
          max_export_combined_bw: 1048576,
          max_client_combined_bw: 0
        })
      );
    });

    it('should clear combined bandwidth when split read/write fields are edited', () => {
      component.setFormData({
        enable_bw_control: true,
        enable_iops_control: false,
        qos_type: 'PerShare',
        combined_rw_bw_control: true,
        max_export_combined_bw: 1048576
      });
      expect(component.combinedBwCtrl).toBe(true);

      component.onSplitBwEdit();

      expect(component.combinedBwCtrl).toBe(false);
      expect(component._getRateLimitArgs().combined_rw_bw_control).toBe(false);
    });
  });

  describe('getRateLimitFormValue', () => {
    it('should return rate limit args', () => {
      const rateLimitArgs = { enable_qos: true } as any;
      jest.spyOn(component, '_getRateLimitArgs').mockReturnValue(rateLimitArgs);
      const result = component.getRateLimitFormValue();
      expect(result).toBe(rateLimitArgs);
      expect(component._getRateLimitArgs).toHaveBeenCalled();
    });
  });

  describe('createForm', () => {
    it('should create the form with default values', () => {
      component.createForm();
      expect(component.rateLimitForm.get('enable_qos')?.value).toBe(false);
      expect(component.rateLimitForm.get('qos_type')?.value).toBe(QOSType.PerShare);
      expect(component.rateLimitForm.get('max_export_read_bw')?.value).toBeNull();
      expect(component.rateLimitForm.get('max_export_write_bw')?.value).toBeNull();
      expect(component.rateLimitForm.get('max_client_read_bw')?.value).toBeNull();
      expect(component.rateLimitForm.get('max_client_write_bw')?.value).toBeNull();
      expect(component.rateLimitForm.get('max_export_read_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_export_write_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_client_read_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_client_write_bw_unit')?.value).toBe('MiB/s');
    });
  });

  describe('showDisabledField', () => {
    beforeEach(() => {
      component.createForm();
    });

    it('should disable the appropriate fields', () => {
      component.showDisabledField();
      expect(component.rateLimitForm.get('enable_qos')?.disabled).toBeTruthy();
      expect(component.rateLimitForm.get('max_export_read_bw')?.disabled).toBeTruthy();
      expect(component.rateLimitForm.get('max_export_write_bw')?.disabled).toBeTruthy();
      expect(component.rateLimitForm.get('max_client_read_bw')?.disabled).toBeTruthy();
      expect(component.rateLimitForm.get('max_client_write_bw')?.disabled).toBeTruthy();
    });
  });

  describe('_getRateLimitArgs', () => {
    beforeEach(() => {
      component.createForm();
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
    });

    it('should return the correct rate limit args for PerShare', () => {
      component.rateLimitForm.get('enable_qos')?.setValue(true);
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
      component.rateLimitForm.get('max_export_read_bw')?.setValue(100);
      component.rateLimitForm.get('max_export_read_bw_unit')?.setValue('MiB/s');
      component.rateLimitForm.get('max_export_write_bw')?.setValue(200);
      component.rateLimitForm.get('max_export_write_bw_unit')?.setValue('MiB/s');
      const result = component._getRateLimitArgs();
      expect(result.enable_qos).toBe(true);
      expect(result.qos_type).toBe('PerShare');
      expect(result.max_export_read_bw).toBe(100 * 1024 * 1024);
      expect(result.max_export_write_bw).toBe(200 * 1024 * 1024);
    });

    it('should return the correct rate limit args for PerClient', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.get('enable_qos')?.setValue(true);
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.get('max_client_read_bw')?.setValue(300);
      component.rateLimitForm.get('max_client_read_bw_unit')?.setValue('KiB/s');
      component.rateLimitForm.get('max_client_write_bw')?.setValue(400);
      component.rateLimitForm.get('max_client_write_bw_unit')?.setValue('KiB/s');
      const result = component._getRateLimitArgs();
      expect(result.enable_qos).toBe(true);
      expect(result.qos_type).toBe('PerClient');
      expect(result.max_client_read_bw).toBe(300 * 1024);
      expect(result.max_client_write_bw).toBe(400 * 1024);
    });

    it('should return the correct rate limit args for PerSharePerClient', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerShare_PerClient');
      component.rateLimitForm.get('enable_qos')?.setValue(true);
      component.rateLimitForm.get('qos_type')?.setValue('PerShare_PerClient');
      component.rateLimitForm.get('max_export_read_bw')?.setValue(100);
      component.rateLimitForm.get('max_export_read_bw_unit')?.setValue('GiB/s');
      component.rateLimitForm.get('max_export_write_bw')?.setValue(200);
      component.rateLimitForm.get('max_export_write_bw_unit')?.setValue('MiB/s');
      component.rateLimitForm.get('max_client_read_bw')?.setValue(300);
      component.rateLimitForm.get('max_client_read_bw_unit')?.setValue('KiB/s');
      component.rateLimitForm.get('max_client_write_bw')?.setValue(400);
      component.rateLimitForm.get('max_client_write_bw_unit')?.setValue('MiB/s');
      const result = component._getRateLimitArgs();
      expect(result.enable_qos).toBe(true);
      expect(result.qos_type).toBe('PerShare_PerClient');
      expect(result.max_export_read_bw).toBe(100 * 1024 * 1024 * 1024);
      expect(result.max_export_write_bw).toBe(200 * 1024 * 1024);
      expect(result.max_client_read_bw).toBe(300 * 1024);
      expect(result.max_client_write_bw).toBe(400 * 1024 * 1024);
    });

    it('should return defaults when QoS is disabled', () => {
      component.rateLimitForm.get('enable_qos')?.setValue(false);
      const result = component._getRateLimitArgs();
      expect(result.enable_qos).toBe(false);
      expect(result.max_export_read_bw).toBe(0);
    });
  });

  describe('_getRateLimitOpsArgs', () => {
    beforeEach(() => {
      component.createForm();
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
    });

    it('should return IOPS args for PerShare using unified qos_type', () => {
      component.rateLimitForm.get('enable_ops')?.setValue(true);
      component.rateLimitForm.get('qos_type')?.setValue('PerShare');
      component.rateLimitForm.get('max_export_iops')?.setValue(500);
      const result = component._getRateLimitOpsArgs();
      expect(result.enable_ops).toBe(true);
      expect(result.qos_type).toBe('PerShare');
      expect(result.max_export_iops).toBe(500);
    });

    it('should return IOPS args for PerClient using unified qos_type', () => {
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.get('enable_ops')?.setValue(true);
      component.rateLimitForm.get('qos_type')?.setValue('PerClient');
      component.rateLimitForm.get('max_client_iops')?.setValue(1000);
      const result = component._getRateLimitOpsArgs();
      expect(result.enable_ops).toBe(true);
      expect(result.qos_type).toBe('PerClient');
      expect(result.max_client_iops).toBe(1000);
    });

    it('should return defaults when IOPS is disabled', () => {
      component.rateLimitForm.get('enable_ops')?.setValue(false);
      const result = component._getRateLimitOpsArgs();
      expect(result.enable_ops).toBe(false);
      expect(result.max_export_iops).toBe(0);
    });
  });

  describe('toggle defaults and recommended values', () => {
    beforeEach(() => {
      component.createForm();
    });

    it('should set PerShare and prefill bandwidth defaults on toggle on', () => {
      expect(component.bwEnabled).toBe(false);
      component.onBandwidthToggle();
      expect(component.bwEnabled).toBe(true);
      expect(component.rateLimitForm.get('qos_type')?.value).toBe(QOSType.PerShare);
      expect(component.rateLimitForm.get('max_export_write_bw')?.value).toBe(100);
      expect(component.rateLimitForm.get('max_export_read_bw')?.value).toBe(100);
      expect(component.rateLimitForm.get('max_export_write_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_export_read_bw_unit')?.value).toBe('MiB/s');
    });

    it('should set PerShare and prefill the IOPS default on toggle on', () => {
      expect(component.iopsEnabled).toBe(false);
      component.onIopsToggle();
      expect(component.iopsEnabled).toBe(true);
      expect(component.rateLimitForm.get('qos_type')?.value).toBe(QOSType.PerShare);
      expect(component.rateLimitForm.get('max_export_iops')?.value).toBe(1000);
    });

    it('should prefill client defaults when changing qos type to PerClient', () => {
      component.onBandwidthToggle();
      component.onIopsToggle();
      component.registerQoSChange(QOSType.PerClient);
      expect(component.rateLimitForm.get('max_client_write_bw')?.value).toBe(100);
      expect(component.rateLimitForm.get('max_client_read_bw')?.value).toBe(100);
      expect(component.rateLimitForm.get('max_client_write_bw_unit')?.value).toBe('MiB/s');
      expect(component.rateLimitForm.get('max_client_iops')?.value).toBe(1000);
    });

    it('should keep an existing value when applying defaults', () => {
      component.rateLimitForm.get('max_export_write_bw')?.setValue(250);
      component.onBandwidthToggle();
      expect(component.rateLimitForm.get('max_export_write_bw')?.value).toBe(250);
      expect(component.rateLimitForm.get('max_export_read_bw')?.value).toBe(100);
    });
  });

  describe('visibility getters', () => {
    beforeEach(() => {
      component.createForm();
    });

    it('should correctly evaluate showBwLimit and showIopsLimit for cluster', () => {
      component.type = NfsType.cluster;
      expect(component.showBwLimit).toBe(true);
      expect(component.showIopsLimit).toBe(true);
    });

    it('should correctly evaluate showBwLimit and showIopsLimit for export', () => {
      component.type = NfsType.export;
      component.nfsClusterData = { qos_type: QOSType.PerShare } as any;
      component.allowQoS = true;
      component.allowIops = false;
      expect(component.showBwLimit).toBe(true);
      expect(component.showIopsLimit).toBe(false);

      component.nfsClusterData = { qos_type: QOSType.PerClient } as any;
      expect(component.showBwLimit).toBe(false);
      expect(component.showIopsLimit).toBe(false);
    });

    it('should correctly evaluate showShareBw and showShareIops', () => {
      component.bwEnabled = true;
      component.iopsEnabled = false;
      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerShare);
      expect(component.showShareBw).toBe(true);
      expect(component.showShareIops).toBe(false);

      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerClient);
      expect(component.showShareBw).toBe(false);

      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerSharePerClient);
      expect(component.showShareBw).toBe(true);
    });

    it('should correctly evaluate showClientBw and showClientIops', () => {
      component.bwEnabled = true;
      component.iopsEnabled = true;

      component.type = NfsType.cluster;
      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerClient);
      expect(component.showClientBw).toBe(true);
      expect(component.showClientIops).toBe(true);

      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerShare);
      expect(component.showClientBw).toBe(false);
      expect(component.showClientIops).toBe(false);

      component.type = NfsType.export;
      component.rateLimitForm.get('qos_type')?.setValue(QOSType.PerSharePerClient);
      expect(component.showClientBw).toBe(true);
      expect(component.showClientIops).toBe(true);
    });
  });

  describe('template rendering', () => {
    it('should render bandwidth fields after enabling the bandwidth toggle', () => {
      component.type = NfsType.cluster;
      component.isEdit = false;
      fixture.detectChanges();
      const el: HTMLElement = fixture.nativeElement;
      expect(el.querySelectorAll('cds-number').length).toBe(0);

      (el.querySelector('cds-toggle button') as HTMLElement).click();
      fixture.detectChanges();

      expect(component.bwEnabled).toBe(true);
      expect(el.querySelectorAll('cds-number').length).toBe(2);
    });
  });
});
