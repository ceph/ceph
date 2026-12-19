import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed, fakeAsync, tick } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { RouterTestingModule } from '@angular/router/testing';
import { CephfsVolumeFormComponent } from './cephfs-form.component';
import { FormHelper, configureTestBed } from '~/testing/unit-test-helper';
import { SharedModule } from '~/app/shared/shared.module';

import { ReactiveFormsModule } from '@angular/forms';
import { By } from '@angular/platform-browser';
import { OrchestratorService } from '~/app/shared/api/orchestrator.service';
import { of, throwError } from 'rxjs';
import { PoolService } from '~/app/shared/api/pool.service';
import { CephfsService } from '~/app/shared/api/cephfs.service';
import {
  CheckboxModule,
  ComboBoxModule,
  GridModule,
  InputModule,
  SelectModule
} from 'carbon-components-angular';

describe('CephfsVolumeFormComponent', () => {
  let component: CephfsVolumeFormComponent;
  let fixture: ComponentFixture<CephfsVolumeFormComponent>;
  let formHelper: FormHelper;
  let orchService: OrchestratorService;
  let poolService: PoolService;
  let cephfsService: CephfsService;

  configureTestBed({
    imports: [
      BrowserAnimationsModule,
      SharedModule,
      HttpClientTestingModule,
      RouterTestingModule,
      ReactiveFormsModule,
      GridModule,
      InputModule,
      SelectModule,
      ComboBoxModule,
      CheckboxModule
    ],
    declarations: [CephfsVolumeFormComponent]
  });
  beforeEach(() => {
    fixture = TestBed.createComponent(CephfsVolumeFormComponent);
    component = fixture.componentInstance;
    formHelper = new FormHelper(component.form);
    orchService = TestBed.inject(OrchestratorService);
    poolService = TestBed.inject(PoolService);
    cephfsService = TestBed.inject(CephfsService);
    spyOn(orchService, 'status').and.returnValue(of({ available: true }));
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should validate proper names', fakeAsync(() => {
    const validNames = [
      'test',
      'test1234',
      'test_1234',
      'test-1234',
      'test.1234',
      'test12test',
      '.test'
    ];
    const invalidNames = ['1234', 'test@', 'test)'];

    for (const validName of validNames) {
      formHelper.setValue('name', validName, true);
      tick();
      formHelper.expectValid('name');
    }

    for (const invalidName of invalidNames) {
      formHelper.setValue('name', invalidName, true);
      tick();
      formHelper.expectError('name', 'pattern');
    }
  }));

  it('should show placement when orchestrator is available', () => {
    const placement = fixture.debugElement.query(By.css('#placement'));
    expect(placement).not.toBeNull();
  });

  describe('placement on create', () => {
    const pick = (comboId: string, item: string) => {
      const combo = fixture.debugElement.query(By.css(`cds-combo-box#${comboId}`));
      const option = () =>
        combo
          .queryAll(By.css('.cds--list-box__menu-item'))
          .find((el) => el.nativeElement.textContent.trim() === item);
      if (!option()) {
        combo.query(By.css('input')).nativeElement.click();
        fixture.detectChanges();
      }
      option().nativeElement.click();
      fixture.detectChanges();
    };

    const expectPlacement = (placement: object) =>
      expect(cephfsService.create).toHaveBeenCalledWith(
        'test_fs',
        { placement, unmanaged: false },
        null,
        null
      );

    beforeEach(() => {
      spyOn(cephfsService, 'create').and.returnValue(of(null));
      component.hostsAndLabels$ = of({
        hosts: [{ content: 'host1' }, { content: 'host2' }],
        labels: [{ content: 'mds' }, { content: 'nfs' }]
      });
      formHelper.setValue('name', 'test_fs');
    });

    it('should send only the last selected label', () => {
      formHelper.setValue('placement', 'label');
      fixture.detectChanges();
      pick('label', 'nfs');
      pick('label', 'mds');
      component.submit();
      expectPlacement({ label: 'mds' });
    });

    it('should send all selected hosts', () => {
      formHelper.setValue('placement', 'hosts');
      fixture.detectChanges();
      pick('hosts', 'host1');
      pick('hosts', 'host2');
      component.submit();
      expectPlacement({ hosts: ['host1', 'host2'] });
    });

    it('should send no placement when no host is selected', () => {
      formHelper.setValue('placement', 'hosts');
      fixture.detectChanges();
      component.submit();
      expectPlacement({});
    });
  });

  describe('when editing', () => {
    beforeEach(() => {
      component.editing = true;
      component.ngOnInit();
      fixture.detectChanges();
    });

    it('should not show placement while editing even if orch is available', () => {
      const placement = fixture.debugElement.query(By.css('#placement'));
      const label = fixture.debugElement.query(By.css('#label'));
      const hosts = fixture.debugElement.query(By.css('#hosts'));
      expect(placement).toBeNull();
      expect(label).toBeNull();
      expect(hosts).toBeNull();
    });

    it('should disable renaming and show info alert if disableRename is true', () => {
      component.disableRename = true;
      component.ngOnInit();
      fixture.detectChanges();
      const alertPanel = fixture.debugElement.query(By.css('cd-alert-panel'));
      expect(alertPanel).not.toBeNull();
    });

    it('should not show the alert if disableRename is false', () => {
      component.disableRename = false;
      component.ngOnInit();
      fixture.detectChanges();
      const alertPanel = fixture.debugElement.query(By.css('cd-alert-panel'));
      expect(alertPanel).toBeNull();
    });

    it('should disable the submit button only if disableRename is true', () => {
      component.disableRename = true;
      component.ngOnInit();
      fixture.detectChanges();
      const submitButton = fixture.debugElement.query(By.css('button[type=submit]'));
      expect(submitButton.nativeElement.disabled).toBeTruthy();

      // the submit button should only be disabled when the form is in edit mode
      component.editing = false;
      component.ngOnInit();
      fixture.detectChanges();
      expect(submitButton.nativeElement.disabled).toBeFalsy();

      // submit button should be enabled if disableRename is false
      component.editing = true;
      component.disableRename = false;
      component.ngOnInit();
      fixture.detectChanges();
      expect(submitButton.nativeElement.disabled).toBeFalsy();
    });
  });

  describe('pool list error handling when creating', () => {
    beforeEach(() => {
      component.editing = false;
      spyOn(cephfsService, 'getUsedPools').and.returnValue(of([]));
    });

    it('should treat a 403 on pool list as an empty list', fakeAsync(() => {
      spyOn(poolService, 'getList').and.returnValue(throwError({ status: 403 }));
      component.ngOnInit();
      tick();
      expect(component.pools).toEqual([]);
    }));

    it('should propagate non-403 errors from pool list', fakeAsync(() => {
      const err = { status: 500 };
      spyOn(poolService, 'getList').and.returnValue(throwError(err));
      let errorHandled = false;
      const origSetErrors = component.form.setErrors.bind(component.form);
      spyOn(component.form, 'setErrors').and.callFake((errors: any) => {
        if (errors?.cdSubmitButton) errorHandled = true;
        origSetErrors(errors);
      });
      component.ngOnInit();
      tick();
      expect(errorHandled).toBeTruthy();
    }));
  });
});
