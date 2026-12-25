import { HttpClientTestingModule } from '@angular/common/http/testing';
import { NO_ERRORS_SCHEMA } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { RouterTestingModule } from '@angular/router/testing';

import { CheckboxModule, InputModule, ModalModule, SelectModule } from 'carbon-components-angular';

import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { UpgradeStartModalComponent } from './upgrade-start-modal.component';

describe('UpgradeStartModalComponent', () => {
  let component: UpgradeStartModalComponent;
  let fixture: ComponentFixture<UpgradeStartModalComponent>;

  configureTestBed({
    imports: [
      HttpClientTestingModule,
      ReactiveFormsModule,
      RouterTestingModule,
      SharedModule,
      ModalModule,
      SelectModule,
      InputModule,
      CheckboxModule
    ],
    schemas: [NO_ERRORS_SCHEMA],
    declarations: [UpgradeStartModalComponent]
  });

  const create = (healthStatus?: string, selectedVersion?: string) => {
    fixture = TestBed.createComponent(UpgradeStartModalComponent);
    component = fixture.componentInstance;
    component.versions = ['18.1.0', '18.1.1'];
    component.healthStatus = healthStatus;
    component.selectedVersion = selectedVersion;
    fixture.detectChanges();
  };

  it('should create', () => {
    create('HEALTH_OK');
    expect(component).toBeTruthy();
  });

  it('should not ask for acknowledgement when the cluster is healthy', () => {
    create('HEALTH_OK');
    expect(component.upgradeForm.contains('acknowledgeHealth')).toBeFalsy();
    expect(fixture.nativeElement.querySelector('#acknowledgeHealth')).toBeNull();
    component.upgradeForm.get('availableVersions').setValue('18.1.1');
    expect(component.upgradeForm.valid).toBeTruthy();
  });

  it('should require acknowledgement when the cluster is not healthy', () => {
    create('HEALTH_WARN');
    expect(fixture.nativeElement.querySelector('#acknowledgeHealth')).not.toBeNull();
    component.upgradeForm.get('availableVersions').setValue('18.1.1');
    expect(component.upgradeForm.valid).toBeFalsy();
    component.upgradeForm.get('acknowledgeHealth').setValue(true);
    expect(component.upgradeForm.valid).toBeTruthy();
  });

  it('should preselect the version passed in', () => {
    create('HEALTH_ERR', '18.1.1');
    expect(component.upgradeForm.getValue('availableVersions')).toBe('18.1.1');
  });
});
