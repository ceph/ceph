import { Component, EventEmitter, OnInit, Output, ViewEncapsulation } from '@angular/core';
import { UntypedFormControl } from '@angular/forms';

import { OsdService } from '~/app/shared/api/osd.service';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { TearsheetStep } from '~/app/shared/models/tearsheet-step';
import { DriveGroup } from '../../osd/osd-form/drive-group.model';

@Component({
  selector: 'cd-create-cluster-step-2',
  templateUrl: './create-cluster-step-2.component.html',
  styleUrls: ['./create-cluster-step-2.component.scss'],
  standalone: false,
  encapsulation: ViewEncapsulation.None
})
export class CreateClusterStep2Component implements OnInit, TearsheetStep {
  @Output() skipStep = new EventEmitter<void>();

  formGroup: CdFormGroup;
  showForm = false;

  constructor(private osdService: OsdService) {}

  ngOnInit() {
    this.formGroup = new CdFormGroup({
      // Default to skipped so Tearsheet "Next" without creating OSDs is treated as skip.
      // Explicit Skip and successful inline create also keep this true so final submit
      // does not create OSDs again (inline form already called osdService.create).
      skipped: new UntypedFormControl(true),
      created: new UntypedFormControl(false),
      driveGroup: new UntypedFormControl(null),
      selectedOption: new UntypedFormControl(null),
      simpleDeployment: new UntypedFormControl(true)
    });
  }

  onSkip() {
    this.clearPendingOsdFormState();
    this.formGroup.patchValue({
      skipped: true,
      created: false,
      driveGroup: null,
      selectedOption: null
    });
    this.skipStep.emit();
  }

  onOsdCreated() {
    this.showForm = false;
    // OSDs were already created by cd-osd-form; mark so final Add Storage does not recreate.
    this.formGroup.patchValue({ skipped: true, created: true });
  }

  onFormCancelled() {
    this.showForm = false;
    this.clearPendingOsdFormState();
    // Cancelled without creating — keep step as skipped for final submit / Next.
    this.formGroup.patchValue({
      skipped: true,
      driveGroup: null,
      selectedOption: null
    });
  }

  private clearPendingOsdFormState() {
    // cd-osd-form persists values into OsdService on destroy; clear so Review/submit
    // do not treat a cancelled form as create intent.
    this.osdService.selectedFormValues = null;
    this.osdService.isDeployementModeSimple = true;
    this.osdService.osdDevices = [];
  }

  onCreateAction() {
    this.showForm = true;
  }

  setDriveGroup(driveGroup: DriveGroup) {
    this.formGroup.patchValue({ driveGroup });
  }

  setDeploymentOptions(option: object) {
    this.formGroup.patchValue({ selectedOption: option });
  }

  setDeploymentMode(mode: boolean) {
    this.formGroup.patchValue({ simpleDeployment: mode });
  }

  /** Called when leaving this step via Tearsheet Next without using Skip. */
  markSkippedIfNotCreated() {
    if (!this.formGroup?.get('created')?.value) {
      this.formGroup.patchValue({ skipped: true });
    }
  }
}
