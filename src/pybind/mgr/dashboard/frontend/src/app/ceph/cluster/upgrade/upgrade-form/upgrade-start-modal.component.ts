import { Component, Inject, OnInit, Optional } from '@angular/core';
import { FormControl, Validators } from '@angular/forms';
import { Observable } from 'rxjs';
import { BaseModal } from 'carbon-components-angular';

import { Icons } from '~/app/shared/enum/icons.enum';
import { Permission } from '~/app/shared/models/permissions';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { UpgradeService } from '~/app/shared/api/upgrade.service';
import { UpgradeInfoInterface } from '~/app/shared/models/upgrade.interface';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { NotificationService } from '~/app/shared/services/notification.service';

@Component({
  selector: 'cd-upgrade-start-modal.component',
  templateUrl: './upgrade-start-modal.component.html',
  styleUrls: ['./upgrade-start-modal.component.scss'],
  standalone: false
})
export class UpgradeStartModalComponent extends BaseModal implements OnInit {
  permission: Permission;
  upgradeInfoError$: Observable<any>;
  upgradeInfo$: Observable<UpgradeInfoInterface>;
  upgradeForm: CdFormGroup;
  icons = Icons;

  showImageField = false;

  constructor(
    public actionLabels: ActionLabelsI18n,
    private authStorageService: AuthStorageService,
    private upgradeService: UpgradeService,
    private notificationService: NotificationService,
    // The carbon modal service hands the inputs over through the injector,
    // not as properties of the instance.
    @Optional() @Inject('versions') public versions: string[],
    @Optional() @Inject('healthStatus') public healthStatus: string,
    @Optional() @Inject('selectedVersion') public selectedVersion: string
  ) {
    super();
    this.permission = this.authStorageService.getPermissions().configOpt;
  }

  ngOnInit() {
    this.upgradeForm = new CdFormGroup({
      availableVersions: new FormControl(null, [Validators.required]),
      useImage: new FormControl(false),
      customImageName: new FormControl(null)
    });
    if (this.isClusterUnhealthy()) {
      this.upgradeForm.addControl(
        'acknowledgeHealth',
        new FormControl(false, [Validators.requiredTrue])
      );
    }
    if (this.selectedVersion && this.versions?.includes(this.selectedVersion)) {
      this.upgradeForm.get('availableVersions').setValue(this.selectedVersion);
    }
    if (this.versions === undefined) {
      const availableVersionsControl = this.upgradeForm.get('availableVersions');
      availableVersionsControl.clearValidators();
      const customImageNameControl = this.upgradeForm.get('customImageName');
      customImageNameControl.setValidators(Validators.required);
      customImageNameControl.updateValueAndValidity();
    }
  }

  isClusterUnhealthy(): boolean {
    return !!this.healthStatus && this.healthStatus !== 'HEALTH_OK';
  }

  startUpgrade() {
    const version = this.upgradeForm.getValue('availableVersions');
    const image = this.upgradeForm.getValue('customImageName');
    this.upgradeService.start(version, image).subscribe({
      next: () => {
        this.notificationService.show(
          NotificationType.success,
          $localize`Started upgrading the cluster`
        );
      },
      error: (error) => {
        this.upgradeForm.setErrors({ cdSubmitButton: true });
        this.notificationService.show(
          NotificationType.error,
          $localize`Failed to start the upgrade`,
          error
        );
      },
      complete: () => {
        this.closeModal();
      }
    });
  }

  useImage() {
    this.showImageField = !this.showImageField;
    const availableVersionsControl = this.upgradeForm.get('availableVersions');
    const customImageNameControl = this.upgradeForm.get('customImageName');

    if (this.showImageField) {
      availableVersionsControl.disable();
      availableVersionsControl.clearValidators();

      customImageNameControl.setValidators(Validators.required);
      customImageNameControl.updateValueAndValidity();
    } else {
      availableVersionsControl.enable();
      availableVersionsControl.setValidators(Validators.required);
      availableVersionsControl.updateValueAndValidity();

      customImageNameControl.clearValidators();
    }
  }
}
