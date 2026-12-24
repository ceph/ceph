import { Component, ChangeDetectionStrategy } from '@angular/core';
import { Validators } from '@angular/forms';
import { Router } from '@angular/router';

import _ from 'lodash';

import { UserService } from '~/app/shared/api/user.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { Icons } from '~/app/shared/enum/icons.enum';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdFormBuilder } from '~/app/shared/forms/cd-form-builder';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { PasswordPolicyService } from '~/app/shared/services/password-policy.service';

@Component({
  selector: 'cd-user-password-form',
  templateUrl: './user-password-form.component.html',
  styleUrls: ['./user-password-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class UserPasswordFormComponent {
  userForm: CdFormGroup;
  action: string;
  resource: string;
  passwordPolicyHelpText = '';
  passwordStrengthLevelClass: string;
  passwordValuation: string;
  icons = Icons;
  INVALID_TEXTS = {
    required: 'This field is required',
    notmatch: 'The old and new passwords must be different',
    match: "Password confirmation doesn't match the new password.",
    passwordPolicy: ''
  };

  constructor(
    public actionLabels: ActionLabelsI18n,
    public notificationService: NotificationService,
    public userService: UserService,
    public authStorageService: AuthStorageService,
    public formBuilder: CdFormBuilder,
    public router: Router,
    public passwordPolicyService: PasswordPolicyService
  ) {
    this.action = this.actionLabels.CHANGE;
    this.resource = $localize`password`;
    this.createForm();
  }

  createForm() {
    this.passwordPolicyService.getHelpText().subscribe((helpText: string) => {
      this.passwordPolicyHelpText = helpText;
    });
    this.userForm = this.formBuilder.group(
      {
        oldpassword: [
          null,
          [
            Validators.required,
            CdValidators.custom('notmatch', () => {
              return (
                this.userForm &&
                this.userForm.getValue('newpassword') === this.userForm.getValue('oldpassword')
              );
            })
          ]
        ],
        newpassword: [
          null,
          [
            Validators.required,
            CdValidators.custom('notmatch', () => {
              return (
                this.userForm &&
                this.userForm.getValue('oldpassword') === this.userForm.getValue('newpassword')
              );
            })
          ],
          [
            CdValidators.passwordPolicy(
              this.userService,
              () => this.authStorageService.getUsername(),
              (_valid: boolean, credits, valuation: string) => {
                /* `passwordStrengthLevelClass` and `passwordValuation` is used in LoginPasswordFormComponent
                 * These values are not needed in this component after carbonization.
                 * @TODO: Need to remove once the LoginPasswordFormComponent is carbonized.
                 */
                this.passwordStrengthLevelClass =
                  this.passwordPolicyService.mapCreditsToCssClass(credits);
                this.passwordValuation = _.defaultTo(valuation, '');

                this.INVALID_TEXTS['passwordPolicy'] = _.defaultTo(valuation, '');
              }
            )
          ]
        ],
        confirmnewpassword: [
          null,
          [
            Validators.required,
            // CdValidators.custom() errors when the callback is truthy, so use !==.
            CdValidators.custom('match', () => {
              const confirmPassword = this.userForm?.getValue('confirmnewpassword');
              return !!confirmPassword && this.userForm.getValue('newpassword') !== confirmPassword;
            })
          ]
        ]
      },
      {
        validators: [CdValidators.match('newpassword', 'confirmnewpassword')]
      }
    );

    this.userForm.get('oldpassword').valueChanges.subscribe(() => {
      this.userForm.get('newpassword').updateValueAndValidity({ emitEvent: false });
    });
    this.userForm.get('newpassword').valueChanges.subscribe(() => {
      this.userForm.get('oldpassword').updateValueAndValidity({ emitEvent: false });
    });
  }

  onSubmit() {
    if (this.userForm.pristine) {
      return;
    }

    if (this.userForm.invalid) {
      this.userForm.setErrors({ cdSubmitButton: true });
      return;
    }

    const username = this.authStorageService.getUsername();
    const oldPassword = this.userForm.getValue('oldpassword');
    const newPassword = this.userForm.getValue('newpassword');
    this.userService.changePassword(username, oldPassword, newPassword).subscribe(
      () => this.onPasswordChange(),
      () => {
        this.userForm.setErrors({ cdSubmitButton: true });
      }
    );
  }

  /**
   * The function that is called after the password has been changed.
   * Override this in derived classes to change the behaviour.
   */
  onPasswordChange() {
    this.notificationService.show(NotificationType.success, $localize`Updated user password"`);
    this.router.navigate(['/login']);
  }
}
