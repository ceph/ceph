import { Component } from '@angular/core';
import { AbstractControl, Validators } from '@angular/forms';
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
  standalone: false
})
export class UserPasswordFormComponent {
  userForm: CdFormGroup;
  action: string;
  resource: string;
  passwordPolicyHelpText = '';
  formError = '';
  readonly passwordReuseMessage = $localize`The new password must be different from the current password.`;
  icons = Icons;
  INVALID_TEXTS = {
    required: $localize`This field is required`,
    notmatch: '',
    match: $localize`Password confirmation doesn't match the new password.`,
    passwordPolicy: ''
  };
  private passwordReuseCheckInProgress = false;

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
    this.INVALID_TEXTS.notmatch = this.passwordReuseMessage;
    this.createForm();
  }

  get passwordReused(): boolean {
    if (!this.userForm) {
      return false;
    }
    const oldPassword = this.userForm.getValue('oldpassword');
    const newPassword = this.userForm.getValue('newpassword');
    return !!oldPassword && !!newPassword && oldPassword === newPassword;
  }

  createForm() {
    this.passwordPolicyService.getHelpText().subscribe((helpText: string) => {
      this.passwordPolicyHelpText = helpText;
    });
    this.userForm = this.formBuilder.group(
      {
        oldpassword: [
          null,
          [Validators.required, CdValidators.custom('notmatch', () => this.passwordReused)]
        ],
        newpassword: [
          null,
          [Validators.required, CdValidators.custom('notmatch', () => this.passwordReused)],
          [
            CdValidators.passwordPolicy(
              this.userService,
              () => this.authStorageService.getUsername(),
              (_valid: boolean, _credits: number, valuation: string) => {
                if (this.passwordReused) {
                  return;
                }
                this.INVALID_TEXTS['passwordPolicy'] = _.defaultTo(valuation, '');
              },
              () => this.userForm?.getValue('oldpassword')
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

    this.userForm.valueChanges.subscribe(() => {
      this.formError = '';
    });
    this.userForm.get('oldpassword').valueChanges.subscribe(() => {
      this.userForm.get('newpassword').updateValueAndValidity({ emitEvent: false });
      this.enforceDifferentPassword();
    });
    this.userForm.get('newpassword').valueChanges.subscribe(() => {
      this.userForm.get('oldpassword').updateValueAndValidity({ emitEvent: false });
      this.enforceDifferentPassword();
    });
    this.userForm.get('newpassword').statusChanges.subscribe(() => {
      this.enforceDifferentPassword();
    });
  }

  onSubmit() {
    this.formError = '';
    if (this.passwordReused) {
      this.enforceDifferentPassword();
      // Set the form error after cdSubmitButton. That handler revalidates the
      // form and would clear a message assigned before it runs.
      this.userForm.setErrors({ cdSubmitButton: true });
      this.formError = this.passwordReuseMessage;
      return;
    }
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
      (error) => {
        this.userForm.setErrors({ cdSubmitButton: true });
        if (_.isFunction(error?.preventDefault)) {
          error.preventDefault();
        }
        this.formError = this.passwordChangeError(error);
      }
    );
  }

  /**
   * The function that is called after the password has been changed.
   * Override this in derived classes to change the behaviour.
   */
  onPasswordChange() {
    this.notificationService.show(NotificationType.success, $localize`Updated user password`);
    this.router.navigate(['/login']);
  }

  private enforceDifferentPassword() {
    if (this.passwordReuseCheckInProgress || !this.passwordReused) {
      return;
    }
    this.passwordReuseCheckInProgress = true;
    this.applyPasswordReuseError(this.userForm.get('oldpassword'));
    this.applyPasswordReuseError(this.userForm.get('newpassword'));
    this.passwordReuseCheckInProgress = false;
  }

  private applyPasswordReuseError(control: AbstractControl) {
    if (!control.hasError('notmatch')) {
      control.setErrors({ ...(control.errors || {}), notmatch: true });
    }
    // Touched is required for the invalid icon. Dirty is already set by typing;
    // marking dirty here would also clear pristine and start a policy request.
    if (!control.touched) {
      control.markAsTouched();
    }
  }

  private passwordChangeError(error: { error?: { detail?: unknown } }): string {
    const detail = error?.error?.detail;
    if (_.isString(detail) && detail.length > 0) {
      return detail;
    }
    return $localize`Failed to change the password.`;
  }
}
