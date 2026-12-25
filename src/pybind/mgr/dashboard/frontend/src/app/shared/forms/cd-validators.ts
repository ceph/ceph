import {
  AbstractControl,
  AsyncValidatorFn,
  ValidationErrors,
  ValidatorFn,
  Validators
} from '@angular/forms';

import _ from 'lodash';
import { Observable, of as observableOf, timer as observableTimer } from 'rxjs';
import { map, switchMapTo, take } from 'rxjs/operators';

import { hasMirroringMdsCaps } from '~/app/ceph/cephfs/cephfs-utils';
import { RgwBucketService } from '~/app/shared/api/rgw-bucket.service';
import { CLIENT_PREFIX } from '~/app/shared/models/cephfs.model';
import { CephAuthUser } from '~/app/shared/models/cluster.model';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { FormatterService } from '~/app/shared/services/formatter.service';
import validator from 'validator';

export function isEmptyInputValue(value: any): boolean {
  return value == null || value.length === 0;
}

export type existsServiceFn = (value: any, ...args: any[]) => Observable<boolean>;

export const DUE_TIMER = 500;

export class CdValidators {
  /**
   * Validator that performs email validation. In contrast to the Angular
   * email validator an empty email will not be handled as invalid.
   */
  static email(control: AbstractControl): ValidationErrors | null {
    // Exit immediately if value is empty.
    if (isEmptyInputValue(control.value)) {
      return null;
    }
    return Validators.email(control);
  }

  /**
   * Validator function in order to validate IP addresses.
   * @param {number} version determines the protocol version. It needs to be set to 4 for IPv4 and
   *   to 6 for IPv6 validation. For any other number (it's also the default case) it will return a
   *   function to validate the input string against IPv4 OR IPv6.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static ip(version: number = 0): ValidatorFn {
    // prettier-ignore
    const ipv4Rgx =
      /^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/i;
    const ipv6Rgx = /^(?:[a-f0-9]{1,4}:){7}[a-f0-9]{1,4}$/i;

    if (version === 4) {
      return Validators.pattern(ipv4Rgx);
    } else if (version === 6) {
      return Validators.pattern(ipv6Rgx);
    } else {
      return Validators.pattern(new RegExp(ipv4Rgx.source + '|' + ipv6Rgx.source));
    }
  }

  static ipv4Cidr(): ValidatorFn {
    // prettier-ignore
    const cidrRgx =
      /^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\/(([0-9]|[12][0-9]|3[0-2]))$/;
    return (control: AbstractControl): ValidationErrors | null => {
      if (!control.value) {
        return null;
      }
      return cidrRgx.test(control.value) ? null : { pattern: true };
    };
  }

  static ipv4CidrOrIp(): ValidatorFn {
    // prettier-ignore
    const cidrOrIpRgx =
      /^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)(\/(([0-9]|[12][0-9]|3[0-2])))?$/;
    return (control: AbstractControl): ValidationErrors | null => {
      if (!control.value) {
        return null;
      }
      return cidrOrIpRgx.test(control.value) ? null : { pattern: true };
    };
  }

  /**
   * IPv4 network address. Same format as ipv4Cidr, and host bits must be zero.
   */
  static ipv4Network(): ValidatorFn {
    const cidr = CdValidators.ipv4Cidr();
    return (control: AbstractControl): ValidationErrors | null => {
      const error = cidr(control);
      if (error || !control.value) {
        return error;
      }
      const [addr, prefixText] = String(control.value).split('/');
      const prefix = Number(prefixText);
      const ip = addr.split('.').reduce((sum, octet) => sum * 256 + Number(octet), 0);
      return ip % 2 ** (32 - prefix) === 0 ? null : { hostBitsSet: true };
    };
  }

  /**
   * Validator function in order to validate numbers.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static number(allowsNegative: boolean = true): ValidatorFn {
    if (allowsNegative) {
      return Validators.pattern(/^-?[0-9]+$/i);
    } else {
      return Validators.pattern(/^[0-9]+$/i);
    }
  }

  /**
   * Validator function in order to validate decimal numbers.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static decimalNumber(allowsNegative: boolean = true): ValidatorFn {
    if (allowsNegative) {
      return Validators.pattern(/^-?[0-9]+(.[0-9]+)?$/i);
    } else {
      return Validators.pattern(/^[0-9]+(.[0-9]+)?$/i);
    }
  }

  /**
   * Validator that performs SSL certificate validation.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static sslCert(): ValidatorFn {
    return Validators.pattern(
      /^-----BEGIN CERTIFICATE-----(\n|\r|\f)((.+)?((\n|\r|\f).+)*)(\n|\r|\f)-----END CERTIFICATE-----[\n\r\f]*$/
    );
  }

  /**
   * Validator that performs SSL private key validation.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static sslPrivKey(): ValidatorFn {
    return Validators.pattern(
      /^-----BEGIN RSA PRIVATE KEY-----(\n|\r|\f)((.+)?((\n|\r|\f).+)*)(\n|\r|\f)-----END RSA PRIVATE KEY-----[\n\r\f]*$/
    );
  }

  /**
   * Validator that performs SSL certificate validation of pem format.
   * @returns {ValidatorFn} A validator function that returns an error map containing `pattern`
   *   if the validation check fails, otherwise `null`.
   */
  static pemCert(): ValidatorFn {
    return Validators.pattern(/^-----BEGIN .+-----$\s[\s\S]+^-----END .+-----$/m);
  }

  /**
   * Validator that requires controls to fulfill the specified condition if
   * the specified prerequisites matches. If the prerequisites are fulfilled,
   * then the given function is executed and if it succeeds, the 'required'
   * validation error will be returned, otherwise null.
   * @param {Object} prerequisites An object containing the prerequisites.
   *   To do additional checks rather than checking for equality you can
   *   use the extended prerequisite syntax:
   *     'field_name': { 'op': '<OPERATOR>', arg1: '<OPERATOR_ARGUMENT>' }
   *   The following operators are supported:
   *   * empty
   *   * !empty
   *   * equal
   *   * !equal
   *   * minLength
   *   ### Example
   *   ```typescript
   *   {
   *     'generate_key': true,
   *     'username': 'Max Mustermann'
   *   }
   *   ```
   *   ### Example - Extended prerequisites
   *   ```typescript
   *   {
   *     'generate_key': { 'op': 'equal', 'arg1': true },
   *     'username': { 'op': 'minLength', 'arg1': 5 }
   *   }
   *   ```
   *   Only if all prerequisites are fulfilled, then the validation of the
   *   control will be triggered.
   * @param {Function | undefined} condition The function to be executed when all
   *   prerequisites are fulfilled. If not set, then the {@link isEmptyInputValue}
   *   function will be used by default. The control's value is used as function
   *   argument. The function must return true to set the validation error.
   * @return {ValidatorFn} Returns the validator function.
   */
  static requiredIf(prerequisites: object, condition?: Function | undefined): ValidatorFn {
    let isWatched = false;

    return (control: AbstractControl): ValidationErrors | null => {
      if (!isWatched && control.parent) {
        Object.keys(prerequisites).forEach((key) => {
          control.parent.get(key).valueChanges.subscribe(() => {
            control.updateValueAndValidity({ emitEvent: false });
          });
        });

        isWatched = true;
      }

      // Check if all prerequisites met.
      if (
        !Object.keys(prerequisites).every((key) => {
          if (!control.parent) {
            return false;
          }
          const value = control.parent.get(key).value;
          const prerequisite = prerequisites[key];
          if (_.isObjectLike(prerequisite)) {
            let result = false;
            switch (prerequisite['op']) {
              case 'empty':
                result = _.isEmpty(value);
                break;
              case '!empty':
                result = !_.isEmpty(value);
                break;
              case 'equal':
                result = value === prerequisite['arg1'];
                break;
              case '!equal':
                result = value !== prerequisite['arg1'];
                break;
              case 'minLength':
                if (_.isString(value)) {
                  result = value.length >= prerequisite['arg1'];
                }
                break;
              case 'minValue':
                if (_.isNumber(value)) {
                  result = value >= prerequisite['arg1'];
                }
            }
            return result;
          }
          return value === prerequisite;
        })
      ) {
        return null;
      }
      const success = _.isFunction(condition)
        ? condition.call(condition, control.value)
        : isEmptyInputValue(control.value);
      return success ? { required: true } : null;
    };
  }

  /**
   * Compose multiple validators into a single function that returns the union of
   * the individual error maps for the provided control when the given prerequisites
   * are fulfilled.
   *
   * @param {Object} prerequisites An object containing the prerequisites as
   *   key/value pairs.
   *   ### Example
   *   ```typescript
   *   {
   *     'generate_key': true,
   *     'username': 'Max Mustermann'
   *   }
   *   ```
   * @param {ValidatorFn[]} validators List of validators that should be taken
   *   into action when the prerequisites are met.
   * @return {ValidatorFn} Returns the validator function.
   */
  static composeIf(prerequisites: object, validators: ValidatorFn[]): ValidatorFn {
    let isWatched = false;
    return (control: AbstractControl): ValidationErrors | null => {
      if (!isWatched && control.parent) {
        Object.keys(prerequisites).forEach((key) => {
          control.parent.get(key).valueChanges.subscribe(() => {
            control.updateValueAndValidity({ emitEvent: false });
          });
        });
        isWatched = true;
      }
      // Check if all prerequisites are met.
      if (
        !Object.keys(prerequisites).every((key) => {
          return control.parent && control.parent.get(key).value === prerequisites[key];
        })
      ) {
        return null;
      }
      return Validators.compose(validators)(control);
    };
  }

  /**
   * Custom validation by passing a name for the error and a function as error condition.
   *
   * @param {string} error
   * @param {Function} condition - a truthy return value will trigger the error
   * @returns {ValidatorFn}
   */
  static custom(error: string, condition: Function): ValidatorFn {
    return (control: AbstractControl): { [key: string]: any } => {
      const value = condition.call(this, control.value);
      if (value) {
        return { [error]: value };
      }
      return null;
    };
  }

  /**
   * Validate a single CIDR network (e.g. 192.168.1.0/24).
   * Empty values are allowed so this can be paired with Validators.required.
   */
  static cidrNetwork(): ValidatorFn {
    return CdValidators.custom('cidrNetwork', (value: string | null | undefined) => {
      const trimmed = (value || '').trim();
      return trimmed !== '' && !validator.isIPRange(trimmed);
    });
  }

  /**
   * Validate a list of CIDR networks (e.g. listener_network_masks).
   * Empty lists and empty strings are allowed; every non-empty entry must be a
   * valid IPv4/IPv6 CIDR range such as 192.168.1.0/24.
   */
  static cidrNetworkList(): ValidatorFn {
    return CdValidators.custom('cidrNetworkList', (masks: string[] | null | undefined) => {
      if (!masks?.length) {
        return false;
      }
      return masks.some((mask) => {
        const value = (mask || '').trim();
        return value !== '' && !validator.isIPRange(value);
      });
    });
  }

  /**
   * Fails when an existing CephX user lacks MDS caps for CephFS mirroring.
   * Missing users are valid (they will be created). Empty values are skipped.
   * Revalidates when the filesystem control changes, same as {@link requiredIf}.
   *
   * @param getUsers Function returning the current CephX user list.
   * @param fsControlName Name of the sibling form control with the filesystem name.
   * @return {ValidatorFn} Error map with `invalidMdsCaps` when caps are insufficient.
   */
  static mirroringMdsCaps(
    getUsers: () => CephAuthUser[],
    fsControlName = 'filesystem'
  ): ValidatorFn {
    let isWatched = false;

    return (control: AbstractControl): ValidationErrors | null => {
      if (!isWatched && control.parent) {
        const fsControl = control.parent.get(fsControlName);
        if (fsControl) {
          fsControl.valueChanges.subscribe(() => {
            control.updateValueAndValidity({ emitEvent: false });
          });
        }
        isWatched = true;
      }

      const username = (control.value ?? '').toString().trim();
      const fsName = control.parent?.get(fsControlName)?.value;
      if (isEmptyInputValue(username) || !fsName) {
        return null;
      }

      const entity = `${CLIENT_PREFIX}${username}`;
      const user = (getUsers() || []).find(
        (u) => String(u.entity || u['user_entity'] || '') === entity
      );
      if (!user) {
        return null;
      }
      return hasMirroringMdsCaps(user.caps?.mds, fsName) ? null : { invalidMdsCaps: true };
    };
  }

  /**
   * Validator for DH-HMAC-CHAP keys that must be Base64 encoded.
   * Accepts plain Base64 or DHHC-1:XX:base64: format.
   * Skips validation when value is empty (use with required validator if needed).
   * @returns {ValidatorFn} Returns error map with `invalidBase64` if validation fails.
   */
  static base64(): ValidatorFn {
    const plainBase64Regex = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
    const dhchapFormatRegex = /^DHHC-1:[0-9a-fA-F]{2}:[A-Za-z0-9+/]+:$/;
    return (control: AbstractControl): { [key: string]: boolean } | null => {
      if (isEmptyInputValue(control.value)) {
        return null;
      }
      const value = control.value;
      return plainBase64Regex.test(value) || dhchapFormatRegex.test(value)
        ? null
        : { invalidBase64: true };
    };
  }

  /**
   * Validator that checks whether the control value is a Base64 encoded JSON string.
   * Whitespace characters are ignored. Skips validation when value is empty.
   * @returns {ValidatorFn} Returns error map with `invalidBase64Json` if validation fails.
   */
  static base64Json(): ValidatorFn {
    return (control: AbstractControl): ValidationErrors | null => {
      const value = (control.value || '').replace(/\s/g, '');
      if (isEmptyInputValue(value)) {
        return null;
      }
      if (!/^[A-Za-z0-9+/]+=*$/.test(value)) {
        return { invalidBase64Json: true };
      }
      try {
        JSON.parse(atob(value));
        return null;
      } catch {
        return { invalidBase64Json: true };
      }
    };
  }

  /**
   * Validate form control if condition is true with validators.
   *
   * @param {AbstractControl} formControl
   * @param {Function} condition
   * @param {ValidatorFn[]} conditionalValidators List of validators that should only be tested
   * when the condition is met
   * @param {ValidatorFn[]} permanentValidators List of validators that should always be tested
   * @param {AbstractControl[]} watchControls List of controls that the condition depend on.
   * Every time one of this controls value is updated, the validation will be triggered
   */
  static validateIf(
    formControl: AbstractControl,
    condition: Function,
    conditionalValidators: ValidatorFn[],
    permanentValidators: ValidatorFn[] = [],
    watchControls: AbstractControl[] = []
  ) {
    conditionalValidators = conditionalValidators.concat(permanentValidators);

    formControl.setValidators(
      (
        control: AbstractControl
      ): {
        [key: string]: any;
      } => {
        const value = condition.call(this);
        if (value) {
          return Validators.compose(conditionalValidators)(control);
        }
        if (permanentValidators.length > 0) {
          return Validators.compose(permanentValidators)(control);
        }
        return null;
      }
    );

    watchControls.forEach((control: AbstractControl) => {
      control.valueChanges.subscribe(() => {
        formControl.updateValueAndValidity({ emitEvent: false });
      });
    });
  }

  /**
   * Validator that requires that both specified controls have the same value.
   * Marks the form group invalid and also sets the error on the `path2` control
   * so the field-level UI can display the mismatch message.
   * @param {string} path1 A dot-delimited string that define the path to the control.
   * @param {string} path2 A dot-delimited string that define the path to the control.
   * @return {ValidatorFn} Returns `{ match: true }` when values differ, otherwise `null`.
   *   The `match` error is also mirrored onto the `path2` control for display.
   */
  static match(path1: string, path2: string): ValidatorFn {
    return (control: AbstractControl): { [key: string]: any } | null => {
      const ctrl1 = control.get(path1);
      const ctrl2 = control.get(path2);
      if (!ctrl1 || !ctrl2) {
        return null;
      }
      const clearMatchError = () => {
        if (!ctrl2.hasError('match')) {
          return;
        }
        // Remove the 'match' error. If no more errors exist, then set
        // the error value to 'null', otherwise the field is still marked
        // as invalid.
        const errors = { ...ctrl2.errors };
        _.unset(errors, 'match');
        ctrl2.setErrors(_.isEmpty(_.keys(errors)) ? null : errors);
      };
      if (!ctrl2.value || ctrl1.value === ctrl2.value) {
        clearMatchError();
        return null;
      }
      if (!ctrl2.hasError('match')) {
        ctrl2.setErrors({ ...ctrl2.errors, match: true });
      }
      // Return a group-level error so the form stays invalid even if a later
      // child-only validation pass clears the mirrored field error.
      return { match: true };
    };
  }

  /**
   * Validator factory that requires the two specified controls to have
   * different values. This is the inverse of `match`.
   * Errors will be added directly to the `path2` control instead of the parent group.
   * @param {string} path1 A dot-delimited string that defines the path to the first control.
   * @param {string} path2 A dot-delimited string that defines the path to the second control.
   * @param {Function} [enabled] Optional predicate receiving the group. When it returns
   *   false the check is skipped and a stale `doNotMatch` error is cleared.
   * @param {number} [defaultValue1] default value used when path1 control is empty.
   * @return {ValidatorFn} Returns an Angular ValidatorFn. The function itself evaluates to `null`
   * for the target control group, while setting or clearing the `doNotMatch` error map on `path2`.
   */
  static doNotMatch(
    path1: string,
    path2: string,
    enabled?: (group: AbstractControl) => boolean,
    defaultValue1?: number
  ): ValidatorFn {
    return (control: AbstractControl): { [key: string]: any } | null => {
      const ctrl1 = control.get(path1);
      const ctrl2 = control.get(path2);
      if (!ctrl1 || !ctrl2) {
        return null;
      }

      const clearDoNotMatchError = () => {
        if (ctrl2.hasError('doNotMatch')) {
          // Remove the 'doNotMatch' error. If no more errors exist, then set
          // the error value to 'null', otherwise the field is still marked
          // as invalid.
          const errors = ctrl2.errors;
          _.unset(errors, 'doNotMatch');
          ctrl2.setErrors(_.isEmpty(_.keys(errors)) ? null : errors);
        }
      };
      const value1 = isEmptyInputValue(ctrl1.value) ? defaultValue1 : ctrl1.value;

      if (
        (enabled && !enabled(control)) ||
        isEmptyInputValue(value1) ||
        isEmptyInputValue(ctrl2.value)
      ) {
        clearDoNotMatchError();
        return null;
      }

      if (Number(value1) === Number(ctrl2.value)) {
        ctrl2.setErrors({ ...ctrl2.errors, doNotMatch: true });
      } else {
        clearDoNotMatchError();
      }
      return null;
    };
  }

  /**
   * Asynchronous validator that requires the control's value to be unique.
   * The validation is only executed after the specified delay. Every
   * keystroke during this delay will restart the timer.
   * @param serviceFn {existsServiceFn} The service function that is
   *   called to check whether the given value exists. It must return
   *   boolean 'true' if the given value exists, otherwise 'false'.
   * @param serviceFnThis {any} The object to be used as the 'this' object
   *   when calling the serviceFn function. Defaults to null.
   * @param usernameFn {Function} Specifically used in rgw user form to
   *   validate the tenant$username format
   * @param uidField {boolean} Specifically used in rgw user form to
   *   validate the tenant$username format
   * @param extraArgs {...any} Any extra arguments that need to be passed
   *   to the serviceFn function.
   * @return {AsyncValidatorFn} Returns an asynchronous validator function
   *   that returns an error map with the `notUnique` property if the
   *   validation check succeeds, otherwise `null`.
   */
  static unique(
    serviceFn: existsServiceFn,
    serviceFnThis: any = null,
    usernameFn?: Function,
    uidField = false,
    ...extraArgs: any[]
  ): AsyncValidatorFn {
    let uName: string;
    return (control: AbstractControl): Observable<ValidationErrors | null> => {
      // Exit immediately if user has not interacted with the control yet
      // or the control value is empty.
      if (control.pristine || isEmptyInputValue(control.value)) {
        return observableOf(null);
      }
      uName = control.value;
      if (_.isFunction(usernameFn) && usernameFn() !== null && usernameFn() !== '') {
        if (uidField) {
          uName = `${control.value}$${usernameFn()}`;
        } else {
          uName = `${usernameFn()}$${control.value}`;
        }
      }

      return observableTimer(DUE_TIMER).pipe(
        switchMapTo(serviceFn.call(serviceFnThis, uName, ...extraArgs)),
        map((resp: boolean) => {
          if (!resp) {
            return null;
          } else {
            return { notUnique: true };
          }
        }),
        take(1)
      );
    };
  }

  /**
   * Validator function for UUIDs.
   * @param required - Defines if it is mandatory to fill in the UUID
   * @return Validator function that returns an error object containing `invalidUuid` if the
   * validation failed, `null` otherwise.
   */
  static uuid(required = false): ValidatorFn {
    const uuidRe = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
    return (control: AbstractControl): { [key: string]: any } | null => {
      if (control.pristine && control.untouched) {
        return null;
      } else if (!required && !control.value) {
        return null;
      } else if (uuidRe.test(control.value)) {
        return null;
      }
      return { invalidUuid: 'This is not a valid UUID' };
    };
  }

  /**
   * A simple minimum validator vor cd-binary inputs.
   *
   * To use the validation message pass I18n into the function as it cannot
   * be called in a static one.
   */
  static binaryMin(bytes: number): ValidatorFn {
    return (control: AbstractControl): { [key: string]: () => string } | null => {
      const formatterService = new FormatterService();
      const currentBytes = new FormatterService().toBytes(control.value);
      if (bytes <= currentBytes) {
        return null;
      }
      const value = new DimlessBinaryPipe(formatterService).transform(bytes);
      return {
        binaryMin: () => $localize`Size has to be at least ${value} or more`
      };
    };
  }

  /**
   * A simple maximum validator vor cd-binary inputs.
   *
   * To use the validation message pass I18n into the function as it cannot
   * be called in a static one.
   */
  static binaryMax(bytes: number): ValidatorFn {
    return (control: AbstractControl): { [key: string]: () => string } | null => {
      const formatterService = new FormatterService();
      const currentBytes = formatterService.toBytes(control.value);
      if (bytes >= currentBytes) {
        return null;
      }
      const value = new DimlessBinaryPipe(formatterService).transform(bytes);
      return {
        binaryMax: () => $localize`Size has to be at most ${value} or less`
      };
    };
  }

  /**
   * Validator function to ensure the entered value is a multiple of a typical block size (512 or 4096).
   * It checks the numeric value directly against the modulo 512 calculation.
   */
  static blockSizeMultiple(): ValidatorFn {
    return (control: AbstractControl): { [key: string]: boolean } | null => {
      const value = control.value;
      if (value !== null && value !== undefined && value !== '') {
        if (Number(value) % 512 !== 0) {
          return { blockSizeMultiple: true };
        }
      }
      return null;
    };
  }

  /**
   * Asynchronous validator that checks if the password meets the password
   * policy.
   * @param userServiceThis The object to be used as the 'this' object
   *   when calling the 'validatePassword' method of the 'UserService'.
   * @param usernameFn Function to get the username that should be
   *   taken into account.
   * @param callback Callback function that is called after the validation
   *   has been done.
   * @return {AsyncValidatorFn} Returns an asynchronous validator function
   *   that returns an error map with the `passwordPolicy` property if the
   *   validation check fails, otherwise `null`.
   */
  static passwordPolicy(
    userServiceThis: any,
    usernameFn?: Function,
    callback?: (valid: boolean, credits?: number, valuation?: string) => void
  ): AsyncValidatorFn {
    return (control: AbstractControl): Observable<ValidationErrors | null> => {
      if (control.pristine || control.value === '') {
        if (_.isFunction(callback)) {
          callback(true, 0);
        }
        return observableOf(null);
      }
      let username;
      if (_.isFunction(usernameFn)) {
        username = usernameFn();
      }
      return observableTimer(DUE_TIMER).pipe(
        switchMapTo(_.invoke(userServiceThis, 'validatePassword', control.value, username)),
        map((resp: { valid: boolean; credits: number; valuation: string }) => {
          if (_.isFunction(callback)) {
            callback(resp.valid, resp.credits, resp.valuation);
          }
          if (resp.valid) {
            return null;
          } else {
            return { passwordPolicy: true };
          }
        }),
        take(1)
      );
    };
  }

  /**
   * Validate the bucket name. In general, bucket names should follow domain
   * name constraints:
   * - Bucket names must be unique.
   * - Bucket names cannot be formatted as IP address.
   * - Bucket names can be between 3 and 63 characters long.
   * - Bucket names must not contain uppercase characters or underscores.
   * - Bucket names must start with a lowercase letter or number.
   * - Bucket names must be a series of one or more labels. Adjacent
   *   labels are separated by a single period (.). Bucket names can
   *   contain lowercase letters, numbers, and hyphens. Each label must
   *   start and end with a lowercase letter or a number.
   */
  static bucketName(): AsyncValidatorFn {
    return (control: AbstractControl): Observable<ValidationErrors | null> => {
      if (control.pristine || !control.value) {
        return observableOf({ required: true });
      }
      const constraints = [];
      let errorName: string;
      // - Bucket names cannot be formatted as IP address.
      constraints.push(() => {
        const ipv4Rgx =
          /^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/i;
        const ipv6Rgx = /^(?:[a-f0-9]{1,4}:){7}[a-f0-9]{1,4}$/i;
        const name = control.value;
        let notIP = true;
        if (ipv4Rgx.test(name) || ipv6Rgx.test(name)) {
          errorName = 'ipAddress';
          notIP = false;
        }
        return notIP;
      });
      // - Bucket names can be between 3 and 63 characters long.
      constraints.push((name: string) => {
        if (!_.inRange(name.length, 3, 64)) {
          errorName = 'shouldBeInRange';
          return false;
        }
        // Bucket names can only contain lowercase letters, numbers, periods and hyphens.
        if (!/^[0-9a-z.-]+$/.test(control.value)) {
          errorName = 'bucketNameInvalid';
          return false;
        }
        return true;
      });
      // - Bucket names must not contain uppercase characters or underscores.
      // - Bucket names must start with a lowercase letter or number.
      // - Bucket names must be a series of one or more labels. Adjacent
      //   labels are separated by a single period (.). Bucket names can
      //   contain lowercase letters, numbers, and hyphens. Each label must
      //   start and end with a lowercase letter or a number.
      constraints.push((name: string) => {
        const labels = _.split(name, '.');
        return _.every(labels, (label) => {
          // Bucket names must not contain uppercase characters or underscores.
          if (label !== _.toLower(label) || label.includes('_')) {
            errorName = 'containsUpperCase';
            return false;
          }
          // Bucket labels can contain lowercase letters, numbers, and hyphens.
          if (!/^[0-9a-z-]+$/.test(label)) {
            errorName = 'onlyLowerCaseAndNumbers';
            return false;
          }
          // Each label must start and end with a lowercase letter or a number.
          return _.every([0, label.length - 1], (index) => {
            errorName = 'lowerCaseOrNumber';
            return /[a-z]/.test(label[index]) || _.isInteger(_.parseInt(label[index]));
          });
        });
      });
      if (!_.every(constraints, (func: Function) => func(control.value))) {
        return observableOf(
          (() => {
            switch (errorName) {
              case 'onlyLowerCaseAndNumbers':
                return { onlyLowerCaseAndNumbers: true };
              case 'shouldBeInRange':
                return { shouldBeInRange: true };
              case 'ipAddress':
                return { ipAddress: true };
              case 'containsUpperCase':
                return { containsUpperCase: true };
              case 'lowerCaseOrNumber':
                return { lowerCaseOrNumber: true };
              default:
                return { bucketNameInvalid: true };
            }
          })()
        );
      }

      return observableOf(null);
    };
  }

  static bucketExistence(
    requiredExistenceResult: boolean,
    rgwBucketService: RgwBucketService
  ): AsyncValidatorFn {
    return (control: AbstractControl): Observable<ValidationErrors | null> => {
      if (control.pristine || !control.value) {
        return observableOf({ required: true });
      }
      return observableTimer(DUE_TIMER).pipe(
        switchMapTo(rgwBucketService.exists(control.value)),
        map((existenceResult: boolean) =>
          existenceResult === requiredExistenceResult ? null : { bucketNameNotAllowed: true }
        )
      );
    };
  }

  static json(): ValidatorFn {
    return (control: AbstractControl): Record<string, any> | null => {
      if (!control.value) return null;
      try {
        JSON.parse(control.value);
        return null;
      } catch {
        return { invalidJson: true };
      }
    };
  }

  static xml(): ValidatorFn {
    return (control: AbstractControl): Record<string, boolean> | null => {
      if (!control.value) return null;
      const parser = new DOMParser();
      const xml = parser.parseFromString(control.value, 'application/xml');
      const errorNode = xml.querySelector('parsererror');
      if (errorNode) {
        return { invalidXml: true };
      }
      return null;
    };
  }

  static jsonOrXml(): ValidatorFn {
    return (control: AbstractControl): Record<string, boolean> | null => {
      if (!control.value) return null;

      if (control.value.trim().startsWith('<')) {
        const parser = new DOMParser();
        const xml = parser.parseFromString(control.value, 'application/xml');
        const errorNode = xml.querySelector('parsererror');
        if (errorNode) {
          return { invalidXml: true };
        }
        return null;
      } else {
        try {
          JSON.parse(control.value);
          return null;
        } catch {
          return { invalidJson: true };
        }
      }
    };
  }

  static oauthAddressTest(): ValidatorFn {
    // Pattern matches: IPv4 addresses or hostnames (with or without dots, like 'localhost')
    const OAUTH2_HTTPS_ADDRESS_PATTERN =
      /^((\d{1,3}\.){3}\d{1,3}|([a-zA-Z0-9-_]+\.)*[a-zA-Z0-9-_]+)$/;
    return (control: AbstractControl): Record<string, boolean> | null => {
      if (!control.value) {
        return null;
      }

      if (!control.value.includes(':')) {
        return { invalidAddress: true };
      }
      const [address, port] = control.value.split(':');
      const addressTest = OAUTH2_HTTPS_ADDRESS_PATTERN.test(address);
      const portTest = Number(port) >= 0 && Number(port) <= 65535;
      return addressTest && portTest ? null : { invalidAddress: true };
    };
  }

  /**
   * Validator function to validate endpoints, allowing FQDN, IPv4, and IPv6 addresses with ports.
   * Accepts multiple endpoints separated by commas.
   */

  static url(control: AbstractControl): ValidationErrors | null {
    return CdValidators.urlInternal(control, true);
  }

  static urlWithProtocolOption(require_protocol: boolean) {
    return (control: AbstractControl): ValidationErrors | null =>
      CdValidators.urlInternal(control, require_protocol);
  }

  private static urlInternal(
    control: AbstractControl,
    require_protocol: boolean
  ): ValidationErrors | null {
    const value = control.value;

    if (_.isEmpty(value)) {
      return null;
    }

    const urls = value.includes(',')
      ? value.split(',').map((v: string) => v.trim())
      : [value.trim()];

    const invalidUrls = urls.filter(
      (url: string) =>
        !validator.isURL(url, {
          require_protocol: require_protocol,
          allow_underscores: true,
          require_tld: false
        }) && !validator.isIP(url)
    );

    return invalidUrls.length > 0 ? { invalidURL: true } : null;
  }
}
