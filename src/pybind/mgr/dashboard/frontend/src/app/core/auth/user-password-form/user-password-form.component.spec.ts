import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { ComponentFixture, fakeAsync, TestBed, tick } from '@angular/core/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

import { throwError } from 'rxjs';

import { ComponentsModule } from '~/app/shared/components/components.module';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed, FormHelper } from '~/testing/unit-test-helper';
import { UserPasswordFormComponent } from './user-password-form.component';

describe('UserPasswordFormComponent', () => {
  let component: UserPasswordFormComponent;
  let fixture: ComponentFixture<UserPasswordFormComponent>;
  let form: CdFormGroup;
  let formHelper: FormHelper;
  let httpTesting: HttpTestingController;
  let router: Router;
  let authStorageService: AuthStorageService;

  configureTestBed({
    imports: [
      HttpClientTestingModule,
      RouterTestingModule,
      ReactiveFormsModule,
      ComponentsModule,
      SharedModule
    ],
    declarations: [UserPasswordFormComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(UserPasswordFormComponent);
    component = fixture.componentInstance;
    form = component.userForm;
    httpTesting = TestBed.inject(HttpTestingController);
    router = TestBed.inject(Router);
    authStorageService = TestBed.inject(AuthStorageService);
    spyOn(router, 'navigate');
    fixture.detectChanges();
    formHelper = new FormHelper(form);
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should validate old password required', () => {
    formHelper.expectErrorChange('oldpassword', '', 'required');
    formHelper.expectValidChange('oldpassword', 'foo');
  });

  it('should validate old and new password must be different', () => {
    formHelper.setMultipleValues({
      oldpassword: 'aaa',
      newpassword: 'aaa'
    });
    formHelper.expectError('oldpassword', 'notmatch');
    formHelper.expectError('newpassword', 'notmatch');

    formHelper.setValue('newpassword', 'bbb');
    formHelper.expectValid('oldpassword');
    formHelper.expectValid('newpassword');
  });

  it('should validate password match', () => {
    formHelper.setValue('newpassword', 'aaa');
    formHelper.expectErrorChange('confirmnewpassword', 'bbb', 'match');
    expect(form.hasError('match')).toBe(true);
    formHelper.expectValidChange('confirmnewpassword', 'aaa');
    expect(form.hasError('match')).toBe(false);
  });

  it('should not submit when passwords do not match on repeated submit', () => {
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    // markAsDirty so the pristine guard does not short-circuit this test.
    formHelper.setMultipleValues(
      {
        oldpassword: 'foo',
        newpassword: 'bar',
        confirmnewpassword: 'baz'
      },
      true
    );

    // Assert match errors before submit; onSubmit replaces group errors with cdSubmitButton.
    expect(form.hasError('match')).toBe(true);
    formHelper.expectError('confirmnewpassword', 'match');

    component.onSubmit();
    component.onSubmit();

    httpTesting.expectNone('api/user/xyz/change_password');
    expect(form.invalid).toBe(true);
    formHelper.expectError('confirmnewpassword', 'match');
  });

  it('should keep the reuse error when the password policy reports the password as valid', fakeAsync(() => {
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    formHelper.setValue('oldpassword', 'current-password', true);
    formHelper.setValue('newpassword', 'next-password', true);
    tick(500);
    const policyRequest = httpTesting.expectOne('api/user/validate_password');
    expect(policyRequest.request.body).toEqual({
      password: 'next-password',
      username: 'xyz',
      old_password: 'current-password'
    });
    policyRequest.flush({ valid: true, credits: 20, valuation: 'Strong' });

    formHelper.setValue('newpassword', 'current-password', true);
    tick(500);
    const reusedRequests = httpTesting.match('api/user/validate_password');
    reusedRequests.forEach((request) => {
      if (!request.cancelled) {
        request.flush({ valid: true, credits: 20, valuation: 'Strong' });
      }
    });

    expect(component.passwordReused).toBe(true);
    expect(form.get('newpassword').hasError('notmatch')).toBe(true);
    expect(form.get('newpassword').valid).toBe(false);
    expect(form.get('oldpassword').hasError('notmatch')).toBe(true);
  }));

  it('should keep the reuse error when a policy response arrives after the password is reused', fakeAsync(() => {
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    formHelper.setValue('oldpassword', 'current-password', true);
    formHelper.setValue('newpassword', 'next-password', true);
    tick(500);
    const policyRequest = httpTesting.expectOne('api/user/validate_password');

    formHelper.setValue('oldpassword', 'next-password', true);
    if (!policyRequest.cancelled) {
      policyRequest.flush({ valid: true, credits: 20, valuation: 'Strong' });
    }

    expect(form.get('newpassword').hasError('notmatch')).toBe(true);
    expect(form.get('newpassword').valid).toBe(false);
  }));

  it('should not submit when the new password matches the current password', () => {
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    formHelper.setMultipleValues({
      oldpassword: 'aaa',
      newpassword: 'aaa'
    });
    formHelper.setValue('confirmnewpassword', 'aaa', true);
    component.onSubmit();
    httpTesting.expectNone('api/user/xyz/change_password');
    expect(component.formError).toBe(component.passwordReuseMessage);
    expect(form.get('newpassword').invalid).toBe(true);
  });

  it('should show an error when changing the password fails', () => {
    const preventDefault = jasmine.createSpy('preventDefault');
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    spyOn(component.userService, 'changePassword').and.returnValue(
      throwError({
        preventDefault,
        error: { detail: 'Password must not be the same as the previous one.' }
      })
    );
    formHelper.setMultipleValues({
      oldpassword: 'foo',
      newpassword: 'bar'
    });
    formHelper.setValue('confirmnewpassword', 'bar', true);
    component.onSubmit();
    expect(preventDefault).toHaveBeenCalled();
    expect(component.formError).toBe('Password must not be the same as the previous one.');
    httpTesting.expectNone('api/user/xyz/change_password');
  });

  it('should submit', () => {
    spyOn(component, 'onPasswordChange').and.callThrough();
    spyOn(authStorageService, 'getUsername').and.returnValue('xyz');
    formHelper.setMultipleValues({
      oldpassword: 'foo',
      newpassword: 'bar'
    });
    formHelper.setValue('confirmnewpassword', 'bar', true);
    component.onSubmit();
    const request = httpTesting.expectOne('api/user/xyz/change_password');
    expect(request.request.method).toBe('POST');
    expect(request.request.body).toEqual({
      old_password: 'foo',
      new_password: 'bar'
    });
    request.flush({});
    expect(component.onPasswordChange).toHaveBeenCalled();
    expect(router.navigate).toHaveBeenCalledWith(['/login']);
  });
});
