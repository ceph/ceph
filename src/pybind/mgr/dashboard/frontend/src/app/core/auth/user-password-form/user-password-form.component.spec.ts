import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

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
