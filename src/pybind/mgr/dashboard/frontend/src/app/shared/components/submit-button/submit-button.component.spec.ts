import { ComponentFixture, TestBed, fakeAsync, tick } from '@angular/core/testing';
import { FormControl, FormGroup, Validators } from '@angular/forms';
import { of } from 'rxjs';
import { delay } from 'rxjs/operators';

import { configureTestBed } from '~/testing/unit-test-helper';
import { SubmitButtonComponent } from './submit-button.component';

describe('SubmitButtonComponent', () => {
  let component: SubmitButtonComponent;
  let fixture: ComponentFixture<SubmitButtonComponent>;

  configureTestBed({
    declarations: [SubmitButtonComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(SubmitButtonComponent);
    component = fixture.componentInstance;

    component.form = new FormGroup({});
    spyOn(component, 'focusButton');
    spyOn(component, 'focusInvalid');

    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should emit submitAction when the form is valid', () => {
    const emitSpy = spyOn(component.submitAction, 'emit');

    component.submit({});

    expect(component.focusInvalid).not.toHaveBeenCalled();
    expect(component.loading).toBe(true);
    expect(emitSpy).toHaveBeenCalled();
  });

  it('should emit submitAction when no form is bound', () => {
    component.form = undefined;
    const emitSpy = spyOn(component.submitAction, 'emit');

    component.submit({});

    expect(component.focusInvalid).not.toHaveBeenCalled();
    expect(component.loading).toBe(true);
    expect(emitSpy).toHaveBeenCalled();
  });

  it('should not emit submitAction when the form is invalid', () => {
    component.form = new FormGroup({
      name: new FormControl('', Validators.required)
    });
    const emitSpy = spyOn(component.submitAction, 'emit');

    component.submit({});

    expect(component.focusInvalid).toHaveBeenCalled();
    expect(component.loading).toBe(false);
    expect(emitSpy).not.toHaveBeenCalled();
  });

  it('should wait for pending async validators before emitting submitAction', fakeAsync(() => {
    component.form = new FormGroup({
      name: new FormControl('ok', {
        asyncValidators: [() => of(null).pipe(delay(100))]
      })
    });
    component.form.get('name').markAsDirty();
    component.form.get('name').updateValueAndValidity();
    expect(component.form.pending).toBe(true);

    const emitSpy = spyOn(component.submitAction, 'emit');
    component.submit({});

    expect(emitSpy).not.toHaveBeenCalled();
    expect(component.focusInvalid).not.toHaveBeenCalled();
    expect(component.loading).toBe(false);

    tick(100);

    expect(component.form.valid).toBe(true);
    expect(component.focusInvalid).not.toHaveBeenCalled();
    expect(component.loading).toBe(true);
    expect(emitSpy).toHaveBeenCalled();
  }));

  it('should not emit submitAction when sync errors remain after pending settles', fakeAsync(() => {
    // Mirrors double-click bug: PENDING sibling masks child INVALID, so
    // form.invalid is false until async validators complete.
    component.form = new FormGroup({
      username: new FormControl('user', {
        asyncValidators: [() => of(null).pipe(delay(100))]
      }),
      password: new FormControl('', Validators.required)
    });
    component.form.get('username').markAsDirty();
    component.form.get('username').updateValueAndValidity();
    expect(component.form.pending).toBe(true);
    expect(component.form.invalid).toBe(false);

    const emitSpy = spyOn(component.submitAction, 'emit');
    component.submit({});
    component.submit({});

    expect(emitSpy).not.toHaveBeenCalled();

    tick(100);

    expect(component.form.invalid).toBe(true);
    expect(component.focusInvalid).toHaveBeenCalled();
    expect(component.loading).toBe(false);
    expect(emitSpy).not.toHaveBeenCalled();
  }));
});
