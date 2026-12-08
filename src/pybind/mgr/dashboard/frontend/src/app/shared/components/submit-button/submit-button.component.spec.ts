import { ComponentFixture, TestBed } from '@angular/core/testing';
import { FormControl, FormGroup, Validators } from '@angular/forms';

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

    component.form = new FormGroup({}, {});

    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should show field errors and not submit when required fields are empty', () => {
    const form = new FormGroup({
      topic: new FormControl(null, Validators.required),
      event: new FormControl([], Validators.required)
    });
    component.form = form;
    jest.spyOn(component, 'focusButton').mockImplementation(() => undefined);
    jest.spyOn(component, 'focusInvalid').mockImplementation(() => undefined);
    const emitSpy = jest.spyOn(component.submitAction, 'emit');

    component.submit(new Event('click'));

    expect(form.get('topic')?.dirty).toBe(true);
    expect(form.get('topic')?.touched).toBe(true);
    expect(form.get('event')?.dirty).toBe(true);
    expect(form.get('event')?.touched).toBe(true);
    expect(emitSpy).not.toHaveBeenCalled();
    expect(component.loading).toBe(false);
  });
});
