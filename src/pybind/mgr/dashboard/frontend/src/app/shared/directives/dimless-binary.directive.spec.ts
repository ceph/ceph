import { Component } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { FormControl, FormsModule, ReactiveFormsModule } from '@angular/forms';
import { By } from '@angular/platform-browser';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CdFormGroup } from '../forms/cd-form-group';
import { DimlessBinaryPipe } from '../pipes/dimless-binary.pipe';
import { FormatterService } from '../services/formatter.service';
import { DimlessBinaryDirective } from './dimless-binary.directive';

export class MockElementRef {
  nativeElement: {};
}

@Component({
  template: `
    <form [formGroup]="form">
      <input
        type="text"
        formControlName="size"
        cdDimlessBinary
        [minBytes]="minBytes"
        [maxBytes]="maxBytes"
        [roundPower]="roundPower"
        [defaultUnit]="defaultUnit"
      />
    </form>
  `,
  standalone: false
})
export class DimlessBinaryComponent {
  form = new CdFormGroup({
    size: new FormControl()
  });
  minBytes: number;
  maxBytes: number;
  roundPower: number;
  defaultUnit: string;
}

describe('DimlessBinaryDirective', () => {
  let fixture: ComponentFixture<DimlessBinaryComponent>;
  let component: DimlessBinaryComponent;
  let inputElement: HTMLInputElement;

  configureTestBed({
    imports: [FormsModule, ReactiveFormsModule],
    declarations: [DimlessBinaryDirective, DimlessBinaryComponent],
    providers: [DimlessBinaryPipe, FormatterService]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(DimlessBinaryComponent);
    component = fixture.componentInstance;
    inputElement = fixture.debugElement.query(By.css('input')).nativeElement;
  });

  const enter = (value: string) => {
    fixture.detectChanges();
    inputElement.value = value;
    inputElement.dispatchEvent(new Event('blur'));
  };

  const expectValue = (value: string) => {
    expect(inputElement.value).toBe(value);
    expect(component.form.getValue('size')).toBe(value);
  };

  it('should create an instance', () => {
    const directive = new DimlessBinaryDirective(new MockElementRef(), null, null, null);
    expect(directive).toBeTruthy();
  });

  it('should use MiB for a value without a unit', () => {
    enter('7');
    expectValue('7 MiB');
  });

  it('should use the given default unit for a value without a unit', () => {
    component.defaultUnit = 'k';
    enter('7');
    expectValue('7 KiB');
  });

  it('should keep an explicit unit', () => {
    enter('2 GiB');
    expectValue('2 GiB');
    enter('1.5t');
    expectValue('1.5 TiB');
  });

  it('should accept its own output again', () => {
    enter('3.5 GiB');
    enter(inputElement.value);
    expectValue('3.5 GiB');
  });

  it('should raise a value below minBytes to minBytes', () => {
    component.minBytes = 4096;
    enter('1k');
    expectValue('4 KiB');
  });

  it('should lower a value above maxBytes to maxBytes', () => {
    component.maxBytes = 3 * 1024 * 1024;
    enter('4m');
    expectValue('3 MiB');
  });

  it('should round to the nearest power of roundPower', () => {
    component.roundPower = 2;
    enter('7k');
    expectValue('8 KiB');
    enter('5k');
    expectValue('4 KiB');
  });

  it('should not apply minBytes to zero', () => {
    component.minBytes = 4096;
    enter('0');
    expectValue('0 B');
  });

  it('should clear the model for an unparsable value', () => {
    const emitted: string[] = [];
    fixture.detectChanges();
    fixture.debugElement
      .query(By.directive(DimlessBinaryDirective))
      .injector.get(DimlessBinaryDirective)
      .ngModelChange.subscribe((value: string) => emitted.push(value));
    enter('abc');
    expect(component.form.getValue('size')).toBeNull();
    expect(emitted).toEqual([null]);
  });
});
