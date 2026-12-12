import { Component, EventEmitter } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { FormControl, FormsModule, ReactiveFormsModule } from '@angular/forms';
import { By } from '@angular/platform-browser';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CdFormGroup } from '../forms/cd-form-group';
import { DimlessBinaryPerSecondPipe } from '../pipes/dimless-binary-per-second.pipe';
import { FormatterService } from '../services/formatter.service';
import { DimlessBinaryPerSecondDirective } from './dimless-binary-per-second.directive';

export class MockElementRef {
  nativeElement: {};
}

@Component({
  template: `
    <form [formGroup]="form">
      <input
        type="text"
        formControlName="rate"
        cdDimlessBinaryPerSecond
        [ngDataReady]="ngDataReady"
        [minBytes]="minBytes"
        [maxBytes]="maxBytes"
        [roundPower]="roundPower"
        [defaultUnit]="defaultUnit"
      />
    </form>
  `,
  standalone: false
})
export class DimlessBinaryPerSecondComponent {
  form = new CdFormGroup({
    rate: new FormControl()
  });
  ngDataReady = new EventEmitter<any>();
  minBytes: number;
  maxBytes: number;
  roundPower: number;
  defaultUnit: string;
}

describe('DimlessBinaryPerSecondDirective', () => {
  let fixture: ComponentFixture<DimlessBinaryPerSecondComponent>;
  let component: DimlessBinaryPerSecondComponent;
  let inputElement: HTMLInputElement;

  configureTestBed({
    imports: [FormsModule, ReactiveFormsModule],
    declarations: [DimlessBinaryPerSecondDirective, DimlessBinaryPerSecondComponent],
    providers: [DimlessBinaryPerSecondPipe, FormatterService]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(DimlessBinaryPerSecondComponent);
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
    expect(component.form.getValue('rate')).toBe(value);
  };

  it('should create an instance', () => {
    const directive = new DimlessBinaryPerSecondDirective(new MockElementRef(), null, null, null);
    expect(directive).toBeTruthy();
  });

  it('should use MiB/s for a value without a unit', () => {
    enter('7');
    expectValue('7 MiB/s');
  });

  it('should use the given default unit for a value without a unit', () => {
    component.defaultUnit = 'k';
    enter('7');
    expectValue('7 KiB/s');
  });

  it('should keep an explicit unit', () => {
    enter('2g');
    expectValue('2 GiB/s');
    enter('512 KB/s');
    expectValue('512 KiB/s');
  });

  it('should accept its own output again', () => {
    enter('3.5 GiB/s');
    expectValue('3.5 GiB/s');
    enter(inputElement.value);
    expectValue('3.5 GiB/s');
  });

  it('should raise a value below minBytes to minBytes', () => {
    component.minBytes = 4096;
    enter('1k');
    expectValue('4 KiB/s');
  });

  it('should lower a value above maxBytes to maxBytes', () => {
    component.maxBytes = 3 * 1024 * 1024;
    enter('4m');
    expectValue('3 MiB/s');
  });

  it('should round to the nearest power of roundPower', () => {
    component.roundPower = 2;
    enter('7k');
    expectValue('8 KiB/s');
  });

  it('should fall back to zero for an unparsable value', () => {
    enter('abc');
    expectValue('0 B/s');
  });

  it('should reformat the value once the data is ready', () => {
    fixture.detectChanges();
    inputElement.value = '2048k';
    component.ngDataReady.emit();
    expectValue('2 MiB/s');
  });
});
