import { Component } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { ButtonModule, IconModule } from 'carbon-components-angular';

import { configureTestBed } from '~/testing/unit-test-helper';
import { PasswordButtonDirective } from './password-button.directive';

@Component({
  template: `
    <input
      id="password"
      type="password"
    />
    <cds-icon-button
      kind="ghost"
      type="button"
      description="Toggle password visibility"
      cdPasswordButton="password"
      #passwordVisibility="cdPasswordButton"
    >
      <svg
        [cdsIcon]="passwordVisibility.passwordVisible ? 'view--off' : 'view'"
        size="16"
        class="cds--btn__icon"
      ></svg>
    </cds-icon-button>
  `,
  standalone: false
})
class PasswordButtonHostComponent {}

describe('PasswordButtonDirective', () => {
  let fixture: ComponentFixture<PasswordButtonHostComponent>;

  configureTestBed({
    imports: [ButtonModule, IconModule],
    declarations: [PasswordButtonDirective, PasswordButtonHostComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(PasswordButtonHostComponent);
    fixture.detectChanges();
  });

  it('should show the carbon view icon', () => {
    const icon: SVGElement = fixture.nativeElement.querySelector('cds-icon-button svg');

    expect(icon).toBeTruthy();
    expect(icon.querySelector('path')).toBeTruthy();
  });

  it('should toggle password visibility', () => {
    const input: HTMLInputElement = fixture.nativeElement.querySelector('#password');
    const button: HTMLButtonElement = fixture.nativeElement.querySelector('cds-icon-button button');
    const hiddenPath = button.querySelector('path')?.getAttribute('d');

    button.click();
    fixture.detectChanges();

    expect(input.type).toBe('text');
    expect(button.querySelector('path')?.getAttribute('d')).not.toBe(hiddenPath);

    button.click();
    fixture.detectChanges();

    expect(input.type).toBe('password');
    expect(button.querySelector('path')?.getAttribute('d')).toBe(hiddenPath);
  });
});
