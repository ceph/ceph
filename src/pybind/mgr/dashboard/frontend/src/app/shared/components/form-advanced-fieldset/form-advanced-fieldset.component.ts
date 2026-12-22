import { Component, Input, ChangeDetectionStrategy } from '@angular/core';

@Component({
  selector: 'cd-form-advanced-fieldset',
  templateUrl: './form-advanced-fieldset.component.html',
  styleUrls: ['./form-advanced-fieldset.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class FormAdvancedFieldsetComponent {
  @Input()
  title: string = 'Advanced';
  showAdvanced: boolean = false;
}
