import { Component, ChangeDetectionStrategy } from '@angular/core';
import { FieldType, FieldTypeConfig } from '@ngx-formly/core';

@Component({
  selector: 'cd-formly-input-type',
  templateUrl: './formly-input-type.component.html',
  styleUrls: ['./formly-input-type.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class FormlyInputTypeComponent extends FieldType<FieldTypeConfig> {}
