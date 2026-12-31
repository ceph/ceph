import { Component, ChangeDetectionStrategy } from '@angular/core';
import { FieldType } from '@ngx-formly/core';

@Component({
  selector: 'cd-formly-file-type',
  templateUrl: './formly-file-type.component.html',
  styleUrls: ['./formly-file-type.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class FormlyFileTypeComponent extends FieldType {}
