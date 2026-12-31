import { Component, ChangeDetectionStrategy } from '@angular/core';

@Component({
  selector: 'cd-blank-layout',
  templateUrl: './blank-layout.component.html',
  styleUrls: ['./blank-layout.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class BlankLayoutComponent {}
