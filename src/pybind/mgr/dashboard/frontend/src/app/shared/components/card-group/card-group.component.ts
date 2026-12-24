import { Component, Input, ChangeDetectionStrategy } from '@angular/core';

@Component({
  selector: 'cd-card-group',
  templateUrl: './card-group.component.html',
  styleUrls: ['./card-group.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class CardGroupComponent {
  @Input()
  groupTitle = '';
}
