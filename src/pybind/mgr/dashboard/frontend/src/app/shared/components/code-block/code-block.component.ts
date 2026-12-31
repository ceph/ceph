import { Component, Input, ChangeDetectionStrategy } from '@angular/core';

@Component({
  selector: 'cd-code-block',
  templateUrl: './code-block.component.html',
  styleUrls: ['./code-block.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class CodeBlockComponent {
  @Input()
  codes: string[];

  @Input()
  textWrap: boolean = false;

  @Input()
  grayBg: boolean = false;
}
