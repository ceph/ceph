import {
  Component,
  Input,
  OnChanges,
  OnInit,
  SimpleChanges,
  ViewEncapsulation,
  ChangeDetectionStrategy
} from '@angular/core';
import { ICON_TYPE, Icons, IconSize } from '../../enum/icons.enum';

@Component({
  selector: 'cd-icon',
  templateUrl: './icon.component.html',
  styleUrl: './icon.component.scss',
  standalone: false,
  changeDetection: ChangeDetectionStrategy.Eager,
  encapsulation: ViewEncapsulation.None
})
export class IconComponent implements OnInit, OnChanges {
  @Input() type!: keyof typeof ICON_TYPE;
  @Input() size: IconSize = IconSize.size16;
  @Input() customClass: string = '';
  // Accessible name for icons that convey information on their own.
  // Icons without it are decorative and hidden from assistive technology.
  @Input() ariaLabel: string = '';
  // No CSS class will be applied.
  @Input() useDefault: boolean = false;

  icon: string;

  ngOnInit() {
    this.updateIcon();
  }

  ngOnChanges(changes: SimpleChanges) {
    if (changes['type']) {
      this.updateIcon();
    }
  }

  private updateIcon() {
    this.icon = Icons[this.type];
  }
}
