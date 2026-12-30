import { Component, Input, ChangeDetectionStrategy } from '@angular/core';
import { Icons } from '~/app/shared/enum/icons.enum';

@Component({
  selector: 'cd-rgw-sync-data-info',
  templateUrl: './rgw-sync-data-info.component.html',
  styleUrls: ['./rgw-sync-data-info.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwSyncDataInfoComponent {
  icons = Icons;
  align = 'top';
  @Input()
  zone: any = {};
  constructor() {}
}
