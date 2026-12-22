import { Component, Input, ChangeDetectionStrategy } from '@angular/core';
import { Icons } from '~/app/shared/enum/icons.enum';

@Component({
  selector: 'cd-rgw-sync-metadata-info',
  templateUrl: './rgw-sync-metadata-info.component.html',
  styleUrls: ['./rgw-sync-metadata-info.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwSyncMetadataInfoComponent {
  icons = Icons;
  align = 'top';
  @Input()
  metadataSyncInfo: any = {};

  constructor() {}
}
