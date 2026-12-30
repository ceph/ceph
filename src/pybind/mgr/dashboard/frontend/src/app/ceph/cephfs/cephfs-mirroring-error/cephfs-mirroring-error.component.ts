import { Component, ViewEncapsulation, ChangeDetectionStrategy } from '@angular/core';
import { MgrModuleService } from '~/app/shared/api/mgr-module.service';

@Component({
  selector: 'cd-cephfs-mirroring-error',
  templateUrl: './cephfs-mirroring-error.component.html',
  styleUrls: ['./cephfs-mirroring-error.component.scss'],
  encapsulation: ViewEncapsulation.None,
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class CephfsMirroringErrorComponent {
  constructor(private mgrModuleService: MgrModuleService) {}

  enableModule(): void {
    this.mgrModuleService.updateModuleState(
      ['mirroring', 'snap_schedule'],
      false,
      null,
      'cephfs/mirroring',
      $localize`CephFS Mirroring and Snapshot Schedule modules enabled`,
      false,
      $localize`Enabling CephFS Mirroring and Snapshot Schedule modules. Reconnecting, please wait ...`
    );
  }
}
