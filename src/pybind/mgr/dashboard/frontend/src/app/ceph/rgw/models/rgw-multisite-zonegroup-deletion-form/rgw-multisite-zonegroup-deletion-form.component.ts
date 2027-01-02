import {
  AfterViewInit,
  Component,
  Inject,
  OnInit,
  Optional,
  ChangeDetectionStrategy
} from '@angular/core';
import { UntypedFormControl } from '@angular/forms';
import { Observable, of } from 'rxjs';
import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { PoolService } from '~/app/shared/api/pool.service';

import { RgwZonegroupMeta } from '~/app/ceph/rgw/models/rgw-multisite';
import { getNoDeletePools, isPoolDeletionBlocked } from '~/app/ceph/rgw/utils/rgw-pool-deletion';
import { RgwZoneService } from '~/app/shared/api/rgw-zone.service';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdForm } from '~/app/shared/forms/cd-form';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { NotificationService } from '~/app/shared/services/notification.service';

@Component({
  selector: 'cd-rgw-multisite-zonegroup-deletion-form',
  templateUrl: './rgw-multisite-zonegroup-deletion-form.component.html',
  styleUrls: ['./rgw-multisite-zonegroup-deletion-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwMultisiteZonegroupDeletionFormComponent
  extends CdForm
  implements OnInit, AfterViewInit
{
  zonegroupData$: any;
  poolList$: any;
  zonesPools: Array<any> = [];
  zonegroup: RgwZonegroupMeta;
  zonesList: Array<any> = [];
  zonegroupForm: CdFormGroup;
  displayText: boolean = false;
  includedPools: Set<string> = new Set<string>();
  pools: Array<{ pool_name: string; flags_names?: string }> = [];
  // Pools can only be deleted if mon_allow_pool_delete is enabled. It is only used to
  // warn the user, as it can only be checked with config-opt read permission and values
  // set in ceph.conf are not known to the dashboard. Otherwise the mon decides.
  monAllowPoolDelete$: Observable<boolean>;

  constructor(
    @Optional() @Inject('zonegroup') public zonegroupInput: RgwZonegroupMeta,
    public actionLabels: ActionLabelsI18n,
    public notificationService: NotificationService,
    private rgwZonegroupService: RgwZonegroupService,
    private poolService: PoolService,
    private rgwZoneService: RgwZoneService,
    private configurationService: ConfigurationService,
    private authStorageService: AuthStorageService
  ) {
    super();
    this.zonegroup = zonegroupInput;
    this.createForm();
  }

  ngOnInit(): void {
    this.zonegroupData$ = this.rgwZonegroupService.get(this.zonegroup);
    this.poolList$ = this.poolService.getList();
    this.monAllowPoolDelete$ = this.authStorageService.getPermissions()?.configOpt?.read
      ? this.configurationService.getMonAllowPoolDelete()
      : of(true);
  }

  get noDeletePools(): string[] {
    return getNoDeletePools(this.pools, this.includedPools);
  }

  // Deleting the zonegroup and its zones is always possible, only deleting
  // their pools has prerequisites
  disableSubmit(): boolean {
    return isPoolDeletionBlocked(
      this.zonegroupForm.value.deletePools,
      this.pools,
      this.includedPools
    );
  }

  ngAfterViewInit(): void {
    this.updateIncludedPools();
  }

  createForm() {
    this.zonegroupForm = new CdFormGroup({
      deletePools: new UntypedFormControl(false)
    });
  }

  submit() {
    this.rgwZonegroupService
      .delete(
        this.zonegroup.name,
        this.zonegroupForm.value.deletePools,
        this.includedPools,
        this.zonegroup.parent
      )
      .subscribe(
        () => {
          this.notificationService.show(
            NotificationType.success,
            $localize`Zonegroup: '${this.zonegroup.name}' deleted successfully`
          );
          this.closeModal();
        },
        () => {
          this.zonegroupForm.setErrors({ cdSubmitButton: true });
        }
      );
  }

  showDangerText() {
    if (this.includedPools.size > 0) {
      this.displayText = !this.displayText;
    }
  }

  updateIncludedPools(): void {
    if (!this.zonegroupData$ || !this.poolList$) {
      return;
    }

    this.zonegroupData$.subscribe((zgData: any) => {
      for (const zone of zgData.zones) {
        this.zonesList.push(zone.name);
        this.rgwZoneService.get(zone).subscribe((zonesPools: any) => {
          this.poolList$.subscribe((poolList: any) => {
            this.pools = poolList;
            for (const zonePool of Object.values(zonesPools)) {
              for (const pool of poolList) {
                if (typeof zonePool === 'string' && zonePool.includes(pool.pool_name)) {
                  this.includedPools.add(pool.pool_name);
                } else if (Array.isArray(zonePool) && zonePool[0].val) {
                  for (const item of zonePool) {
                    const val = item.val;
                    if (val.storage_classes.STANDARD.data_pool === pool.pool_name) {
                      this.includedPools.add(val.storage_classes.STANDARD.data_pool);
                    }
                    if (val.data_extra_pool === pool.pool_name) {
                      this.includedPools.add(val.data_extra_pool);
                    }
                    if (val.index_pool === pool.pool_name) {
                      this.includedPools.add(val.index_pool);
                    }
                  }
                }
              }
            }
          });
        });
      }
    });
  }
}
