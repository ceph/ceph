import {
  Component,
  Inject,
  OnInit,
  Optional,
  AfterViewInit,
  ChangeDetectionStrategy
} from '@angular/core';
import { UntypedFormControl } from '@angular/forms';
import { Observable, of } from 'rxjs';
import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { PoolService } from '~/app/shared/api/pool.service';
import { RgwZoneService } from '~/app/shared/api/rgw-zone.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { CdForm } from '~/app/shared/forms/cd-form';
import { RgwZoneTreeNode } from '../rgw-multisite';
import { getNoDeletePools, isPoolDeletionBlocked } from '~/app/ceph/rgw/utils/rgw-pool-deletion';

@Component({
  selector: 'cd-rgw-multisite-zone-deletion-form',
  templateUrl: './rgw-multisite-zone-deletion-form.component.html',
  styleUrls: ['./rgw-multisite-zone-deletion-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwMultisiteZoneDeletionFormComponent extends CdForm implements OnInit, AfterViewInit {
  zoneData$: any;
  poolList$: any;
  zone: RgwZoneTreeNode;
  zoneForm: CdFormGroup;
  displayText: boolean = false;
  includedPools: Set<string> = new Set<string>();
  pools: Array<{ pool_name: string; flags_names?: string }> = [];
  // Pools can only be deleted if mon_allow_pool_delete is enabled. It is only used to
  // warn the user, as it can only be checked with config-opt read permission and values
  // set in ceph.conf are not known to the dashboard. Otherwise the mon decides.
  monAllowPoolDelete$: Observable<boolean>;

  constructor(
    @Optional() @Inject('zone') public zoneInput: RgwZoneTreeNode,
    public actionLabels: ActionLabelsI18n,
    public notificationService: NotificationService,
    private rgwZoneService: RgwZoneService,
    private poolService: PoolService,
    private configurationService: ConfigurationService,
    private authStorageService: AuthStorageService
  ) {
    super();
    this.zone = zoneInput;
    this.createForm();
  }

  ngOnInit(): void {
    this.zoneData$ = this.rgwZoneService.get(this.zone);
    this.poolList$ = this.poolService.getList();
    this.monAllowPoolDelete$ = this.authStorageService.getPermissions()?.configOpt?.read
      ? this.configurationService.getMonAllowPoolDelete()
      : of(true);
  }

  get noDeletePools(): string[] {
    return getNoDeletePools(this.pools, this.includedPools);
  }

  // The zone itself can always be deleted, only deleting its pools has prerequisites
  disableSubmit(): boolean {
    return isPoolDeletionBlocked(this.zoneForm.value.deletePools, this.pools, this.includedPools);
  }

  ngAfterViewInit(): void {
    this.updateIncludedPools();
  }

  createForm() {
    this.zoneForm = new CdFormGroup({
      deletePools: new UntypedFormControl(false)
    });
  }

  submit() {
    this.rgwZoneService
      .delete(
        this.zone.name,
        this.zoneForm.value.deletePools,
        this.includedPools,
        this.zone.parent,
        this.zone.second_parent
      )
      .subscribe(
        () => {
          this.notificationService.show(
            NotificationType.success,
            $localize`Zone: '${this.zone.name}' deleted successfully`
          );
          this.closeModal();
        },
        () => {
          this.zoneForm.setErrors({ cdSubmitButton: true });
        }
      );
  }

  showDangerText() {
    this.displayText = !this.displayText;
  }

  updateIncludedPools(): void {
    if (!this.zoneData$ || !this.poolList$) {
      return;
    }
    this.zoneData$.subscribe((data: any) => {
      this.poolList$.subscribe((poolList: any) => {
        this.pools = poolList;
        for (const pool of poolList) {
          for (const zonePool of Object.values(data)) {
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
}
