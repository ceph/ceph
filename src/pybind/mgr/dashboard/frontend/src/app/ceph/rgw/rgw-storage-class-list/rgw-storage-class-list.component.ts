import { Component, NgZone, OnInit, ViewChild, ChangeDetectionStrategy } from '@angular/core';
import { CdTableAction } from '~/app/shared/models/cd-table-action';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';

import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import {
  AllZonesResponse,
  StorageClass,
  TIER_TYPE,
  TIER_TYPE_DISPLAY,
  ZoneGroupDetails
} from '../models/rgw-storage-class.model';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { Icons } from '~/app/shared/enum/icons.enum';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import { RgwZoneService } from '~/app/shared/api/rgw-zone.service';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { RgwStorageClassService } from '~/app/shared/api/rgw-storage-class.service';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { URLBuilderService } from '~/app/shared/services/url-builder.service';
import { Permission } from '~/app/shared/models/permissions';
import { BucketTieringUtils } from '../utils/rgw-bucket-tiering';
import { Router } from '@angular/router';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { finalize, switchMap } from 'rxjs/operators';

const BASE_URL = 'rgw/storage-class';
@Component({
  selector: 'cd-rgw-storage-class-list',
  templateUrl: './rgw-storage-class-list.component.html',
  styleUrls: ['./rgw-storage-class-list.component.scss'],
  providers: [{ provide: URLBuilderService, useValue: new URLBuilderService(BASE_URL) }],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwStorageClassListComponent extends ListWithDetails implements OnInit {
  @ViewChild('table', { static: true })
  table!: TableComponent;
  columns: CdTableColumn[] = [];
  selection = new CdTableSelection();
  permission: Permission;
  tableActions: CdTableAction[] = [];
  storageClassList: StorageClass[] = [];
  private zonegroups: ZoneGroupDetails;

  constructor(
    private rgwZonegroupService: RgwZonegroupService,
    private rgwZoneService: RgwZoneService,
    public actionLabels: ActionLabelsI18n,
    private cdsModalService: ModalCdsService,
    private taskWrapper: TaskWrapperService,
    private authStorageService: AuthStorageService,
    private rgwStorageClassService: RgwStorageClassService,
    private router: Router,
    private urlBuilder: URLBuilderService,
    protected ngZone: NgZone
  ) {
    super();
    this.permission = this.authStorageService.getPermissions().rgw;
  }

  ngOnInit() {
    this.columns = [
      {
        prop: 'uniqueId',
        isInvisible: true,
        isHidden: true
      },
      {
        name: $localize`Name`,
        prop: 'storage_class',
        cellTransformation: CellTemplate.routerLink,
        flexGrow: 2
      },
      {
        name: $localize`Type`,
        prop: 'tier_type',
        flexGrow: 2
      },
      {
        name: $localize`Zonegroup`,
        prop: 'zonegroup_name',
        flexGrow: 2
      },
      {
        name: $localize`Target Region`,
        prop: 'region',
        flexGrow: 2
      },
      {
        name: $localize`Target Endpoint`,
        prop: 'endpoint',
        flexGrow: 2
      }
    ];
    const getStorageUri = () => {
      const selection = this.selection.first();
      if (!selection) return '';

      let url = `${encodeURIComponent(selection.zonegroup_name)}/${encodeURIComponent(
        selection.placement_target
      )}/${encodeURIComponent(selection.storage_class)}`;

      return url;
    };
    this.tableActions = [
      {
        name: this.actionLabels.CREATE,
        permission: 'create',
        icon: Icons.add,
        click: () => this.router.navigate([this.urlBuilder.getCreate()]),
        canBePrimary: (selection: CdTableSelection) => !selection.hasSelection
      },
      {
        name: this.actionLabels.EDIT,
        permission: 'update',
        icon: Icons.edit,
        routerLink: () => [`/${BASE_URL}/edit/${getStorageUri()}`]
      },
      {
        name: this.actionLabels.REMOVE,
        permission: 'delete',
        icon: Icons.destroy,
        click: () => this.removeStorageClassModal()
      }
    ];
    this.setTableRefreshTimeout();
  }

  loadStorageClass(): Promise<void> {
    this.setTableRefreshTimeout();
    return new Promise((resolve, reject) => {
      this.rgwZonegroupService.getAllZonegroupsInfo().subscribe(
        (data: ZoneGroupDetails) => {
          this.zonegroups = data;
          this.storageClassList = [];
          const tierObj = BucketTieringUtils.filterAndMapTierTargets(data);
          const tierConfig = tierObj.map((tier) => ({
            ...tier,
            tier_type: BucketTieringUtils.mapTierTypeDisplay(tier.tier_type),
            storageClass: tier.storage_class,
            placementTarget: tier.placement_target,
            tierType: BucketTieringUtils.mapTierTypeDisplay(tier.tier_type)
          }));

          this.transformTierData(tierConfig);
          this.storageClassList.push(...tierConfig);
          resolve();
        },
        (error) => {
          reject(error);
        }
      );
    });
  }

  transformTierData(tierConfig: any[]) {
    tierConfig.forEach((item, index) => {
      const zone_group = item?.zone_group;
      const storageClass = item?.storage_class;
      const uniqueId = `${zone_group}-${storageClass}-${index}`;
      item.uniqueId = uniqueId;
      item.cdLink = `/${BASE_URL}/${encodeURIComponent(item.zonegroup_name)}/${encodeURIComponent(
        item.placement_target
      )}/${encodeURIComponent(item.storage_class)}/overview`;
    });
    return tierConfig;
  }

  removeStorageClassModal() {
    const selectedItem = this.selection.first();
    const { storageClass, placementTarget, tierType, zonegroup_name } = selectedItem;
    const isLocalStorageClass =
      tierType?.toLowerCase() === TIER_TYPE.LOCAL || tierType === TIER_TYPE_DISPLAY.LOCAL;

    this.cdsModalService.show(DeleteConfirmationModalComponent, {
      itemDescription: $localize`Storage class`,
      itemNames: [storageClass],
      actionDescription: 'remove',
      submitActionObservable: () => {
        // For local storage classes, delete from both zone and zonegroup.
        // Zonegroup membership comes from the list load, not a second zonegroup request.
        const deleteObservable$ = isLocalStorageClass
          ? this.rgwZoneService.getAllZonesInfo().pipe(
              switchMap((data: AllZonesResponse) => {
                const zoneInfo = BucketTieringUtils.getZoneInfoHelper(
                  data.zones,
                  selectedItem,
                  BucketTieringUtils.getZonegroupZoneNames(
                    this.zonegroups?.zonegroups,
                    zonegroup_name
                  ) ?? []
                );
                return this.rgwStorageClassService.removeStorageClass(
                  placementTarget,
                  storageClass,
                  zoneInfo.zone_name || '',
                  zonegroup_name || ''
                );
              })
            )
          : this.rgwStorageClassService.removeStorageClass(
              placementTarget,
              storageClass,
              '',
              zonegroup_name || ''
            );

        return this.taskWrapper
          .wrapTaskAroundCall({
            task: new FinishedTask('rgw/zonegroup/storage-class', {
              placement_target: placementTarget,
              storage_class: storageClass
            }),
            call: deleteObservable$
          })
          .pipe(finalize(() => this.table.refreshBtn()));
      }
    });
  }

  updateSelection(selection: CdTableSelection) {
    this.selection = selection;
  }
}
