import {
  Component,
  NgZone,
  OnDestroy,
  OnInit,
  TemplateRef,
  ViewChild,
  ChangeDetectionStrategy
} from '@angular/core';

import { PaginationModel } from 'carbon-components-angular';
import _ from 'lodash';
import { forkJoin as observableForkJoin, Observable, Subscriber, Subscription } from 'rxjs';
import { distinctUntilChanged, filter, map, skip } from 'rxjs/operators';

import { RgwDaemonService } from '~/app/shared/api/rgw-daemon.service';

import { RgwBucketService } from '~/app/shared/api/rgw-bucket.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdTableAction } from '~/app/shared/models/cd-table-action';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { Permission } from '~/app/shared/models/permissions';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { DimlessPipe } from '~/app/shared/pipes/dimless.pipe';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { URLBuilderService } from '~/app/shared/services/url-builder.service';
import { Bucket } from '../models/rgw-bucket';
import { DeletionImpact } from '~/app/shared/enum/delete-confirmation-modal-impact.enum';
import { RgwBucketTieringFormComponent } from '../rgw-bucket-tiering-form/rgw-bucket-tiering-form.component';

const PAGE_SIZE = 20;
const BASE_URL = 'rgw/bucket';

@Component({
  selector: 'cd-rgw-bucket-list',
  templateUrl: './rgw-bucket-list.component.html',
  styleUrls: ['./rgw-bucket-list.component.scss'],
  providers: [{ provide: URLBuilderService, useValue: new URLBuilderService(BASE_URL) }],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwBucketListComponent extends ListWithDetails implements OnInit, OnDestroy {
  @ViewChild(TableComponent, { static: true })
  table: TableComponent;
  @ViewChild('bucketSizeTpl', { static: true })
  bucketSizeTpl: TemplateRef<any>;
  @ViewChild('bucketNameTpl', { static: true })
  bucketNameTpl: TemplateRef<any>;
  @ViewChild('bucketObjectTpl', { static: true })
  bucketObjectTpl: TemplateRef<any>;
  @ViewChild('deleteTpl', { static: true })
  deleteTpl: TemplateRef<any>;

  permission: Permission;
  tableActions: CdTableAction[];
  columns: CdTableColumn[] = [];
  buckets: Bucket[] = [];
  selection: CdTableSelection = new CdTableSelection();
  declare staleTimeout: number;
  readonly search = $localize`Search`;
  readonly pageSearch = $localize`Search this page`;
  pagination?: PaginationModel;
  private markers = [''];
  private request?: Subscription;
  private daemonChange: Subscription;
  viewUrl = '/rgw/bucket';

  constructor(
    private authStorageService: AuthStorageService,
    private dimlessBinaryPipe: DimlessBinaryPipe,
    private dimlessPipe: DimlessPipe,
    private rgwBucketService: RgwBucketService,
    private rgwDaemonService: RgwDaemonService,
    private modalService: ModalCdsService,
    private urlBuilder: URLBuilderService,
    public actionLabels: ActionLabelsI18n,
    protected ngZone: NgZone,
    private taskWrapper: TaskWrapperService
  ) {
    super(ngZone);
  }

  ngOnInit() {
    this.permission = this.authStorageService.getPermissions().rgw;
    this.columns = [
      {
        name: $localize`Name`,
        prop: 'bid',
        cellTemplate: this.bucketNameTpl,
        flexGrow: 2
      },
      {
        name: $localize`Owner`,
        prop: 'owner',
        flexGrow: 2.5
      },
      {
        name: $localize`Used Capacity`,
        prop: 'bucket_size',
        flexGrow: 0.6,
        pipe: this.dimlessBinaryPipe
      },
      {
        name: $localize`Capacity Limit %`,
        prop: 'size_usage',
        cellTemplate: this.bucketSizeTpl,
        flexGrow: 0.8
      },
      {
        name: $localize`Objects`,
        prop: 'num_objects',
        flexGrow: 0.6,
        pipe: this.dimlessPipe
      },
      {
        name: $localize`Object Limit %`,
        prop: 'object_usage',
        cellTemplate: this.bucketObjectTpl,
        flexGrow: 0.8
      },
      {
        name: $localize`Number of Shards`,
        prop: 'num_shards',
        flexGrow: 0.8
      }
    ];
    const getBucketUri = () =>
      this.selection.first() &&
      `${encodeURIComponent(this.selection.first().bid)}/${encodeURIComponent(
        this.selection.first().owner
      )}`;
    const addAction: CdTableAction = {
      permission: 'create',
      icon: Icons.add,
      routerLink: () => this.urlBuilder.getCreate(),
      name: this.actionLabels.CREATE,
      canBePrimary: (selection: CdTableSelection) => !selection.hasSelection
    };
    const editAction: CdTableAction = {
      permission: 'update',
      icon: Icons.edit,
      routerLink: () => this.urlBuilder.getEdit(getBucketUri()),
      name: this.actionLabels.EDIT
    };
    const deleteAction: CdTableAction = {
      permission: 'delete',
      icon: Icons.destroy,
      title: $localize`Bucket is not empty. Remove all objects before deletion.`,
      click: () => this.deleteAction(),
      disable: () => this.selection.first()?.num_objects > 0,
      name: this.actionLabels.DELETE
    };
    const tieringAction: CdTableAction = {
      permission: 'update',
      icon: Icons.edit,
      click: () => this.openTieringModal(),
      disable: () => !this.selection.hasSelection,
      name: this.actionLabels.TIERING
    };
    this.tableActions = [addAction, editAction, tieringAction, deleteAction];
    this.daemonChange = this.rgwDaemonService.selectedDaemon$
      .pipe(
        filter(Boolean),
        map((daemon) => daemon.id),
        distinctUntilChanged(),
        skip(1)
      )
      .subscribe(() => {
        this.pagination = undefined;
        this.markers = [''];
        this.buckets = [];
        this.getBucketList();
      });
    this.setTableRefreshTimeout();
  }

  getBucketList(context?: CdTableFetchDataContext, page = this.pagination?.currentPage ?? 1) {
    const marker = this.markers[page - 1];
    if (marker === undefined) {
      return;
    }
    this.setTableRefreshTimeout();
    this.request?.unsubscribe();
    this.table.loadingIndicator = true;
    this.request = this.rgwBucketService.statsPage(PAGE_SIZE, marker).subscribe({
      next: (result) => {
        // Only advance after a successful response. A refresh replaces later markers.
        this.markers.length = page;
        if (result.marker) {
          this.markers.push(result.marker);
        }
        this.pagination =
          page > 1 || result.marker
            ? {
                currentPage: page,
                pageLength: PAGE_SIZE,
                totalDataLength: result.marker
                  ? page * PAGE_SIZE + 1
                  : (page - 1) * PAGE_SIZE + result.buckets.length
              }
            : undefined;
        this.buckets = result.buckets.map((bucket) =>
          this.rgwBucketService.transformBucket(bucket)
        );
      },
      error: () => {
        if (context) {
          context.error();
        } else {
          this.table.reset();
        }
      }
    });
  }

  updateSelection(selection: CdTableSelection) {
    this.selection = selection;
  }

  openTieringModal() {
    this.modalService.show(RgwBucketTieringFormComponent, {
      bucket: this.selection.first()
    });
  }

  deleteAction() {
    const itemNames = this.selection.selected.map((bucket: any) => bucket['bid']);
    this.modalService.show(DeleteConfirmationModalComponent, {
      itemDescription: $localize`bucket`,
      impact: DeletionImpact.high,
      itemNames: itemNames,
      bodyTemplate: this.deleteTpl,
      submitActionObservable: () => {
        return new Observable((observer: Subscriber<any>) => {
          this.taskWrapper
            .wrapTaskAroundCall({
              task: new FinishedTask('rgw/bucket/delete', {
                bucket_names: itemNames
              }),
              call: observableForkJoin(
                this.selection.selected.map((bucket: any) => {
                  return this.rgwBucketService.delete(bucket.bid);
                })
              )
            })
            .subscribe({
              error: (error: any) => {
                // Forward the error to the observer.
                observer.error(error);
                // Reload the data table content because some deletions might
                // have been executed successfully in the meanwhile.
                this.table.refreshBtn();
              },
              complete: () => {
                // Notify the observer that we are done.
                observer.complete();
                // Reload the data table content.
                this.table.refreshBtn();
              }
            });
        });
      }
    });
  }

  ngOnDestroy() {
    this.request?.unsubscribe();
    this.daemonChange.unsubscribe();
  }
}
