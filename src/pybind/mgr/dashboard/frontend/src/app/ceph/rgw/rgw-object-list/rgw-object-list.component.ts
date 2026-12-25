import { Component, NgZone, OnDestroy, OnInit, ViewChild } from '@angular/core';
import { ActivatedRoute, ParamMap } from '@angular/router';
import { Subscription } from 'rxjs';

import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { TableStatus } from '~/app/shared/classes/table-status';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { CdSortDirection } from '~/app/shared/enum/cd-sort-direction';
import { CdSortPropDir } from '~/app/shared/models/cd-sort-prop-dir';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { RgwObjectService } from '~/app/shared/api/rgw-object.service';
import { RgwObject, RgwObjectListResponse } from '../models/rgw-object';

@Component({
  selector: 'cd-rgw-object-list',
  templateUrl: './rgw-object-list.component.html',
  styleUrls: ['./rgw-object-list.component.scss'],
  providers: [DimlessBinaryPipe, CdDatePipe],
  standalone: false
})
export class RgwObjectListComponent extends ListWithDetails implements OnInit, OnDestroy {
  @ViewChild('table', { static: true })
  table!: TableComponent;

  bucketName = '';
  columns: CdTableColumn[] = [];
  objects: RgwObject[] = [];
  tableStatus = new TableStatus();
  sorts: CdSortPropDir[] = [{ prop: 'key', dir: CdSortDirection.asc }];

  private sub = new Subscription();

  constructor(
    private route: ActivatedRoute,
    private rgwObjectService: RgwObjectService,
    private dimlessBinaryPipe: DimlessBinaryPipe,
    private cdDatePipe: CdDatePipe,
    protected ngZone: NgZone
  ) {
    super(ngZone);
  }

  ngOnInit(): void {
    this.columns = [
      {
        name: $localize`Name`,
        prop: 'key',
        flexGrow: 3
      },
      {
        name: $localize`Size`,
        prop: 'size',
        flexGrow: 1,
        pipe: this.dimlessBinaryPipe
      },
      {
        name: $localize`Last modified`,
        prop: 'last_modified',
        flexGrow: 2,
        pipe: this.cdDatePipe
      },
      {
        name: $localize`Storage Class`,
        prop: 'storage_class',
        flexGrow: 1
      }
    ];

    const targetRoute = this.route.parent ?? this.route;
    this.sub.add(
      targetRoute.paramMap.subscribe((pm: ParamMap) => {
        const bid = pm.get('bid') ?? '';
        this.updateBucket(bid);
      })
    );
  }

  private updateBucket(bid: string): void {
    if (bid && bid !== this.bucketName) {
      this.bucketName = bid;
      if (this.table) {
        this.table.refreshBtn();
      }
    } else if (bid) {
      this.bucketName = bid;
    }
  }

  getObjectsList(context?: CdTableFetchDataContext): void {
    if (!this.bucketName) {
      this.objects = [];
      return;
    }

    this.setTableRefreshTimeout();
    this.sub.add(
      this.rgwObjectService.getObjects(this.bucketName).subscribe({
        next: (response: RgwObjectListResponse) => {
          this.objects = response.objects || [];
          this.tableStatus = new TableStatus();
        },
        error: (error: any) => {
          if (context) {
            context.error(error);
          } else {
            this.tableStatus = new TableStatus('danger', $localize`Failed to load objects.`);
          }
        }
      })
    );
  }

  ngOnDestroy(): void {
    this.sub.unsubscribe();
  }
}
