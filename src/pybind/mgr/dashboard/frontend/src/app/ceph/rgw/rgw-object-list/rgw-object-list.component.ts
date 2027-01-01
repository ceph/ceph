import {
  ChangeDetectorRef,
  Component,
  DestroyRef,
  NgZone,
  OnInit,
  TemplateRef,
  ViewChild
} from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { ActivatedRoute, ParamMap, Params, Router } from '@angular/router';
import { EMPTY, Observable, Subject } from 'rxjs';
import { catchError, expand, switchMap, tap, toArray } from 'rxjs/operators';

import { CursorBuffer } from '~/app/shared/classes/cursor-buffer.class';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { TableStatus } from '~/app/shared/classes/table-status';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { CdSortDirection } from '~/app/shared/enum/cd-sort-direction';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdSortPropDir } from '~/app/shared/models/cd-sort-prop-dir';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { PAGE_LIMIT } from '~/app/shared/models/cd-table-paging';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { DimlessBinaryPipe } from '~/app/shared/pipes/dimless-binary.pipe';
import { RgwObjectService } from '~/app/shared/api/rgw-object.service';
import {
  RGW_OBJECT_FOLDER_DELIMITER,
  RGW_OBJECT_FOLDER_PARAM,
  RGW_OBJECT_ROW_TYPE,
  RGW_OBJECT_VIEW_MODE,
  RgwObjectListResponse,
  RgwObjectRow,
  RgwObjectViewMode
} from '../models/rgw-object';

// How the objects are shown unless a view mode is picked: 'flat' lists every
// key of the bucket instead.
const DEFAULT_VIEW_MODE: RgwObjectViewMode = RGW_OBJECT_VIEW_MODE.folder;

interface ObjectsRequest {
  bucket: string;
  prefix?: string;
  // Set in folder view, the keys are grouped by it.
  delimiter?: string;
  // Folder being browsed, the names of the rows are relative to it.
  folder: string;
  page: number;
  pageSize: number;
  context?: CdTableFetchDataContext;
}

@Component({
  selector: 'cd-rgw-object-list',
  templateUrl: './rgw-object-list.component.html',
  styleUrls: ['./rgw-object-list.component.scss'],
  providers: [DimlessBinaryPipe, CdDatePipe],
  standalone: false
})
export class RgwObjectListComponent extends ListWithDetails implements OnInit {
  @ViewChild('table', { static: true })
  table!: TableComponent;
  @ViewChild('nameTpl', { static: true })
  nameTpl!: TemplateRef<any>;

  // Largest page size offered by the table.
  readonly maxPageSize = 1000;
  // Keep showing the page dropdown (not a number input) for large buckets
  readonly pageSelectThreshold = 10000;

  icons = Icons;
  rowType = RGW_OBJECT_ROW_TYPE;
  bucketName = '';
  viewMode: RgwObjectViewMode = DEFAULT_VIEW_MODE;
  // Folder being browsed in folder view ('' is the root, otherwise it ends with '/').
  // It is kept in the route, which also gives the breadcrumbs of the page.
  currentFolder = '';
  columns: CdTableColumn[] = [];
  // Only the rows of the current page are handed to the table.
  objects: RgwObjectRow[] = [];
  // Total shown by the paginator, see updateCount().
  count = 0;
  tableStatus = new TableStatus();
  // S3 only lists keys in ascending order, so sorting can't be offered.
  sorts: CdSortPropDir[] = [{ prop: 'name', dir: CdSortDirection.asc }];

  // S3 ListObjectsV2 returns at most 1000 keys per request.
  private readonly chunkSize = 1000;
  // Each request replaces the one still in flight, see ngOnInit().
  private objectsRequest$ = new Subject<ObjectsRequest>();
  // Keys fetched so far, in listing order. Grows only as far as the user pages.
  private buffer = new CursorBuffer<RgwObjectRow>();
  // Number of objects of the bucket according to its statistics.
  private bucketNumObjects?: number;
  private activePrefix?: string;
  private activeDelimiter?: string;
  private lastContextKey = '';
  private folderLoaded = false;

  constructor(
    private route: ActivatedRoute,
    private router: Router,
    private rgwObjectService: RgwObjectService,
    private dimlessBinaryPipe: DimlessBinaryPipe,
    private cdDatePipe: CdDatePipe,
    private cdRef: ChangeDetectorRef,
    private destroyRef: DestroyRef,
    protected ngZone: NgZone
  ) {
    super(ngZone);
    this.destroyRef.onDestroy(() => clearTimeout(this.staleTimeout));
  }

  ngOnInit(): void {
    this.columns = [
      {
        name: $localize`Name`,
        prop: 'name',
        cellTemplate: this.nameTpl,
        flexGrow: 3,
        sortable: false
      },
      {
        name: $localize`Size`,
        prop: 'size',
        flexGrow: 1,
        pipe: this.dimlessBinaryPipe,
        sortable: false
      },
      {
        name: $localize`Last modified`,
        prop: 'last_modified',
        flexGrow: 2,
        pipe: this.cdDatePipe,
        sortable: false
      },
      {
        name: $localize`Storage Class`,
        prop: 'storage_class',
        flexGrow: 1,
        sortable: false
      }
    ];

    this.objectsRequest$
      .pipe(
        switchMap((request) => this.loadObjects(request)),
        takeUntilDestroyed(this.destroyRef)
      )
      .subscribe();

    const targetRoute = this.route.parent ?? this.route;
    targetRoute.paramMap.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((pm: ParamMap) => {
      const bid = pm.get('bid') ?? '';
      this.updateBucket(bid);
    });
    this.route.queryParamMap.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((qp: ParamMap) => {
      this.updateFolder(qp.get(RGW_OBJECT_FOLDER_PARAM) ?? '');
    });
  }

  private updateBucket(bid: string): void {
    const previous = this.bucketName;
    this.bucketName = bid;
    if (previous && previous !== bid && this.table) {
      this.table.refreshBtn();
    }
  }

  /** Switch between the folder view and the flat list of all the keys. */
  setViewMode(viewMode: RgwObjectViewMode): void {
    if (viewMode === this.viewMode) {
      return;
    }
    this.viewMode = viewMode;
    if (this.currentFolder) {
      this.navigateToFolder('');
    } else {
      this.reloadFromFirstPage();
    }
  }

  folderQueryParams(folder: string): Params {
    return { [RGW_OBJECT_FOLDER_PARAM]: folder };
  }

  private navigateToFolder(folder: string): void {
    this.router.navigate([], {
      relativeTo: this.route,
      queryParams: { [RGW_OBJECT_FOLDER_PARAM]: folder || null },
      queryParamsHandling: 'merge'
    });
  }

  // The folder changed with the route: also on its own when going back.
  private updateFolder(folder: string): void {
    const changed = folder !== this.currentFolder;
    this.currentFolder = folder;
    // before the table is loaded for the first time it fetches by itself
    if (changed && this.folderLoaded) {
      this.reloadFromFirstPage();
    }
    this.folderLoaded = true;
  }

  // The search of the previous folder doesn't apply to the new one.
  private reloadFromFirstPage(): void {
    if (this.table) {
      this.table.search = '';
      this.table.userConfig.search = '';
      this.setTablePage(0);
      this.table.refreshBtn();
    }
  }

  /**
   * Serves one page of the table (server side mode). S3 can't jump to an
   * offset, so the keys are buffered in listing order and only as far as the
   * requested page: going to page N fetches the missing chunks up to N (one
   * request per 1000 keys), pages already buffered need no request. The total
   * comes from the bucket statistics so any page in that range can be picked.
   */
  getObjectsList(context?: CdTableFetchDataContext): void {
    if (!this.bucketName) {
      this.objects = [];
      this.count = 0;
      return;
    }

    const folderView = this.viewMode === RGW_OBJECT_VIEW_MODE.folder;
    const folder = folderView ? this.currentFolder : '';
    const delimiter = folderView ? RGW_OBJECT_FOLDER_DELIMITER : undefined;
    // The search narrows down what is listed below the folder.
    const prefix = folder + (context?.search?.trim() || '') || undefined;
    this.activePrefix = prefix;
    this.activeDelimiter = delimiter;
    const pageSize = this.getPageSize(context);
    let page = context?.pageInfo?.offset ?? 0;
    page = Number.isInteger(page) && page > 0 ? page : 0;

    // Same request as the last one: the user pressed refresh.
    const query = `${this.bucketName}|${prefix ?? ''}|${delimiter ?? ''}`;
    const isRefresh = this.buildContextKey(query, pageSize, page) === this.lastContextKey;
    const queryChanged = this.buffer.sync(query, isRefresh);
    if (queryChanged) {
      this.bucketNumObjects = undefined;
      if (page > 0 && !isRefresh) {
        // e.g. another bucket: start from the first page
        page = 0;
        this.setTablePage(page);
      }
    }
    this.lastContextKey = this.buildContextKey(query, pageSize, page);
    this.syncTablePaging(page, pageSize);

    this.setTableRefreshTimeout();
    this.objectsRequest$.next({
      bucket: this.bucketName,
      prefix,
      delimiter,
      folder,
      page,
      pageSize,
      context
    });
  }

  private buildContextKey(query: string, pageSize: number, page: number): string {
    return `${query}|${pageSize}|${page}`;
  }

  /**
   * Folders (common prefixes) and objects of a chunk as table rows: the
   * folders first, then the objects, both in the order S3 lists them. S3 only
   * lists forward, so this holds within a chunk, not across chunks.
   */
  private toRows(response: RgwObjectListResponse, folder: string): RgwObjectRow[] {
    const byKey = (a: RgwObjectRow, b: RgwObjectRow) =>
      a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
    const folders: RgwObjectRow[] = (response.common_prefixes || []).map((key) => ({
      key,
      // shown without the trailing delimiter, which is part of the S3 prefix
      name: key.slice(folder.length).replace(/\/$/, ''),
      type: RGW_OBJECT_ROW_TYPE.folder,
      size: null,
      last_modified: null,
      storage_class: ''
    }));
    const files: RgwObjectRow[] = (response.objects || [])
      // the marker object of the folder itself is not an entry of it
      .filter((object) => !folder || object.key !== folder)
      .map((object) => ({
        key: object.key,
        name: object.key.slice(folder.length),
        type: RGW_OBJECT_ROW_TYPE.file,
        size: object.size,
        last_modified: object.last_modified,
        storage_class: object.storage_class
      }));
    return [...folders.sort(byKey), ...files.sort(byKey)];
  }

  /**
   * Fetch chunks one after the other until the requested page is buffered or
   * the listing is complete, then show the page.
   */
  private loadObjects({
    bucket,
    prefix,
    delimiter,
    folder,
    page,
    pageSize,
    context
  }: ObjectsRequest): Observable<never> {
    const end = (page + 1) * pageSize;
    const nextChunk = (): Observable<RgwObjectListResponse> =>
      this.buffer.needsMore(end)
        ? this.rgwObjectService
            .list(bucket, {
              prefix,
              delimiter,
              max_keys: this.chunkSize,
              continuation_token: this.buffer.nextCursor
            })
            .pipe(
              tap((response: RgwObjectListResponse) => {
                if (response.bucket_num_objects !== undefined) {
                  this.bucketNumObjects = response.bucket_num_objects;
                }
                this.buffer.append(
                  this.toRows(response, folder),
                  response.is_truncated ? response.next_continuation_token : undefined
                );
              })
            )
        : EMPTY;

    return nextChunk().pipe(
      expand(() => nextChunk()),
      toArray(),
      tap(() => this.showPage(page, pageSize)),
      switchMap(() => EMPTY),
      catchError((error: any) => {
        this.objects = [];
        this.count = 0;
        if (context) {
          context.error(error);
        } else {
          this.tableStatus = new TableStatus('danger', $localize`Failed to load objects.`);
        }
        this.cdRef.markForCheck();
        return EMPTY;
      })
    );
  }

  private showPage(page: number, pageSize: number): void {
    const bufferedPages = Math.ceil(this.buffer.length / pageSize);
    if (!this.buffer.hasMore && page > 0 && page >= bufferedPages) {
      // The statistics were ahead of the listing, go to the last real page.
      page = Math.max(bufferedPages - 1, 0);
      this.setTablePage(page);
    }
    this.updateCount();
    this.objects = this.buffer.slice(page * pageSize, (page + 1) * pageSize);
    this.tableStatus = new TableStatus();
    this.cdRef.markForCheck();
  }

  /**
   * The listing doesn't tell its total, the bucket statistics do. They only
   * count the objects of the whole bucket: they don't apply to a folder or a
   * prefix search, which only grow page by page as they're listed.
   */
  private updateCount(): void {
    const knownTotal =
      this.activePrefix || this.activeDelimiter ? undefined : this.bucketNumObjects;
    this.count = this.buffer.estimateTotal(knownTotal);
  }

  /**
   * The paginator's page size is the one the user picked. A search makes the
   * table ask for the default size, so it can't be taken from the context.
   */
  private getPageSize(context?: CdTableFetchDataContext): number {
    const limit = Number(this.table?.model?.pageLength || context?.pageInfo?.limit) || PAGE_LIMIT;
    return Math.min(Math.max(limit, 1), this.maxPageSize);
  }

  /**
   * A search also moves the table's request to the first page, but not its
   * paginator. Keep both on the page and size being served.
   */
  private syncTablePaging(page: number, pageSize: number): void {
    if (this.table) {
      this.table.model.currentPage = page + 1;
      this.table.userConfig.offset = page;
      this.table.userConfig.limit = pageSize;
    }
  }

  private setTablePage(page: number): void {
    if (this.table) {
      this.table.model.currentPage = page + 1;
      this.table.userConfig.offset = page;
    }
  }
}
