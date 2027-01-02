import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { ActivatedRoute, convertToParamMap, ParamMap, Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { BehaviorSubject, of, Subject, throwError } from 'rxjs';
import { finalize } from 'rxjs/operators';

import { TableStatus } from '~/app/shared/classes/table-status';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { RgwObjectService } from '~/app/shared/api/rgw-object.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { RgwObjectListResponse } from '../models/rgw-object';
import { RgwObjectListComponent } from './rgw-object-list.component';

describe('RgwObjectListComponent', () => {
  const queryParamMap$ = new BehaviorSubject(convertToParamMap({}));
  let component: RgwObjectListComponent;
  let fixture: ComponentFixture<RgwObjectListComponent>;
  let rgwObjectService: RgwObjectService;
  const listSpy = () => rgwObjectService.list as jasmine.Spy;

  configureTestBed({
    declarations: [RgwObjectListComponent],
    imports: [BrowserAnimationsModule, RouterTestingModule, SharedModule, HttpClientTestingModule],
    providers: [
      {
        provide: ActivatedRoute,
        useValue: {
          paramMap: new BehaviorSubject(convertToParamMap({ bid: 'lock' })),
          queryParamMap: queryParamMap$,
          snapshot: {
            paramMap: convertToParamMap({ bid: 'lock' })
          }
        }
      }
    ]
  });

  beforeEach(() => {
    queryParamMap$.next(convertToParamMap({}));
    rgwObjectService = TestBed.inject(RgwObjectService);
    spyOn(rgwObjectService, 'list').and.returnValue(
      of({
        objects: [],
        common_prefixes: [],
        is_truncated: false,
        key_count: 0,
        prefix: '',
        next_continuation_token: ''
      })
    );
    fixture = TestBed.createComponent(RgwObjectListComponent);
    component = fixture.componentInstance;
    spyOn(component, 'setTableRefreshTimeout').and.stub();
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should initialize bucketName from route params', () => {
    expect(component.bucketName).toBe('lock');
  });

  it('should configure columns correctly', () => {
    expect(component.columns.map((c) => c.name)).toEqual([
      'Name',
      'Size',
      'Last modified',
      'Storage Class'
    ]);
    expect(component.columns[0].prop).toBe('name');
    expect(component.columns[1].prop).toBe('size');
    expect(component.columns[2].prop).toBe('last_modified');
    expect(component.columns[3].prop).toBe('storage_class');
  });

  // Like the table does, the paginator follows the page that is requested.
  const contextFor = (offset: number, limit = 10, search = '') => {
    const context = new CdTableFetchDataContext(() => undefined);
    context.pageInfo.offset = offset;
    context.pageInfo.limit = limit;
    context.search = search;
    component.table.model.currentPage = offset + 1;
    component.table.model.pageLength = limit;
    return context;
  };

  const keyOf = (index: number) => `key-${String(index).padStart(5, '0')}`;
  const keys = (from: number, to: number) =>
    Array.from({ length: to - from }, (_, i) => keyOf(from + i));

  /**
   * Fake bucket: serves `totalKeys` keys in chunks, like S3 does. The token
   * of a chunk is the index of its first key.
   */
  const fakeBucket = (totalKeys: number, bucketNumObjects = totalKeys) => {
    listSpy().and.callFake((_bucket, params) => {
      const start = params?.continuation_token ? Number(params.continuation_token) : 0;
      const end = Math.min(start + params.max_keys, totalKeys);
      return of({
        objects: keys(start, end).map((key) => ({
          key,
          size: 1,
          last_modified: '2026-07-13T17:24:29+00:00',
          etag: 'e',
          storage_class: 'STANDARD'
        })),
        common_prefixes: [],
        is_truncated: end < totalKeys,
        key_count: end - start,
        prefix: '',
        next_continuation_token: end < totalKeys ? String(end) : undefined,
        bucket_num_objects: bucketNumObjects
      });
    });
    listSpy().calls.reset();
  };

  const listCalls = () =>
    listSpy()
      .calls.allArgs()
      .map(([, params]) => params);

  beforeEach(() => {
    // The paging is tested on the flat list, see 'folder view' for the folders.
    component.viewMode = 'flat';
    // forget what the initial fetch triggered by the table itself has buffered,
    // keeping the query of the bucket so the first request isn't a query change
    (component as any).buffer.sync('lock||', true);
    (component as any).lastContextKey = '';
  });

  it('should run the table in server side mode', () => {
    expect(component.table.serverSide).toBe(true);
  });

  it('should fetch a single chunk for the first page and use num_objects as total', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(0));
    expect(listCalls()).toEqual([
      { prefix: undefined, max_keys: 1000, continuation_token: undefined }
    ]);
    expect(component.objects.map((o) => o.key)).toEqual(keys(0, 10));
    expect(component.count).toBe(2500);
  });

  it('should not fetch anything for pages that are already buffered', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(0));
    component.getObjectsList(contextFor(1));
    component.getObjectsList(contextFor(99));
    component.getObjectsList(contextFor(0));
    expect(listCalls().length).toBe(1);
    expect(component.objects.map((o) => o.key)).toEqual(keys(0, 10));
  });

  it('should jump to a far page by fetching only the chunks up to it', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(149));
    expect(listCalls()).toEqual([
      { prefix: undefined, max_keys: 1000, continuation_token: undefined },
      { prefix: undefined, max_keys: 1000, continuation_token: '1000' }
    ]);
    expect(component.objects.map((o) => o.key)).toEqual(keys(1490, 1500));
    expect(component.count).toBe(2500);
  });

  it('should continue from the buffered keys when going further', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(0));
    component.getObjectsList(contextFor(249));
    expect(listCalls().map((p) => p.continuation_token)).toEqual([undefined, '1000', '2000']);
    expect(component.objects.map((o) => o.key)).toEqual(keys(2490, 2500));
  });

  it('should honour the page size selected in the table', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(2, 1000));
    expect(listCalls().map((p) => p.continuation_token)).toEqual([undefined, '1000', '2000']);
    expect(component.objects.map((o) => o.key)).toEqual(keys(2000, 2500));
  });

  it('should never ask for more keys per request than S3 allows', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(0, 5000));
    expect(listCalls().every((p) => p.max_keys === 1000)).toBe(true);
    expect(component.objects.length).toBe(1000);
  });

  it('should fetch again when the same request is repeated (refresh)', () => {
    fakeBucket(2500);
    const context = contextFor(0);
    component.getObjectsList(context);
    component.getObjectsList(context);
    expect(listCalls().length).toBe(2);
  });

  it('should drop the buffer and use the search as prefix', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(0));
    component.getObjectsList(contextFor(3, 10, 'key-001'));
    expect(listCalls()[1]).toEqual({
      prefix: 'key-001',
      max_keys: 1000,
      continuation_token: undefined
    });
    // the bucket statistics don't describe a prefix search
    expect(component.count).toBe(1001);
    expect(component.objects.map((o) => o.key)).toEqual(keys(0, 10));
  });

  it('should go to the first page and keep the page size when the search changes', () => {
    fakeBucket(2500);
    component.getObjectsList(contextFor(272, 50));
    // a search makes the table request the first page with its default size
    const searchContext = contextFor(0, 10, 'key-001');
    component.table.model.currentPage = 273;
    component.table.model.pageLength = 50;
    component.getObjectsList(searchContext);
    expect(component.objects.map((o) => o.key)).toEqual(keys(0, 50));
    expect(component.table.model.currentPage).toBe(1);
    expect(component.table.model.pageLength).toBe(50);
    expect(component.table.userConfig.offset).toBe(0);
    expect(component.table.userConfig.limit).toBe(50);
  });

  it('should show the exact total once the listing is complete', () => {
    fakeBucket(25, 100);
    component.getObjectsList(contextFor(0));
    expect(component.count).toBe(25);
  });

  it('should go to the last page if the statistics are ahead of the listing', () => {
    fakeBucket(25, 100);
    component.getObjectsList(contextFor(7));
    expect(component.objects.map((o) => o.key)).toEqual(keys(20, 25));
    expect(component.table.model.currentPage).toBe(3);
    expect(component.count).toBe(25);
  });

  it('should stay above the buffered keys if the statistics are behind the listing', () => {
    fakeBucket(2500, 5);
    component.getObjectsList(contextFor(0));
    expect(component.count).toBe(1001);
  });

  it('should handle getObjectsList error with context', () => {
    listSpy().and.returnValue(throwError(() => new Error('Network error')));
    const mockContext = new CdTableFetchDataContext(() => undefined);
    spyOn(mockContext, 'error');
    component.getObjectsList(mockContext);
    expect(mockContext.error).toHaveBeenCalled();
    expect(component.objects).toEqual([]);
    expect(component.count).toBe(0);
  });

  it('should handle getObjectsList error without context', () => {
    listSpy().and.returnValue(throwError(() => new Error('Network error')));
    component.getObjectsList();
    expect(component.tableStatus).toEqual(new TableStatus('danger', 'Failed to load objects.'));
    expect(component.objects).toEqual([]);
  });

  it('should not call service if bucketName is empty', () => {
    listSpy().calls.reset();
    component.bucketName = '';
    component.getObjectsList();
    expect(rgwObjectService.list).not.toHaveBeenCalled();
    expect(component.objects).toEqual([]);
  });

  describe('folder view', () => {
    const folderResponse = (): RgwObjectListResponse => ({
      objects: [
        {
          key: 'a.txt',
          size: 5,
          last_modified: '2026-07-13T17:24:29+00:00',
          etag: 'e',
          storage_class: 'STANDARD'
        },
        {
          key: 'z.txt',
          size: 7,
          last_modified: '2026-07-13T17:24:29+00:00',
          etag: 'e',
          storage_class: 'STANDARD'
        }
      ],
      common_prefixes: ['docs/', 'logs/'],
      is_truncated: false,
      key_count: 4,
      prefix: '',
      next_continuation_token: '',
      bucket_num_objects: 500
    });

    beforeEach(() => {
      component.viewMode = 'folder';
      (component as any).buffer.sync('lock||/', true);
      listSpy().and.returnValue(of(folderResponse()));
      listSpy().calls.reset();
    });

    it('should be the default view', () => {
      expect(TestBed.createComponent(RgwObjectListComponent).componentInstance.viewMode).toBe(
        'folder'
      );
    });

    it('should group the keys by the delimiter and list folders with the objects', () => {
      component.getObjectsList(contextFor(0));
      expect(listCalls()).toEqual([
        { prefix: undefined, delimiter: '/', max_keys: 1000, continuation_token: undefined }
      ]);
      expect(component.objects.map((o) => [o.name, o.type])).toEqual([
        ['docs', 'folder'],
        ['logs', 'folder'],
        ['a.txt', 'file'],
        ['z.txt', 'file']
      ]);
      expect(component.objects[1].size).toBeNull();
      expect(component.objects[1].last_modified).toBeNull();
    });

    it('should not use the bucket statistics as total', () => {
      component.getObjectsList(contextFor(0));
      expect(component.count).toBe(4);
    });

    const goToFolder = (folder: string) =>
      queryParamMap$.next(convertToParamMap(folder ? { folder } : {}));

    const renderName = (row: object): HTMLElement => {
      const view = component.nameTpl.createEmbeddedView({ data: { row } });
      view.detectChanges();
      return view.rootNodes.find((node) => node.nodeType === Node.ELEMENT_NODE);
    };

    it('should render a folder as a link to the folder, which is kept in the route', () => {
      const cell = renderName({ type: 'folder', key: 'docs/', name: 'docs' });
      const link = cell.querySelector('a');
      expect(link.textContent).toContain('docs');
      expect(decodeURIComponent(link.getAttribute('href'))).toContain('folder=docs/');
      expect(cell.querySelector('svg')).toBeTruthy();
    });

    it('should render a file as plain text with an icon', () => {
      const cell = renderName({ type: 'file', key: 'a.txt', name: 'a.txt' });
      expect(cell.querySelector('a')).toBeNull();
      expect(cell.textContent).toContain('a.txt');
      expect(cell.querySelector('svg')).toBeTruthy();
    });

    it('should list the content of a folder with names relative to it', () => {
      spyOn(component.table, 'refreshBtn').and.stub();
      goToFolder('docs/');
      expect(component.currentFolder).toBe('docs/');
      expect(component.table.refreshBtn).toHaveBeenCalled();

      listSpy().and.returnValue(
        of({
          ...folderResponse(),
          objects: [
            { key: 'docs/', size: 0, last_modified: '', etag: 'e', storage_class: 'STANDARD' },
            { key: 'docs/b.txt', size: 1, last_modified: '', etag: 'e', storage_class: 'STANDARD' }
          ],
          common_prefixes: ['docs/img/']
        })
      );
      component.getObjectsList(contextFor(0));
      expect(listCalls()[0].prefix).toBe('docs/');
      // the marker object of the folder itself is left out
      expect(component.objects.map((o) => o.name)).toEqual(['img', 'b.txt']);
    });

    it('should go to the first page and drop the search when the folder changes', () => {
      spyOn(component.table, 'refreshBtn').and.stub();
      component.table.model.currentPage = 4;
      component.table.userConfig.offset = 3;
      component.table.search = 'abc';
      goToFolder('docs/img/');
      expect(component.table.model.currentPage).toBe(1);
      expect(component.table.userConfig.offset).toBe(0);
      expect(component.table.search).toBe('');
    });

    it('should not reload when the folder is the same', () => {
      goToFolder('docs/');
      spyOn(component.table, 'refreshBtn').and.stub();
      goToFolder('docs/');
      expect(component.table.refreshBtn).not.toHaveBeenCalled();
    });

    it('should search below the folder being browsed', () => {
      spyOn(component.table, 'refreshBtn').and.stub();
      goToFolder('docs/');
      component.getObjectsList(contextFor(0, 10, 'im'));
      expect(listCalls()[0].prefix).toBe('docs/im');
    });

    it('should list every key again in flat view', () => {
      spyOn(component.table, 'refreshBtn').and.stub();
      spyOn(TestBed.inject(Router), 'navigate').and.callFake((() => {
        goToFolder('');
        return Promise.resolve(true);
      }) as any);
      goToFolder('docs/');
      component.setViewMode('flat');
      expect(component.currentFolder).toBe('');
      component.getObjectsList(contextFor(0));
      expect(listCalls()[0].delimiter).toBeUndefined();
      expect(listCalls()[0].prefix).toBeUndefined();
      expect(component.count).toBe(4);
    });
  });

  it('should cancel the listing still in flight when a new one is requested', () => {
    const pending = new Subject<RgwObjectListResponse>();
    let unsubscribed = 0;
    listSpy().and.returnValue(pending.pipe(finalize(() => unsubscribed++)));
    component.getObjectsList(contextFor(0));
    component.getObjectsList(contextFor(0, 10, 'other'));
    expect(unsubscribed).toBe(1);
  });

  it('should stop listening and clear the stale timeout on destroy', () => {
    const route = TestBed.inject(ActivatedRoute);
    const pending = new Subject<RgwObjectListResponse>();
    let unsubscribed = false;
    listSpy().and.returnValue(pending.pipe(finalize(() => (unsubscribed = true))));
    spyOn(window, 'clearTimeout');
    component.getObjectsList(contextFor(0));

    fixture.destroy();

    expect(unsubscribed).toBe(true);
    expect(window.clearTimeout).toHaveBeenCalled();
    (route.paramMap as BehaviorSubject<ParamMap>).next(convertToParamMap({ bid: 'other' }));
    expect(component.bucketName).toBe('lock');
  });
});
