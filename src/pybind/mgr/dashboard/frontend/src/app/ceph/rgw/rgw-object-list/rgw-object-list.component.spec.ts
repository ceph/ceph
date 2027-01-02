import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { ActivatedRoute, convertToParamMap } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { BehaviorSubject, of, throwError } from 'rxjs';

import { TableStatus } from '~/app/shared/classes/table-status';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { RgwObjectService } from '~/app/shared/api/rgw-object.service';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { RgwObjectListResponse } from '../models/rgw-object';
import { RgwObjectListComponent } from './rgw-object-list.component';

describe('RgwObjectListComponent', () => {
  let component: RgwObjectListComponent;
  let fixture: ComponentFixture<RgwObjectListComponent>;
  let rgwObjectService: RgwObjectService;

  const mockResponse: RgwObjectListResponse = {
    objects: [
      {
        key: 'Screencast From 2026-06-05 15-22-50.mp4',
        size: 9122611,
        last_modified: '2026-07-13T17:24:29+00:00',
        etag: '"d41d8cd98f00b204e9800998ecf8427e"',
        storage_class: 'STANDARD'
      },
      {
        key: 'Screencast From 2026-06-08 14-42-55.mp4',
        size: 3879731,
        last_modified: '2026-07-13T17:24:28+00:00',
        etag: '"d41d8cd98f00b204e9800998ecf8427f"',
        storage_class: 'STANDARD'
      }
    ],
    common_prefixes: [],
    is_truncated: false,
    key_count: 2,
    prefix: '',
    next_continuation_token: ''
  };

  configureTestBed({
    declarations: [RgwObjectListComponent],
    imports: [BrowserAnimationsModule, RouterTestingModule, SharedModule, HttpClientTestingModule],
    providers: [
      {
        provide: ActivatedRoute,
        useValue: {
          paramMap: new BehaviorSubject(convertToParamMap({ bid: 'lock' })),
          snapshot: {
            paramMap: convertToParamMap({ bid: 'lock' })
          }
        }
      }
    ]
  });

  beforeEach(() => {
    rgwObjectService = TestBed.inject(RgwObjectService);
    spyOn(rgwObjectService, 'getObjects').and.returnValue(of(mockResponse));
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
    expect(component.columns[0].prop).toBe('key');
    expect(component.columns[1].prop).toBe('size');
    expect(component.columns[2].prop).toBe('last_modified');
    expect(component.columns[3].prop).toBe('storage_class');
  });

  it('should load objects list successfully', () => {
    component.getObjectsList();
    expect(rgwObjectService.getObjects).toHaveBeenCalledWith('lock');
    expect(component.objects.length).toBe(2);
    expect(component.objects[0].key).toBe('Screencast From 2026-06-05 15-22-50.mp4');
    expect(component.tableStatus.type).toBe('ghost');
  });

  it('should handle getObjectsList error with context', () => {
    (rgwObjectService.getObjects as jasmine.Spy).and.returnValue(
      throwError(() => new Error('Network error'))
    );
    const mockContext = new CdTableFetchDataContext(() => undefined);
    spyOn(mockContext, 'error');
    component.getObjectsList(mockContext);
    expect(mockContext.error).toHaveBeenCalled();
  });

  it('should handle getObjectsList error without context', () => {
    (rgwObjectService.getObjects as jasmine.Spy).and.returnValue(
      throwError(() => new Error('Network error'))
    );
    component.getObjectsList();
    expect(component.tableStatus).toEqual(new TableStatus('danger', 'Failed to load objects.'));
  });

  it('should not call service if bucketName is empty', () => {
    (rgwObjectService.getObjects as jasmine.Spy).calls.reset();
    component.bucketName = '';
    component.getObjectsList();
    expect(rgwObjectService.getObjects).not.toHaveBeenCalled();
    expect(component.objects).toEqual([]);
  });

  it('should unsubscribe on destroy', () => {
    component.ngOnDestroy();
    expect((component as any).sub.closed).toBe(true);
  });
});
