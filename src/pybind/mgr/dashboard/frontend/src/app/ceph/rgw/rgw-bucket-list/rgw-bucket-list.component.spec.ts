import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { RouterTestingModule } from '@angular/router/testing';

import { NgbNavModule } from '@ng-bootstrap/ng-bootstrap';
import { PaginationModule } from 'carbon-components-angular';
import { of, throwError } from 'rxjs';

import { RgwBucketService } from '~/app/shared/api/rgw-bucket.service';
import { TableActionsComponent } from '~/app/shared/datatable/table-actions/table-actions.component';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed, PermissionHelper } from '~/testing/unit-test-helper';
import { RgwBucketResourceSidebarComponent } from '../rgw-bucket-resource-sidebar/rgw-bucket-resource-sidebar.component';
import { RgwBucketListComponent } from './rgw-bucket-list.component';

describe('RgwBucketListComponent', () => {
  let component: RgwBucketListComponent;
  let fixture: ComponentFixture<RgwBucketListComponent>;
  let rgwBucketService: RgwBucketService;
  let rgwBucketServiceListSpy: jasmine.Spy;

  configureTestBed({
    declarations: [RgwBucketListComponent, RgwBucketResourceSidebarComponent],
    imports: [
      BrowserAnimationsModule,
      RouterTestingModule,
      SharedModule,
      NgbNavModule,
      PaginationModule,
      HttpClientTestingModule
    ]
  });

  beforeEach(() => {
    rgwBucketService = TestBed.inject(RgwBucketService);
    rgwBucketServiceListSpy = spyOn(rgwBucketService, 'statsPage');
    rgwBucketServiceListSpy.and.returnValue(of({ buckets: [], marker: null }));
    fixture = TestBed.createComponent(RgwBucketListComponent);
    component = fixture.componentInstance;
    spyOn(component, 'setTableRefreshTimeout').and.stub();
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
    expect(rgwBucketServiceListSpy).toHaveBeenCalledTimes(1);
  });

  it('fetches one page at a time and keeps the current page on error', () => {
    rgwBucketServiceListSpy.and.returnValue(
      of({ buckets: [{ bucket: 'a', bid: 'a', bucket_quota: {} }], marker: 'next' })
    );
    component.getBucketList();
    fixture.detectChanges();
    expect(rgwBucketServiceListSpy).toHaveBeenLastCalledWith(20, '');
    expect(rgwBucketServiceListSpy).toHaveBeenCalledTimes(2);
    expect(component.pagination.currentPage).toBe(1);
    rgwBucketServiceListSpy.and.returnValue(throwError(() => new Error('unavailable')));
    const next = fixture.nativeElement.querySelector(
      ':scope > cds-pagination .cds--pagination__button--forward'
    );
    expect(next.disabled).toBe(false);
    next.click();
    expect(rgwBucketServiceListSpy).toHaveBeenLastCalledWith(20, 'next');
    expect(component.pagination.currentPage).toBe(1);
    expect(component.buckets[0].bucket).toBe('a');
    expect(component.table.loadingIndicator).toBe(false);
    rgwBucketServiceListSpy.and.returnValue(of({ buckets: [], marker: null }));
    component.getBucketList(undefined, 2);
    expect(rgwBucketServiceListSpy).toHaveBeenLastCalledWith(20, 'next');
    expect(component.pagination.currentPage).toBe(2);
    component.getBucketList(undefined, 1);
    expect(rgwBucketServiceListSpy).toHaveBeenLastCalledWith(20, '');
    expect(component.pagination).toBeUndefined();
  });

  it('should test all TableActions combinations', () => {
    const permissionHelper: PermissionHelper = new PermissionHelper(component.permission);
    const tableActions: TableActionsComponent = permissionHelper.setPermissionsAndGetActions(
      component.tableActions
    );

    expect(tableActions).toEqual({
      'create,update,delete': {
        actions: ['Create', 'Edit', 'Tiering', 'Delete'],
        primary: {
          multiple: 'Create',
          executing: 'Create',
          single: 'Create',
          no: 'Create'
        }
      },
      'create,update': {
        actions: ['Create', 'Edit', 'Tiering'],
        primary: {
          multiple: 'Create',
          executing: 'Create',
          single: 'Create',
          no: 'Create'
        }
      },
      'create,delete': {
        actions: ['Create', 'Delete'],
        primary: {
          multiple: 'Create',
          executing: 'Create',
          single: 'Create',
          no: 'Create'
        }
      },
      create: {
        actions: ['Create'],
        primary: {
          multiple: 'Create',
          executing: 'Create',
          single: 'Create',
          no: 'Create'
        }
      },
      'update,delete': {
        actions: ['Edit', 'Tiering', 'Delete'],
        primary: {
          multiple: '',
          executing: '',
          single: '',
          no: ''
        }
      },
      update: {
        actions: ['Edit', 'Tiering'],
        primary: {
          multiple: '',
          executing: '',
          single: '',
          no: ''
        }
      },
      delete: {
        actions: ['Delete'],
        primary: {
          multiple: 'Delete',
          executing: 'Delete',
          single: 'Delete',
          no: 'Delete'
        }
      },
      'no-permissions': {
        actions: [],
        primary: {
          multiple: '',
          executing: '',
          single: '',
          no: ''
        }
      }
    });
  });

  it('should test if bucket data is transformed correctly', () => {
    rgwBucketServiceListSpy.and.returnValue(
      of({
        marker: null,
        buckets: [
          {
            bucket: 'bucket',
            owner: 'testid',
            usage: {
              'rgw.main': {
                size_actual: 4,
                num_objects: 2
              },
              'rgw.none': {
                size_actual: 6,
                num_objects: 6
              }
            },
            bucket_quota: {
              max_size: 20,
              max_objects: 10,
              enabled: true
            }
          }
        ]
      })
    );
    component.getBucketList(null);
    expect(rgwBucketServiceListSpy).toHaveBeenCalledTimes(2);
    expect(component.buckets).toEqual([
      {
        bucket: 'bucket',
        owner: 'testid',
        usage: {
          'rgw.main': { size_actual: 4, num_objects: 2 },
          'rgw.none': { size_actual: 6, num_objects: 6 }
        },
        bucket_quota: {
          max_size: 20,
          max_objects: 10,
          enabled: true
        },
        bucket_size: 4,
        num_objects: 2,
        size_usage: 0.2,
        object_usage: 0.2
      }
    ]);
  });

  it('should usage bars only if quota enabled', () => {
    rgwBucketServiceListSpy.and.returnValue(
      of({
        marker: null,
        buckets: [
          {
            bucket: 'bucket',
            owner: 'testid',
            bucket_quota: {
              max_size: 1024,
              max_objects: 10,
              enabled: true
            }
          }
        ]
      })
    );
    component.getBucketList(null);
    expect(rgwBucketServiceListSpy).toHaveBeenCalledTimes(2);
    fixture.detectChanges();
    const usageBars = fixture.debugElement.nativeElement.querySelectorAll('cd-usage-bar');
    expect(usageBars.length).toBe(2);
  });

  it('should not show any usage bars if quota disabled', () => {
    rgwBucketServiceListSpy.and.returnValue(
      of({
        marker: null,
        buckets: [
          {
            bucket: 'bucket',
            owner: 'testid',
            bucket_quota: {
              max_size: 1024,
              max_objects: 10,
              enabled: false
            }
          }
        ]
      })
    );
    component.getBucketList(null);
    expect(rgwBucketServiceListSpy).toHaveBeenCalledTimes(2);
    fixture.detectChanges();
    const usageBars = fixture.debugElement.nativeElement.querySelectorAll('cd-usage-bar');
    expect(usageBars.length).toBe(0);
  });
});
