import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { RgwBucketNotificationListComponent } from './rgw-bucket-notification-list.component';
import { configureTestBed, PermissionHelper } from '~/testing/unit-test-helper';
import { ComponentsModule } from '~/app/shared/components/components.module';
import { RgwBucketService } from '~/app/shared/api/rgw-bucket.service';
import { of, Subject } from 'rxjs';

class MockRgwBucketService {
  listNotification = jest.fn((bucket: string) => of([{ bucket, notifications: [] }]));
  deleteNotification = jest.fn().mockReturnValue(of(null));
}

describe('RgwBucketNotificationListComponent', () => {
  let component: RgwBucketNotificationListComponent;
  let fixture: ComponentFixture<RgwBucketNotificationListComponent>;
  let rgwtbucketService: RgwBucketService;
  let rgwnotificationListSpy: jasmine.Spy;

  configureTestBed({
    declarations: [RgwBucketNotificationListComponent],
    imports: [ComponentsModule, HttpClientTestingModule],
    providers: [
      { provide: 'bucket', useValue: { bucket: 'bucket1', owner: 'dashboard' } },
      { provide: RgwBucketService, useClass: MockRgwBucketService }
    ]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwBucketNotificationListComponent);
    component = fixture.componentInstance;
    component.bucket = { bucket: 'bucket1', owner: 'dashboard' } as any;
    rgwtbucketService = TestBed.inject(RgwBucketService);
    rgwnotificationListSpy = spyOn(rgwtbucketService, 'listNotification').and.callThrough();

    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should show every event for a record in one label', () => {
    expect(
      component.eventLabel(['s3:ObjectCreated:*', 's3:ObjectCreated:Put', 's3:ObjectRemoved:*'])
    ).toBe('s3:ObjectCreated:*, s3:ObjectCreated:Put, s3:ObjectRemoved:*');
    expect(component.eventLabel('s3:ObjectCreated:*')).toBe('s3:ObjectCreated:*');
  });

  it('should call list', () => {
    rgwtbucketService.listNotification('testbucket').subscribe((response) => {
      expect(response).toEqual([{ bucket: 'testbucket', notifications: [] }]);
    });
    expect(rgwnotificationListSpy).toHaveBeenCalledWith('testbucket');
  });

  it('should reload the notification list when the create modal closes', () => {
    const close = new Subject<void>();
    spyOn(component['modalService'], 'show').and.returnValue({ close });
    rgwnotificationListSpy.calls.reset();

    component.openNotificationModal(component.actionLabels.CREATE);
    close.next();

    expect(rgwnotificationListSpy).toHaveBeenCalledWith('bucket1');
  });

  it('should reload the notification list after a notification is deleted', () => {
    spyOn(component['modalService'], 'dismissAll');
    spyOn(component['notificationService'], 'show');
    rgwnotificationListSpy.calls.reset();

    component.submitDeleteNotifications(['notif-1']);

    expect(rgwnotificationListSpy).toHaveBeenCalledWith('bucket1');
  });

  it('should test all TableActions combinations', () => {
    const permissionHelper = new PermissionHelper(component.permission);
    const tableActions = permissionHelper.setPermissionsAndGetActions(component.tableActions);
    expect(tableActions).toEqual({
      'create,update,delete': {
        actions: ['Create', 'Edit', 'Delete'],
        primary: {
          multiple: 'Create',
          executing: 'Create',
          single: 'Create',
          no: 'Create'
        }
      },
      'create,update': {
        actions: ['Create', 'Edit'],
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
        actions: ['Edit', 'Delete'],
        primary: {
          multiple: '',
          executing: '',
          single: '',
          no: ''
        }
      },
      update: {
        actions: ['Edit'],
        primary: {
          multiple: 'Edit',
          executing: 'Edit',
          single: 'Edit',
          no: 'Edit'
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
});
