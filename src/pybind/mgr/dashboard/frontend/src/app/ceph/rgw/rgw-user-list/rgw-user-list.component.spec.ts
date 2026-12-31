import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { NO_ERRORS_SCHEMA } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

import { of } from 'rxjs';

import { RgwUserService } from '~/app/shared/api/rgw-user.service';
import { TableActionsComponent } from '~/app/shared/datatable/table-actions/table-actions.component';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed, PermissionHelper, RgwHelper } from '~/testing/unit-test-helper';
import { RgwUserDetailsResolver } from '../rgw-user-resource-page/rgw-user-details.resolver';
import { RgwUserListComponent } from './rgw-user-list.component';
import { RgwUserAccountsService } from '~/app/shared/api/rgw-user-accounts.service';

describe('RgwUserListComponent', () => {
  let component: RgwUserListComponent;
  let fixture: ComponentFixture<RgwUserListComponent>;
  let rgwUserService: RgwUserService;
  let rgwUserServiceListSpy: jasmine.Spy;
  let rgwUserAccountService: RgwUserAccountsService;
  let rgwUserAccountServiceListSpy: jasmine.Spy;

  configureTestBed({
    declarations: [RgwUserListComponent],
    imports: [BrowserAnimationsModule, RouterTestingModule, HttpClientTestingModule, SharedModule],
    schemas: [NO_ERRORS_SCHEMA]
  });

  beforeEach(() => {
    rgwUserService = TestBed.inject(RgwUserService);
    rgwUserAccountService = TestBed.inject(RgwUserAccountsService);
    rgwUserServiceListSpy = spyOn(rgwUserService, 'list');
    rgwUserAccountServiceListSpy = spyOn(rgwUserAccountService, 'list');
    rgwUserServiceListSpy.and.returnValue(of([]));
    rgwUserAccountServiceListSpy.and.returnValue(of([]));
    fixture = TestBed.createComponent(RgwUserListComponent);
    component = fixture.componentInstance;
    spyOn(component, 'setTableRefreshTimeout').and.stub();
    fixture.detectChanges();
  });

  it('passes the tenant UID from the overview link to the user API unchanged', async () => {
    RgwHelper.selectDaemon();
    const uid = 'tenant$user%2F';
    const view = component.usernameTpl.createEmbeddedView({ data: { row: { uid } } });
    view.detectChanges();
    const href = view.rootNodes[0].querySelector('a').getAttribute('href');
    view.destroy();
    const router = TestBed.inject(Router);
    router.resetConfig([{ path: 'rgw/user/:uid/overview', children: [] }]);
    await router.navigateByUrl(href);
    const route = router.routerState.snapshot.root.firstChild;
    expect(route.params.uid).toBe(uid);
    TestBed.inject(RgwUserDetailsResolver).resolve(route).subscribe();
    const http = TestBed.inject(HttpTestingController);
    const url = 'api/rgw/user/tenant%24user%252F';
    for (const suffix of ['', '/quota', '/ratelimit']) {
      http.expectOne(`${url}${suffix}?${RgwHelper.DAEMON_QUERY_PARAM}`).flush({});
    }
  });

  it('should create', () => {
    expect(component).toBeTruthy();
    expect(rgwUserServiceListSpy).toHaveBeenCalledTimes(1);
  });

  it('should test all TableActions combinations', () => {
    const permissionHelper: PermissionHelper = new PermissionHelper(component.permission);
    const tableActions: TableActionsComponent = permissionHelper.setPermissionsAndGetActions(
      component.tableActions
    );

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

  it('should test if rgw-user data is transformed correctly', () => {
    rgwUserServiceListSpy.and.returnValue(
      of([
        {
          user_id: 'testid',
          stats: {
            size_actual: 6,
            num_objects: 6
          },
          user_quota: {
            max_size: 20,
            max_objects: 10,
            enabled: true
          }
        }
      ])
    );
    component.getUserList(null);
    expect(rgwUserServiceListSpy).toHaveBeenCalledTimes(2);
    expect(component.users).toEqual([
      {
        account: { name: '' },
        user_id: 'testid',
        stats: {
          size_actual: 6,
          num_objects: 6
        },
        user_quota: {
          max_size: 20,
          max_objects: 10,
          enabled: true
        }
      }
    ]);
  });

  it('should usage bars only if quota enabled', () => {
    rgwUserServiceListSpy.and.returnValue(
      of([
        {
          user_id: 'testid',
          stats: {
            size_actual: 6,
            num_objects: 6
          },
          user_quota: {
            max_size: 1024,
            max_objects: 10,
            enabled: true
          }
        }
      ])
    );
    component.getUserList(null);
    expect(rgwUserServiceListSpy).toHaveBeenCalledTimes(2);
    fixture.detectChanges();
    const usageBars = fixture.debugElement.nativeElement.querySelectorAll('cd-usage-bar');
    expect(usageBars.length).toBe(2);
  });

  it('should not show any usage bars if quota disabled', () => {
    rgwUserServiceListSpy.and.returnValue(
      of([
        {
          user_id: 'testid',
          stats: {
            size_actual: 6,
            num_objects: 6
          },
          user_quota: {
            max_size: 1024,
            max_objects: 10,
            enabled: false
          }
        }
      ])
    );
    component.getUserList(null);
    expect(rgwUserServiceListSpy).toHaveBeenCalledTimes(2);
    fixture.detectChanges();
    const usageBars = fixture.debugElement.nativeElement.querySelectorAll('cd-usage-bar');
    expect(usageBars.length).toBe(0);
  });

  it('should show system user icon only for system users', () => {
    rgwUserServiceListSpy.and.returnValue(
      of([
        { uid: 'sysuser', system: true, user_quota: {}, stats: {} },
        { uid: 'normaluser', system: false, user_quota: {}, stats: {} }
      ])
    );
    component.getUserList(null);
    fixture.detectChanges();
    const icons = fixture.debugElement.nativeElement.querySelectorAll('.userAdmin-icon');
    expect(icons.length).toBe(1);
  });
});
