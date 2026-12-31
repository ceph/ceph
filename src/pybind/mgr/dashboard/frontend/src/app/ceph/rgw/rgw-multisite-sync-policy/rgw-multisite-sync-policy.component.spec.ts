import { ComponentFixture, TestBed } from '@angular/core/testing';

import { RgwMultisiteSyncPolicyComponent } from './rgw-multisite-sync-policy.component';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { TitleCasePipe } from '@angular/common';

import { PipesModule } from '~/app/shared/pipes/pipes.module';
import { ModalModule } from 'carbon-components-angular';
import { RgwMultisiteTabsComponent } from '../rgw-multisite-tabs/rgw-multisite-tabs.component';
import { SharedModule } from '~/app/shared/shared.module';
import { RgwMultisiteService } from '~/app/shared/api/rgw-multisite.service';
import { RgwHelper } from '~/testing/unit-test-helper';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

describe('RgwMultisiteSyncPolicyComponent', () => {
  let component: RgwMultisiteSyncPolicyComponent;
  let fixture: ComponentFixture<RgwMultisiteSyncPolicyComponent>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      declarations: [RgwMultisiteSyncPolicyComponent, RgwMultisiteTabsComponent],
      imports: [
        HttpClientTestingModule,
        PipesModule,
        ModalModule,
        SharedModule,
        RouterTestingModule
      ],
      providers: [TitleCasePipe]
    }).compileComponents();

    fixture = TestBed.createComponent(RgwMultisiteSyncPolicyComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('uses the same group ID for the policy link, lookup and flow and pipe removal', async () => {
    RgwHelper.selectDaemon();
    const id = 'east west/%2F';
    component.transformSyncPolicyData([{ id, bucketName: 'tenant/bucket' }]);
    const row = component.syncPolicyData[0];
    const view = component.table.routerLinkTpl.createEmbeddedView({ data: { row } });
    view.detectChanges();
    const href = view.rootNodes[0].getAttribute('href');
    view.destroy();
    const router = TestBed.inject(Router);
    router.resetConfig([{ path: 'rgw/multisite/sync-policy/:groupName/overview', children: [] }]);
    await router.navigateByUrl(href);
    const route = router.routerState.snapshot.root.firstChild;
    const group = route.params.groupName;
    expect(group).toBe(id);
    expect(route.queryParams.bucketName).toBe('tenant/bucket');

    const service = TestBed.inject(RgwMultisiteService);
    const http = TestBed.inject(HttpTestingController);
    const base = 'api/rgw/multisite';
    const encoded = 'east%20west%2F%252F';
    service.getSyncPolicyGroup(group).subscribe();
    http
      .expectOne(`${base}/sync-policy-group/${encoded}?${RgwHelper.DAEMON_QUERY_PARAM}`)
      .flush({});
    service.removeSyncFlow('flow', 'symmetrical', group).subscribe();
    http
      .expectOne(`${base}/sync-flow/flow/symmetrical/${encoded}?${RgwHelper.DAEMON_QUERY_PARAM}`)
      .flush(null);
    service.removeSyncPipe('pipe', group).subscribe();
    http.expectOne(`${base}/sync-pipe/${encoded}/pipe?${RgwHelper.DAEMON_QUERY_PARAM}`).flush(null);
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
