import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { NgbNavModule } from '@ng-bootstrap/ng-bootstrap';

import { MultiClusterListComponent } from './multi-cluster-list.component';
import { CdDatePipe } from '~/app/shared/pipes/cd-date.pipe';
import { TableActionsComponent } from '~/app/shared/datatable/table-actions/table-actions.component';
import { SharedModule } from '~/app/shared/shared.module';
import { ActivatedRoute } from '@angular/router';

describe('MultiClusterListComponent', () => {
  let component: MultiClusterListComponent;
  let fixture: ComponentFixture<MultiClusterListComponent>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [HttpClientTestingModule, NgbNavModule, SharedModule],
      declarations: [MultiClusterListComponent],
      providers: [CdDatePipe, TableActionsComponent, { provide: ActivatedRoute, useValue: {} }]
    }).compileComponents();

    fixture = TestBed.createComponent(MultiClusterListComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should match the token status of each user of the same cluster', () => {
    component.data = [
      { name: 'fsid', user: 'admin', cluster_alias: 'remote' },
      { name: 'fsid', user: 'other', cluster_alias: 'remote' },
      { name: 'fsid', user: 'unknown', cluster_alias: 'remote' }
    ] as any;
    component.clusterTokenStatus = {
      'fsid-admin': { status: 0, user: 'admin', time_left: 100 },
      'fsid-other': { status: 1, user: 'other', time_left: 0 }
    };
    component.checkClusterConnectionStatus();
    expect(component.data.map((c) => c.cluster_connection_status)).toEqual([0, 1, 2]);
    expect(component.data[0].ttl).toBe(100);
  });
});
