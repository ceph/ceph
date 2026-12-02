import { ComponentFixture, TestBed } from '@angular/core/testing';

import { RgwStorageClassListComponent } from './rgw-storage-class-list.component';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import { SharedModule } from '~/app/shared/shared.module';

import { RgwStorageClassService } from '~/app/shared/api/rgw-storage-class.service';
import { Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

describe('RgwStorageClassListComponent', () => {
  let component: RgwStorageClassListComponent;
  let fixture: ComponentFixture<RgwStorageClassListComponent>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [HttpClientTestingModule, SharedModule, RouterTestingModule],
      providers: [NgbActiveModal],
      declarations: [RgwStorageClassListComponent]
    }).compileComponents();

    fixture = TestBed.createComponent(RgwStorageClassListComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('preserves the zonegroup and placement target through the edit link', async () => {
    const row = {
      zonegroup_name: 'east west',
      placement_target: 'fast/ssd',
      storage_class: 'cold'
    };
    component.selection.selected = [row];
    const edit = component.tableActions.find((action) => action.permission === 'update');
    const commands = (edit.routerLink as () => string[])();
    const router = TestBed.inject(Router);
    router.resetConfig([
      {
        path: 'rgw/storage-class/edit/:zonegroup_name/:placement_target/:storage_class',
        children: []
      }
    ]);
    await router.navigate(commands);
    const params = router.routerState.snapshot.root.firstChild.params;
    expect(params).toEqual(row);
    TestBed.inject(RgwStorageClassService)
      .getPlacement_target(params.placement_target, params.zonegroup_name)
      .subscribe();
    TestBed.inject(HttpTestingController)
      .expectOne(
        'api/rgw/zonegroup/get_placement_target_by_placement_id/fast%2Fssd?zonegroup_name=east%20west'
      )
      .flush({});
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
