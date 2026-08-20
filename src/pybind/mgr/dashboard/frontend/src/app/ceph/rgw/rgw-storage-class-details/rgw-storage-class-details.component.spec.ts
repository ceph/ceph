import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RgwStorageClassDetailsComponent } from './rgw-storage-class-details.component';
import { StorageClassDetails, TIER_TYPE_DISPLAY } from '../models/rgw-storage-class.model';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { SharedModule } from '~/app/shared/shared.module';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { RouterTestingModule } from '@angular/router/testing';

describe('RgwStorageClassDetailsComponent', () => {
  let component: RgwStorageClassDetailsComponent;
  let fixture: ComponentFixture<RgwStorageClassDetailsComponent>;

  const mockSelection: StorageClassDetails = {
    storage_class: 'TestStorageClass',
    access_key: 'TestAccessKey',
    secret: 'TestSecret',
    target_path: '/test/path',
    multipart_min_part_size: 100,
    multipart_sync_threshold: 200,
    host_style: 'path',
    retain_head_object: true,
    allow_read_through: true,
    tier_type: 'local',
    acl_mappings: []
  };

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [
        BrowserAnimationsModule,
        SharedModule,
        HttpClientTestingModule,
        RouterTestingModule
      ],
      declarations: [RgwStorageClassDetailsComponent]
    }).compileComponents();

    fixture = TestBed.createComponent(RgwStorageClassDetailsComponent);
    component = fixture.componentInstance;
    component.selection = mockSelection;

    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should show location_constraint for cloud tiers', () => {
    component.selection = {
      ...mockSelection,
      tier_type: TIER_TYPE_DISPLAY.CLOUD_TIER,
      location_constraint: 'mock-value'
    };
    fixture.detectChanges();

    const row = Array.from<HTMLElement>(fixture.nativeElement.querySelectorAll('tr')).find((tr) =>
      tr.textContent.includes('Location Constraint')
    );
    expect(row.textContent).toContain('mock-value');
  });

  it('should show target_storage_class for cloud tiers', () => {
    component.selection = {
      ...mockSelection,
      tier_type: TIER_TYPE_DISPLAY.CLOUD_TIER,
      target_storage_class: 'mock-value'
    };
    fixture.detectChanges();

    const row = Array.from<HTMLElement>(fixture.nativeElement.querySelectorAll('tr')).find((tr) =>
      tr.textContent.includes('Target Storage Class')
    );
    expect(row.textContent).toContain('mock-value');
  });
});
